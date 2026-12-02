// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Bounded ingress for nonnegative, unit-one integer counters. The owner
//! supplies the UDP peer and receipt time, then drives cell closure.

mod arrow;
mod parse;
#[cfg(feature = "statsd")]
mod receiver;
#[cfg(test)]
mod tests;

#[cfg(feature = "statsd")]
pub use receiver::{STATSD_RECEIVER, STATSD_RECEIVER_URN};

use otel_arrow_dfe_pdata::otap::Metrics;
use std::collections::BTreeMap;
use std::net::IpAddr;

/// Width of a counter cell, on the Unix epoch grid.
pub const CELL_NS: u64 = 10_000_000_000;
/// Maximum complete datagram accepted by this counter profile.
pub const MAX_DATAGRAM_BYTES: usize = 8192;
const MAX_LINES: usize = 64;
const MAX_CELLS: usize = 2;
const MAX_SERIES: usize = 1024;

/// The grammar is a property of the socket, never inferred from a packet.
#[derive(Clone, Copy, PartialEq, Eq, serde::Deserialize)]
pub enum Dialect {
    /// One value per line, no tags.
    #[serde(rename = "statsd")]
    Statsd,
    /// Allows packed counter values and keyed point tags.
    #[serde(rename = "dogstatsd-v1.1")]
    DogStatsdV11,
}

/// Outcomes for individual lines in an admitted datagram.
#[derive(Debug, Default, PartialEq, Eq)]
#[must_use]
pub struct LineCounts {
    /// Whole lines applied, regardless of how many values were packed.
    pub accepted: usize,
    /// Malformed or arithmetically unrepresentable lines.
    pub invalid: usize,
    /// Unsupported types, fields or dialect extensions.
    pub unsupported: usize,
    /// Lines refused at a syntax-size or active-state limit.
    pub limited: usize,
}

/// A whole datagram was refused or a closed cell could not be materialized.
#[derive(Debug, thiserror::Error)]
pub enum CounterIngressError {
    /// The caller must pass the complete UDP payload, never a truncated prefix.
    #[error("StatsD datagram exceeds the byte limit")]
    DatagramTooLarge,
    /// No lines from an over-limit datagram are applied.
    #[error("StatsD datagram exceeds the line limit")]
    TooManyLines,
    /// Both ends of the interval must fit nonnegative OTAP nanosecond timestamps.
    #[error("StatsD timestamp outside the counter grid")]
    Timestamp,
    /// The owner already closed this receipt interval.
    #[error("StatsD datagram arrived in a closed counter cell")]
    Closed,
    /// Failed to construct the Arrow tables. The cell remains available.
    #[error(transparent)]
    Arrow(#[from] ::arrow::error::ArrowError),
    /// Failed to assemble the native metric batch. The cell remains available.
    #[error(transparent)]
    Pdata(#[from] otel_arrow_dfe_pdata::error::Error),
}

enum Rejection {
    Invalid,
    Unsupported,
    Limit,
}

type Series = BTreeMap<Box<str>, i64>; // canonical tag list -> count
#[derive(Default)]
struct Cell {
    senders: BTreeMap<IpAddr, BTreeMap<Box<str>, Series>>,
    series_count: usize,
}

impl Cell {
    fn add(&mut self, peer: IpAddr, line: parse::CounterLine<'_>) -> Result<(), Rejection> {
        if let Some(total) = self
            .senders
            .get_mut(&peer)
            .and_then(|metrics| metrics.get_mut(line.name))
            .and_then(|series| series.get_mut(line.tags.as_ref()))
        {
            *total = total.checked_add(line.count).ok_or(Rejection::Invalid)?;
            return Ok(());
        }
        if self.series_count == MAX_SERIES {
            return Err(Rejection::Limit);
        }
        let _ = self
            .senders
            .entry(peer)
            .or_default()
            .entry(line.name.into())
            .or_default()
            .insert(line.tags.into(), line.count);
        self.series_count += 1;
        Ok(())
    }
}

/// Socket-local state: at most two nonempty intervals and 1024 series per interval.
pub struct CounterIngress {
    dialect: Dialect,
    closed_through: u64,
    cells: BTreeMap<u64, Cell>,
}

impl CounterIngress {
    /// Start empty with the fixed UTC ten-second counter grid.
    #[must_use]
    pub fn new(dialect: Dialect) -> Self {
        Self {
            dialect,
            closed_through: 0,
            cells: BTreeMap::new(),
        }
    }

    /// Assign every line to `(end - CELL_NS, end]` using the captured receipt
    /// time. A bad line does not undo other valid lines in the same datagram.
    pub fn observe(
        &mut self,
        peer: IpAddr,
        received_unix_nano: u64,
        packet: &[u8],
    ) -> Result<LineCounts, CounterIngressError> {
        if packet.len() > MAX_DATAGRAM_BYTES {
            return Err(CounterIngressError::DatagramTooLarge);
        }
        let packet = packet.strip_suffix(b"\n").unwrap_or(packet);
        let lines = packet.split(|&b| b == b'\n');
        if lines.clone().take(MAX_LINES + 1).count() > MAX_LINES {
            return Err(CounterIngressError::TooManyLines);
        }
        let end = received_unix_nano
            .div_ceil(CELL_NS)
            .checked_mul(CELL_NS)
            .filter(|&t| t > 0 && t <= i64::MAX as u64)
            .ok_or(CounterIngressError::Timestamp)?;
        if end <= self.closed_through {
            return Err(CounterIngressError::Closed);
        }
        let mut counts = LineCounts::default();
        for bytes in lines {
            let line = parse::counter(self.dialect, bytes.strip_suffix(b"\r").unwrap_or(bytes));
            let result = line.and_then(|line| {
                if self.cells.len() == MAX_CELLS && !self.cells.contains_key(&end) {
                    return Err(Rejection::Limit);
                }
                self.cells.entry(end).or_default().add(peer, line)
            });
            match result {
                Ok(()) => counts.accepted += 1,
                Err(Rejection::Invalid) => counts.invalid += 1,
                Err(Rejection::Unsupported) => counts.unsupported += 1,
                Err(Rejection::Limit) => counts.limited += 1,
            }
        }
        Ok(counts)
    }

    /// Oldest nonempty cell boundary for the owner's timer, in Unix nanoseconds.
    #[must_use]
    pub fn next_cell_end(&self) -> Option<u64> {
        self.cells.first_key_value().map(|(&end, _)| end)
    }

    /// After draining all captured receipts through `through_unix_nano`, close
    /// elapsed cells and take at most one nonempty native batch (oldest first).
    /// Call again to drain the rest. The caller owns handoff of the returned batch.
    pub fn flush_next(
        &mut self,
        through_unix_nano: u64,
    ) -> Result<Option<Metrics>, CounterIngressError> {
        if through_unix_nano > i64::MAX as u64 {
            return Err(CounterIngressError::Timestamp);
        }
        self.closed_through = self
            .closed_through
            .max(through_unix_nano / CELL_NS * CELL_NS);
        let Some(entry) = self
            .cells
            .first_entry()
            .filter(|e| *e.key() <= self.closed_through)
        else {
            return Ok(None);
        };
        let result = entry.get().metrics(*entry.key())?;
        drop(entry.remove());
        Ok(Some(result))
    }
}
