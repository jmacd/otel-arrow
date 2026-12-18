// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Private replay seed at a closed output epoch. The marked cutoff itself remains
//! pinned so recovery can verify the ordinal, event time and receipt clock.

use super::super::{
    ReceiptClock,
    counter_pane::{MAX_LABEL, MAX_SERVICES, MAX_SOURCE_CELLS},
    journal::RecoveryStart,
};
use super::{
    ClockedRecord, CounterContributor, CounterTimeout, InputOrdinal, JournalError, LocalInput,
    Sample, Value,
};
use otel_arrow_dfe_quiver::segment::SegmentSeq;
use serde::{Deserialize, Serialize};
use std::num::NonZeroU64;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Carry {
    pub sequence: NonZeroU64,
    pub ordinal: NonZeroU64,
    pub boundary: u64,
    pub segment: u64,
    pub index: u32,
    pub receipt: u64,
    pub timeout: NonZeroU64,
    pub writers: Vec<Continuing>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub automatic: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deferred: Vec<Deferred>,
}

/// Observations already accepted during the lateness allowance can belong to
/// the next epoch, including a timeout or explicit absence for that writer.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Deferred {
    pub key: CounterContributor,
    pub samples: Vec<Point>,
    pub armed: Option<(u64, InputOrdinal)>,
    pub inferred_start: Option<u64>,
    pub gaps: Vec<CounterTimeout>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Point(Option<u64>, u64, Option<Number>);

impl Point {
    pub(super) fn of(s: Sample) -> Self {
        Self(
            s.start,
            s.end,
            s.value.map(|n| match n {
                Value::Integer(v) => Number::Integer(v),
                Value::Double(v) => Number::DoubleBits(v.to_bits()),
            }),
        )
    }
    pub(super) fn sample(&self) -> Sample {
        Sample {
            start: self.0,
            end: self.1,
            value: self.2.as_ref().map(Number::value),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Continuing {
    pub key: CounterContributor,
    pub receipt: u64,
    pub ordinal: NonZeroU64,
    // Keep a real epoch anchor when the last observation alone lacks a start.
    pub anchor: Option<Reading>,
    pub last: Reading,
    pub inferred_reset: bool,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Reading {
    start: Option<NonZeroU64>,
    end: NonZeroU64,
    value: Number,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Number {
    Integer(i64),
    // Preserve the exact bits across JSON metadata round trips.
    DoubleBits(u64),
}

impl Number {
    fn value(&self) -> Value {
        match *self {
            Self::Integer(n) => Value::Integer(n),
            Self::DoubleBits(bits) => Value::Double(f64::from_bits(bits)),
        }
    }

    fn valid(&self) -> bool {
        match self.value() {
            Value::Integer(n) => n >= 0,
            Value::Double(n) => n.is_finite() && n >= 0.0,
        }
    }
}

impl Reading {
    pub(super) fn of(s: Sample) -> Result<Self, JournalError> {
        Ok(Self {
            start: s.start.and_then(NonZeroU64::new),
            end: NonZeroU64::new(s.end)
                .ok_or(JournalError::Invalid("zero predecessor endpoint"))?,
            value: match s.value {
                Some(Value::Integer(n)) => Number::Integer(n),
                Some(Value::Double(n)) => Number::DoubleBits(n.to_bits()),
                None => return Err(JournalError::Invalid("missing active predecessor value")),
            },
        })
    }

    pub(super) fn sample(&self) -> Sample {
        Sample {
            start: self.start.map(NonZeroU64::get),
            end: self.end.get(),
            value: Some(self.value.value()),
        }
    }

    fn valid(&self, boundary: u64) -> bool {
        self.end.get() <= boundary && self.start.is_none_or(|s| s <= self.end) && self.value.valid()
    }
}

impl Carry {
    pub(super) fn last_data_receipt(&self) -> Option<u64> {
        self.writers
            .iter()
            .map(|w| w.receipt)
            .chain(
                self.deferred
                    .iter()
                    .filter_map(|w| w.armed.map(|(at, _)| at)),
            )
            .max()
    }

    pub(super) fn start(&self) -> RecoveryStart {
        RecoveryStart {
            segment: SegmentSeq::new(self.segment),
            before: NonZeroU64::new(self.ordinal.get() - 1).map(InputOrdinal),
            first_index: self.index,
            clock: Some(ReceiptClock {
                at: self.receipt,
                timeout: self.timeout,
            }),
        }
    }

    pub(super) fn check_marker(
        &self,
        input: &LocalInput,
        stamp: Option<ClockedRecord>,
    ) -> Result<(), JournalError> {
        if !matches!(input, LocalInput::Cutoff { boundary_unix_nano } if *boundary_unix_nano == self.boundary)
            || !stamp.is_some_and(|s| {
                s.rollover
                    && s.final_rollover == self.automatic
                    && s.receipt.at == self.receipt
                    && s.receipt.timeout == self.timeout
            })
        {
            return Err(JournalError::Invalid(
                "service recovery seed disagrees with raw rollover",
            ));
        }
        Ok(())
    }

    pub(super) fn validate(&self) -> Result<(), JournalError> {
        let previous_records = self.ordinal.get().checked_sub(u64::from(self.index) + 1);
        if self.ordinal.get() <= 1
            || previous_records.is_none_or(|n| n < self.segment || self.segment == 0 && n != 0)
            || self.writers.len() + self.deferred.len() > MAX_SERVICES
            || !self.automatic && !self.deferred.is_empty()
            || self.deferred.windows(2).any(|p| p[0].key >= p[1].key)
            || self.writers.windows(2).any(|p| p[0].key >= p[1].key)
        {
            return Err(JournalError::Invalid(
                "invalid service recovery coordinates or writer order",
            ));
        }
        for k in self
            .writers
            .iter()
            .map(|w| &w.key)
            .chain(self.deferred.iter().map(|w| &w.key))
        {
            if k.job.is_empty()
                || k.instance.is_empty()
                || [&k.job, &k.instance, &k.scope.0, &k.scope.1]
                    .iter()
                    .any(|s| s.len() > MAX_LABEL)
                || k.labels.len() > super::input::MAX_LABELS
                || k.labels
                    .iter()
                    .any(|(k, v)| k.is_empty() || k.len() > MAX_LABEL || v.len() > MAX_LABEL)
                || k.labels.windows(2).any(|p| p[0].0 >= p[1].0)
            {
                return Err(JournalError::Invalid("invalid carried contributor key"));
            }
        }
        let mut points = 0;
        for w in &self.writers {
            points += 1 + usize::from(w.anchor.is_some());
            if w.ordinal >= self.ordinal
                || w.receipt > self.receipt
                || self.receipt - w.receipt >= self.timeout.get()
                || !w.last.valid(self.boundary)
                || w.inferred_reset && w.anchor.as_ref().unwrap_or(&w.last).start.is_some()
            {
                return Err(JournalError::Invalid("invalid continuing service writer"));
            }
            if let Some(anchor) = &w.anchor
                && (!anchor.valid(self.boundary)
                    || anchor.end >= w.last.end
                    || w.last.start.is_some()
                    || super::difference(anchor.value.value(), w.last.value.value())?.is_none())
            {
                return Err(JournalError::Invalid(
                    "invalid service predecessor epoch anchor",
                ));
            }
        }
        for w in &self.deferred {
            points += w.samples.len();
            if self
                .writers
                .binary_search_by(|old| old.key.cmp(&w.key))
                .is_ok()
                || points > MAX_SOURCE_CELLS
                || !w.samples.iter().any(|s| s.1 > self.boundary)
                || w.samples.iter().any(|s| {
                    s.1 == 0
                        || s.1 > i64::MAX as u64
                        || s.0.is_some_and(|start| start == 0 || start > s.1)
                        || s.2.as_ref().is_some_and(|n| !n.valid())
                })
                || w.inferred_start
                    .is_some_and(|start| !w.samples.iter().any(|s| s.1 == start && s.2.is_some()))
                || w.armed.is_some_and(|(at, ordinal)| {
                    ordinal.0 >= self.ordinal
                        || at > self.receipt
                        || self.receipt - at >= self.timeout.get()
                })
                || w.gaps.windows(2).any(|p| p[0].decision >= p[1].decision)
                || w.gaps.iter().any(|gap| {
                    gap.last_receipt >= gap.decision
                        || gap.decision.0 > self.ordinal
                        || gap.deadline_unix_nano > gap.detected_unix_nano
                        || gap.detected_unix_nano > self.receipt
                        || gap
                            .next_valued_receipt
                            .is_some_and(|next| next < gap.decision || next.0 >= self.ordinal)
                })
            {
                return Err(JournalError::Invalid(
                    "invalid deferred service observations",
                ));
            }
        }
        Ok(())
    }
}
