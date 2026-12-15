// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Private replay seed at a closed output epoch. The marked cutoff itself remains
//! pinned so recovery can verify the ordinal, event time and receipt clock.

use super::super::{
    ReceiptClock,
    counter_pane::{MAX_LABEL, MAX_SERVICES},
    journal::RecoveryStart,
};
use super::{
    ClockedRecord, CounterContributor, InputOrdinal, JournalError, LocalInput, Sample, Value,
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
            value: Some(self.value()),
        }
    }

    fn value(&self) -> Value {
        match self.value {
            Number::Integer(n) => Value::Integer(n),
            Number::DoubleBits(bits) => Value::Double(f64::from_bits(bits)),
        }
    }

    fn valid(&self, boundary: u64) -> bool {
        self.end.get() <= boundary
            && self.start.is_none_or(|s| s <= self.end)
            && match self.value() {
                Value::Integer(n) => n >= 0,
                Value::Double(n) => n.is_finite() && n >= 0.0,
            }
    }
}

impl Carry {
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
                s.rollover && s.receipt.at == self.receipt && s.receipt.timeout == self.timeout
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
            || self.writers.len() > MAX_SERVICES
            || self.writers.windows(2).any(|p| p[0].key >= p[1].key)
        {
            return Err(JournalError::Invalid(
                "invalid service recovery coordinates or writer order",
            ));
        }
        for w in &self.writers {
            let k = &w.key;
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
                || w.ordinal >= self.ordinal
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
                    || super::difference(anchor.value(), w.last.value())?.is_none())
            {
                return Err(JournalError::Invalid(
                    "invalid service predecessor epoch anchor",
                ));
            }
        }
        Ok(())
    }
}
