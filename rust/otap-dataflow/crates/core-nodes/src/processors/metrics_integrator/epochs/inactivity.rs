// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::super::{InputOrdinal, ReceiptClock};
use super::{CounterTimeout, JournalError, Sample, partition_from};

#[derive(Default)]
pub(super) struct Receipts {
    processed: usize,
    mixed_starts: bool,
    max_end: u64,
    last_observation: Option<Sample>,
    armed: Option<(u64, InputOrdinal)>,
    pub(super) inferred_start: Option<u64>,
    pub(super) history: Vec<CounterTimeout>,
}

impl Receipts {
    pub(super) fn restore(
        samples: &[Sample],
        saved: &super::carry::Deferred,
    ) -> Result<Self, JournalError> {
        let groups = partition_from(samples.to_vec(), saved.inferred_start)?;
        let latest = groups
            .last_key_value()
            .and_then(|(_, group)| group.samples.last())
            .copied();
        if saved.armed.is_some() && latest.is_none_or(|s| s.value.is_none()) {
            return Err(JournalError::Invalid(
                "armed deferred writer lacks a valued reading",
            ));
        }
        Ok(Self {
            processed: samples.len(),
            mixed_starts: samples.iter().any(|s| s.start != samples[0].start),
            max_end: samples.iter().map(|s| s.end).max().unwrap_or(0),
            last_observation: latest,
            armed: saved.armed,
            inferred_start: saved.inferred_start,
            history: saved.gaps.clone(),
        })
    }

    pub(super) fn active_receipt(&self) -> Option<(u64, InputOrdinal)> {
        self.armed
    }

    pub(super) fn from_predecessor(
        samples: &[Sample],
        at: u64,
        ordinal: InputOrdinal,
        inferred_reset: bool,
    ) -> Self {
        let last = samples.last().expect("validated predecessor");
        Self {
            processed: samples.len(),
            mixed_starts: samples[0].start != last.start,
            max_end: last.end,
            last_observation: Some(*last),
            armed: Some((at, ordinal)),
            inferred_start: inferred_reset.then_some(samples[0].end),
            history: Vec::new(),
        }
    }

    pub(super) fn advance(
        &mut self,
        clock: ReceiptClock,
        ordinal: InputOrdinal,
        cutoff: bool,
        samples: &[Sample],
        remaining_work: &mut usize,
    ) -> Result<(), JournalError> {
        if let Some((at, last_receipt)) = self.armed {
            // A cutoff at equality establishes expiry; a receipt at equality can refresh first.
            let elapsed = clock
                .at
                .checked_sub(at)
                .ok_or(JournalError::Invalid("receipt clock moved backwards"))?;
            if elapsed > clock.timeout.get() || cutoff && elapsed == clock.timeout.get() {
                self.history.push(CounterTimeout {
                    last_receipt,
                    last_measurement_unix_nano: self
                        .last_observation
                        .expect("armed by a valued observation")
                        .end,
                    deadline_unix_nano: at + clock.timeout.get(),
                    detected_unix_nano: clock.at,
                    decision: ordinal,
                    next_valued_receipt: None,
                });
                self.armed = None;
            }
        }
        if self.processed == samples.len() {
            return Ok(());
        }
        let latest = self.latest(samples, remaining_work)?;
        if latest != self.last_observation {
            self.last_observation = latest;
            if latest.is_some_and(|s| s.value.is_some()) {
                if let Some(gap) = self.history.last_mut()
                    && gap.next_valued_receipt.is_none()
                {
                    gap.next_valued_receipt = Some(ordinal);
                }
                self.armed = Some((clock.at, ordinal));
            } else {
                self.armed = None;
            }
        } else if self.armed.is_some() {
            // Backfill and retries are receipts, but do not reverse a missing transition.
            self.armed = Some((clock.at, ordinal));
        }
        Ok(())
    }

    fn latest(
        &mut self,
        samples: &[Sample],
        remaining_work: &mut usize,
    ) -> Result<Option<Sample>, JournalError> {
        let mut latest = self.last_observation;
        let mut rebuild = false;
        for &s in &samples[self.processed..] {
            self.mixed_starts |= s.start != samples[0].start;
            if !self.mixed_starts {
                if latest.is_none_or(|old| s.end > old.end) {
                    latest = Some(s);
                }
            } else if Some(s) != latest {
                // In time order, an undated observation belongs to the active epoch.
                // A genuinely younger valued start beyond all observations also owns
                // its endpoint. For ambiguous overlaps use the same partition as rates.
                if s.end > self.max_end
                    && (s.start.is_none()
                        || s.value.is_some()
                            && (s.start.is_some_and(|start| start > self.max_end)
                                || latest.is_some_and(|old| {
                                    old.value.is_some() && old.start == s.start
                                })))
                {
                    latest = Some(s);
                } else {
                    rebuild = true;
                }
            }
            self.max_end = self.max_end.max(s.end);
        }
        self.processed = samples.len();
        if rebuild {
            *remaining_work =
                remaining_work
                    .checked_sub(samples.len())
                    .ok_or(JournalError::Invalid(
                        "inactivity epoch replay work limit exceeded",
                    ))?;
            let groups = partition_from(samples.to_vec(), self.inferred_start)?;
            latest = groups
                .last_key_value()
                .and_then(|(_, e)| e.samples.last().copied());
        }
        Ok(latest)
    }
}
