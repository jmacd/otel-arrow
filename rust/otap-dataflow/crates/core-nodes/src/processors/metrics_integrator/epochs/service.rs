// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Strict whole-interval counter accounting at a retained journal cut.

use super::super::counter_pane::MAX_SERVICES;
use super::{
    ClockedRecord, CounterEvidence, CounterTimeout, Epoch, InputJournal, InputOrdinal,
    JournalError, Value,
};
use std::collections::BTreeMap;

/// Measured subtotal and coverage for one `service.name`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct ServiceCounterTotal {
    /// Sum of accepted whole changes. `None` means no measured change was available;
    /// a measured zero is `Some(0)`.
    pub value: Option<Value>,
    /// Missing coverage can affect this subtotal. This is not an assigned wire flag.
    pub uncertain: bool,
    /// Overlapping source intervals that would require splitting at a range or epoch boundary.
    pub unallocated_intervals: usize,
}

impl ServiceCounterTotal {
    fn add(&mut self, increase: Value) -> Result<(), JournalError> {
        self.value = Some(match (self.value, increase) {
            (None, n) => n,
            (Some(Value::Integer(a)), Value::Integer(b)) => Value::Integer(
                a.checked_add(b)
                    .ok_or(JournalError::Invalid("integer service counter overflow"))?,
            ),
            (Some(Value::Double(a)), Value::Double(b)) => {
                let n = a + b;
                if !n.is_finite() {
                    return Err(JournalError::Invalid("floating service counter overflow"));
                }
                Value::Double(n)
            }
            _ => {
                return Err(JournalError::Invalid(
                    "mixed integer and double service counter changes",
                ));
            }
        });
        Ok(())
    }
}

/// An owned evaluation of `(start, end]` as of the closing cutoff, not a publication token.
#[derive(Debug, PartialEq)]
pub struct ServiceCounterWindow {
    /// Selected cumulative monotonic metric name.
    pub name: String,
    /// Selected metric unit.
    pub unit: String,
    /// Recorded decision supplying the exclusive start.
    pub opening_cut: InputOrdinal,
    /// Inclusive input position used to resolve the contributors.
    pub closing_cut: InputOrdinal,
    /// Exclusive measurement-time boundary.
    pub start_unix_nano: u64,
    /// Inclusive measurement-time boundary.
    pub end_unix_nano: u64,
    /// Subtotals by designated service name, after independent writer resolution.
    pub services: BTreeMap<String, ServiceCounterTotal>,
}

impl InputJournal {
    /// Evaluate whole counter changes by service between two recorded event-time cutoffs.
    /// Use the output epoch's opening cutoff for a cumulative subtotal. The retained
    /// prefix before the opening remains available for predecessor resolution. Evaluating
    /// a different range neither rolls the output epoch nor releases contributor state.
    pub async fn evaluate_service_counters(
        &mut self,
        opening: InputOrdinal,
        closing: InputOrdinal,
        name: &str,
        unit: &str,
    ) -> Result<ServiceCounterWindow, JournalError> {
        self.service_window_at(None, opening, closing, name, unit)
            .await
            .map(|(window, _)| window)
    }

    pub(super) async fn service_window_at(
        &mut self,
        base: Option<std::sync::Arc<super::carry::Carry>>,
        opening: InputOrdinal,
        closing: InputOrdinal,
        name: &str,
        unit: &str,
    ) -> Result<(ServiceCounterWindow, ClockedRecord), JournalError> {
        if opening >= closing {
            return Err(JournalError::Invalid(
                "expected ordered service counter cuts",
            ));
        }
        let (ledger, times) = self
            .scan_from(base, Some(opening), closing, name, unit)
            .await?;
        let (Some(start), Some(end)) = (times.opening, times.closing) else {
            return Err(JournalError::Invalid(
                "service counter range requires two recorded cutoffs",
            ));
        };
        if start == 0 || start >= end || end > i64::MAX as u64 {
            return Err(JournalError::Invalid(
                "expected increasing positive service counter boundaries",
            ));
        }
        let stamp = times.stamp.ok_or(JournalError::Invalid(
            "service counter range needs a receipt-clocked cutoff",
        ))?;
        // Keep the event-time partition, validation and reduction off the pipeline thread.
        let window = tokio::task::spawn_blocking(move || {
            ledger.group_by_service(opening, closing, start, end)
        })
        .await??;
        Ok((window, stamp))
    }
}

impl ServiceCounterWindow {
    pub(super) fn merge(
        &mut self,
        service: String,
        writer: ServiceCounterTotal,
    ) -> Result<(), JournalError> {
        if writer.value.is_none() && !writer.uncertain {
            return Ok(());
        }
        if self.services.len() == MAX_SERVICES && !self.services.contains_key(&service) {
            return Err(JournalError::Invalid(
                "service counter group capacity exceeded",
            ));
        }
        let total = self.services.entry(service).or_default();
        if let Some(n) = writer.value {
            total.add(n)?;
        }
        total.uncertain |= writer.uncertain;
        total.unallocated_intervals += writer.unallocated_intervals;
        Ok(())
    }
}

pub(super) struct WriterWindow {
    start: u64,
    end: u64,
    total: ServiceCounterTotal,
    absent: Option<u64>,
    had_coverage: bool,
    confirmed: BTreeMap<u64, (u64, u64)>,
}

impl WriterWindow {
    pub(super) fn new(
        start: u64,
        end: u64,
        epochs: &BTreeMap<u64, Epoch>,
        timeouts: &[CounterTimeout],
    ) -> Self {
        // Changes telescope between readings with the same reported start. Only use
        // anchors included in this window and retained on the owning side of a handoff.
        let mut confirmed = BTreeMap::new();
        let mut groups = epochs.iter().peekable();
        let returned = timeouts.iter().any(|gap| gap.next_valued_receipt.is_some());
        while let Some((&epoch, group)) = groups.next() {
            if !returned && group.samples.iter().all(|s| s.value.is_some()) {
                continue;
            }
            let upper = groups.peek().map_or(end, |next| end.min(*next.0));
            let mut anchors = group
                .samples
                .iter()
                .filter(|s| {
                    s.start == Some(epoch) && s.value.is_some() && (start..=upper).contains(&s.end)
                })
                .map(|s| s.end);
            if let Some(first) = anchors.next() {
                let last = anchors.next_back().unwrap_or(first);
                let valued_baseline = group
                    .samples
                    .iter()
                    .any(|s| s.end == epoch && s.value.is_some());
                let lower = if start <= epoch && !valued_baseline {
                    epoch
                } else {
                    first
                };
                if lower < last {
                    let _ = confirmed.insert(epoch, (lower, last));
                }
            }
        }
        Self {
            start,
            end,
            total: ServiceCounterTotal::default(),
            absent: None,
            had_coverage: false,
            confirmed,
        }
    }

    fn overlaps(&self, from: u64, to: u64) -> bool {
        from < to && from < self.end && self.start < to
    }

    fn present(&mut self, covered_from: u64) {
        if let Some(at) = self.absent.take()
            && self.overlaps(at, covered_from)
        {
            self.total.uncertain = true;
        }
    }

    pub(super) fn observe(&mut self, evidence: CounterEvidence) -> Result<(), JournalError> {
        match evidence {
            CounterEvidence::Interval {
                epoch,
                from,
                to,
                increase,
                retain_through,
                spans_absence,
            } => {
                self.had_coverage |= retain_through <= self.end;
                if to == retain_through && to <= self.end {
                    self.present(from);
                }
                if self.overlaps(from, retain_through) {
                    if from < self.start || to > self.end || retain_through != to {
                        self.total.uncertain = true;
                        self.total.unallocated_intervals += 1;
                    } else {
                        self.total.add(increase)?;
                        self.total.uncertain |= spans_absence
                            && !self
                                .confirmed
                                .get(&epoch)
                                .is_some_and(|&(left, right)| left <= from && to <= right);
                    }
                }
            }
            CounterEvidence::Baseline { at, .. } if at <= self.end => {
                self.present(at);
                // Later holes between epochs are explicit Gap records. A valued
                // handoff at an already covered endpoint is not another hole.
                self.total.uncertain |= !self.had_coverage && self.start < at;
                self.had_coverage = true;
            }
            CounterEvidence::Absent { at } if at <= self.end => {
                let _ = self.absent.get_or_insert(at);
            }
            CounterEvidence::Gap { from, to } => self.total.uncertain |= self.overlaps(from, to),
            CounterEvidence::Inactivity(gap) => {
                self.total.uncertain |=
                    gap.next_valued_receipt.is_none() && gap.last_measurement_unix_nano < self.end;
            }
            _ => (),
        }
        Ok(())
    }

    pub(super) fn finish(mut self) -> ServiceCounterTotal {
        self.total.uncertain |= self.absent.is_some();
        self.total
    }
}
