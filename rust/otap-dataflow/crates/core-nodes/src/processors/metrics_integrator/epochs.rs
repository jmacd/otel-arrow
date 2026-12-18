// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Resolve cumulative observations before projecting away the writer or allocating windows.

use super::{
    ClockedRecord, InputJournal, InputOrdinal, JournalError, LocalInput,
    journal::{RecoveryStart, visit_segment},
};
use otel_arrow_dfe_pdata_views::views::metrics::Value;
use otel_arrow_dfe_quiver::segment::SegmentSeq;
use std::collections::{BTreeMap, BTreeSet};
use std::{ops::ControlFlow, sync::Arc};

mod carry;
mod inactivity;
mod input;
mod service;
mod service_head;
mod timeout_view;
pub use service::{ServiceCounterTotal, ServiceCounterWindow};
pub use service_head::{
    PublishedServiceCounters, ServiceCounterPublisher, ServiceCounterReadLease,
    ServiceCounterReader, StrictServiceConfig,
};
pub use timeout_view::{
    CounterTimeoutBatch, CounterTimeoutCursor, CounterTimeoutView, MissingCounter,
};
#[cfg(test)]
mod tests;

/// One writer and series within a selected cumulative monotonic metric name and unit.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CounterContributor {
    /// Designated resource attribute `service.name` (the Prometheus scrape job).
    pub job: String,
    /// Designated resource attribute `service.instance.id`.
    pub instance: String,
    /// Instrumentation scope name and version.
    pub scope: (String, String),
    /// Key-sorted string point attributes, before grouping.
    pub labels: Vec<(String, String)>,
}

/// A durable receipt-clock decision, separate from measurement-time intervals.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CounterTimeout {
    /// Most recent matching input before the silence.
    pub last_receipt: InputOrdinal,
    /// Last valued measurement endpoint before the silence (not the receipt clock).
    pub last_measurement_unix_nano: u64,
    /// When the contributor's receipt timeout elapsed, in Unix nanoseconds.
    pub deadline_unix_nano: u64,
    /// Actual receipt-clock sample at `decision`, possibly later than the deadline.
    pub detected_unix_nano: u64,
    /// First clocked input that established the timeout.
    pub decision: InputOrdinal,
    /// First subsequent receipt of new valued evidence, if any by the requested cut.
    /// It can be the decision itself when input arrives after an idle deadline.
    pub next_valued_receipt: Option<InputOrdinal>,
}

/// Evidence for one contributor. Measurement times are in Unix nanoseconds.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum CounterEvidence {
    /// Inferred no-value transition in receipt time. It does not declare a measurement reset.
    Inactivity(CounterTimeout),
    /// A valued unknown-start marker. Its value is a baseline, not an increment.
    Baseline {
        /// Start of the observed sequence.
        at: u64,
        /// First reading.
        value: Value,
    },
    /// Measured change over `(from, to]`. Only the prefix through `retain_through` belongs
    /// to this epoch. If clipped, a window allocator needs the original duration and change.
    Interval {
        /// Resolved input epoch start.
        epoch: u64,
        /// Exclusive start of the source interval.
        from: u64,
        /// Inclusive end of the source interval.
        to: u64,
        /// Difference between its readings, or the reading since a known zero.
        increase: Value,
        /// `to`, or a younger epoch's start if it cuts this interval short.
        retain_through: u64,
        /// An explicit absence or a receipt timeout interrupts coverage between these readings.
        spans_absence: bool,
    },
    /// No measured change or rate is known over `(from, to]`.
    Gap {
        /// Last covered endpoint.
        from: u64,
        /// Next epoch start or unknown-start baseline.
        to: u64,
    },
    /// Explicit `NO_RECORDED_VALUE`, independent of any numeric placeholder.
    Absent {
        /// Time of the no-value observation.
        at: u64,
    },
    /// Diagnostic: discard the older epoch's tail; never add both epochs over the overlap.
    Overlap {
        /// Older epoch start.
        older: u64,
        /// Younger epoch start.
        younger: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Sample {
    start: Option<u64>,
    end: u64,
    value: Option<Value>,
}

#[derive(Clone, Copy, Default)]
struct CutTimes {
    stamp: Option<ClockedRecord>,
    opening: Option<u64>,
    closing: Option<u64>,
    location: Option<otel_arrow_dfe_quiver::BundleRef>,
}

const MAX_INPUT_RECORDS: u64 = 4096;

impl InputJournal {
    /// Resolve a cumulative counter at one accepted cut of a retained genesis prefix.
    /// This embedded operation may finalize WAL data for scanning. It does not publish
    /// a snapshot, consume a marker, or advance the input bookmark. Receipt-clock
    /// decisions follow the measurement evidence, in input ordinal order.
    pub async fn resolve_counter_epochs(
        &mut self,
        cut: InputOrdinal,
        name: &str,
        unit: &str,
    ) -> Result<BTreeMap<CounterContributor, Vec<CounterEvidence>>, JournalError> {
        let (ledger, _) = self.scan_counters(None, cut, name, unit).await?;
        tokio::task::spawn_blocking(move || ledger.finish()).await?
    }

    async fn scan_counters(
        &mut self,
        opening: Option<InputOrdinal>,
        cut: InputOrdinal,
        name: &str,
        unit: &str,
    ) -> Result<(input::Ledger, CutTimes), JournalError> {
        self.scan_from(None, opening, cut, name, unit).await
    }

    async fn scan_from(
        &mut self,
        mut base: Option<Arc<carry::Carry>>,
        opening: Option<InputOrdinal>,
        cut: InputOrdinal,
        name: &str,
        unit: &str,
    ) -> Result<(input::Ledger, CutTimes), JournalError> {
        if Some(cut) > self.accepted_through()? {
            return Err(JournalError::Invalid("counter cut beyond accepted input"));
        }
        let start = base.as_ref().map_or(RecoveryStart::GENESIS, |b| b.start());
        let before = start.before.map_or(0, |n| n.0.get());
        if cut.0.get() <= before || cut.0.get() - before > MAX_INPUT_RECORDS {
            return Err(JournalError::Invalid("counter cut exceeds replay limit"));
        }
        if self.engine.replay_keep_from() != Some(start.segment) {
            return Err(JournalError::Invalid(
                "counter resolution requires retained predecessors",
            ));
        }
        let mut ledger = input::Ledger::new(name, unit)?;
        self.engine.flush().await?;
        let end = self
            .engine
            .replay_finalized_end()
            .expect("bookmarked input journal");
        let mut through = start.before;
        let mut times = CutTimes::default();
        // Offload blocking Arrow/segment reads one segment at a time so cancelling a scan
        // does not leave the entire remaining journal queued on the blocking pool.
        for raw in start.segment.raw()..end.raw() {
            let store = Arc::clone(self.engine.segment_store());
            let first_index = if raw == start.segment.raw() {
                start.first_index
            } else {
                0
            };
            let seed = base.take();
            let stop;
            (ledger, through, times, stop) = tokio::task::spawn_blocking(move || {
                if let Some(seed) = &seed {
                    ledger.seed(seed)?;
                }
                let stop = visit_segment(
                    &store,
                    SegmentSeq::new(raw),
                    first_index,
                    &mut through,
                    |location, ordinal, input, stamp| {
                        if let Some(seed) = &seed
                            && ordinal.0 == seed.ordinal
                        {
                            seed.check_marker(&input, stamp)?;
                        }
                        let boundary = match input {
                            LocalInput::Metrics(metrics) => {
                                ledger.observe(metrics)?;
                                None
                            }
                            LocalInput::Cutoff { boundary_unix_nano } => Some(boundary_unix_nano),
                        };
                        if let Some(stamp) = stamp {
                            ledger.advance_receipts(stamp.receipt, ordinal, boundary.is_some())?;
                        }
                        if Some(ordinal) == opening {
                            times.opening = boundary;
                        }
                        Ok(if ordinal == cut {
                            times.closing = boundary;
                            times.stamp = stamp;
                            times.location = Some(location);
                            ControlFlow::Break(())
                        } else {
                            ControlFlow::Continue(())
                        })
                    },
                )?;
                Ok::<_, JournalError>((ledger, through, times, stop))
            })
            .await??;
            if stop.is_break() {
                return Ok((ledger, times));
            }
        }
        Err(JournalError::Invalid(
            "accepted counter input cut missing from journal",
        ))
    }
}

// Keep integer arithmetic exact above 2^53. Values were checked finite and nonnegative
// at ingestion, so subtracting ordered like-typed readings cannot overflow.
fn difference(old: Value, new: Value) -> Result<Option<Value>, JournalError> {
    match (old, new) {
        (Value::Integer(a), Value::Integer(b)) => Ok((a <= b).then_some(Value::Integer(b - a))),
        (Value::Double(a), Value::Double(b)) => Ok((a <= b).then_some(Value::Double(b - a))),
        _ => Err(JournalError::Invalid(
            "counter numeric type changed within an epoch",
        )),
    }
}

#[derive(Default)]
struct Epoch {
    samples: Vec<Sample>,
    inferred_reset: bool,
}

fn partition(samples: Vec<Sample>) -> Result<BTreeMap<u64, Epoch>, JournalError> {
    partition_from(samples, None)
}

fn partition_from(
    mut samples: Vec<Sample>,
    inferred_start: Option<u64>,
) -> Result<BTreeMap<u64, Epoch>, JournalError> {
    // At one endpoint consider valued explicit starts before assigning missing starts
    // and absences. A no-value observation never creates a measurement epoch.
    samples.sort_unstable_by_key(|s| (s.end, s.value.is_none(), s.start.is_none(), s.start));
    let mut epochs: BTreeMap<_, _> = samples
        .iter()
        .filter(|s| s.value.is_some())
        .filter_map(|s| s.start)
        .map(|start| (start, Epoch::default()))
        .collect();
    // The decrease that proved this reset may have been reclaimed. Keep the observed
    // baseline authoritative if an older, explicitly dated epoch arrives again.
    if let Some(start) = inferred_start {
        epochs.entry(start).or_default().inferred_reset = true;
    }
    let mut last = None;
    for s in samples {
        // Zero is a holding area for absences before the first valued observation.
        let active = epochs.range(..=s.end).next_back().map_or(0, |(&k, _)| k);
        let epoch = match (s.value, s.start) {
            (None, Some(start)) if start < active => continue,
            (None, _) => active,
            (Some(_), Some(start)) if start < active => start,
            (Some(value), _) => {
                let mut epoch = if active == 0 { s.end } else { active };
                if let Some((old_epoch, end, old)) = last
                    && old_epoch == epoch
                    && end != s.end
                    && difference(old, value)?.is_none()
                {
                    if s.start.is_some() {
                        return Err(JournalError::Invalid(
                            "counter decreased within a reported epoch",
                        ));
                    }
                    epoch = s.end;
                    epochs.entry(epoch).or_default().inferred_reset = true;
                }
                last = Some((epoch, s.end, value));
                epoch
            }
        };
        let group = &mut epochs.entry(epoch).or_default().samples;
        if let Some(prev) = group.last()
            && prev.end == s.end
        {
            if prev.value != s.value {
                return Err(JournalError::Invalid(
                    "conflicting cumulative observations at one endpoint",
                ));
            }
        } else {
            group.push(s);
        }
    }
    Ok(epochs)
}

fn visit_intervals(
    samples: Vec<Sample>,
    gaps_after: &BTreeSet<u64>,
    emit: impl FnMut(CounterEvidence) -> Result<(), JournalError>,
) -> Result<(), JournalError> {
    visit_partition(partition(samples)?, gaps_after, emit)
}

fn visit_partition(
    epochs: BTreeMap<u64, Epoch>,
    gaps_after: &BTreeSet<u64>,
    mut emit: impl FnMut(CounterEvidence) -> Result<(), JournalError>,
) -> Result<(), JournalError> {
    let mut covered = None;
    let mut groups = epochs.into_iter().peekable();
    while let Some((epoch, group)) = groups.next() {
        let handoff = groups
            .peek()
            .map(|(start, next)| (*start, next.inferred_reset));
        if let Some(from) = covered
            && from < epoch
        {
            emit(CounterEvidence::Gap { from, to: epoch })?;
        }
        let mut previous = None;
        let mut absent = false;
        for s in group.samples {
            let Some(value) = s.value else {
                emit(CounterEvidence::Absent { at: s.end })?;
                absent = true;
                continue;
            };
            let (from, increase) = match previous {
                Some((time, old)) => (
                    time,
                    difference(old, value)?.ok_or(JournalError::Invalid(
                        "counter decreased within a reported epoch",
                    ))?,
                ),
                None => (epoch, value),
            };
            let overlap = handoff.filter(|&(start, _)| start < s.end);
            // A missing-start decrease gives no timestamp for the reset. A delayed old
            // packet cannot turn the gap before that baseline into a measured prefix.
            let retain_through = match overlap {
                Some((_, true)) => from,
                Some((start, false)) => start,
                None => s.end,
            };
            if s.end == epoch {
                emit(CounterEvidence::Baseline { at: s.end, value })?;
            } else if from < retain_through {
                let spans_absence = absent || previous.is_some() && gaps_after.contains(&from);
                emit(CounterEvidence::Interval {
                    epoch,
                    from,
                    to: s.end,
                    increase,
                    retain_through,
                    // A return can establish a change from its measured predecessor, but
                    // not the timing inside the gap. A genuinely new known zero has no
                    // predecessor and does not inherit the previous epoch's gap.
                    spans_absence,
                })?;
            }
            covered = Some(retain_through);
            if let Some((younger, _)) = overlap {
                emit(CounterEvidence::Overlap {
                    older: epoch,
                    younger,
                })?;
                break;
            }
            previous = Some((s.end, value));
            absent = false;
        }
    }
    Ok(())
}
