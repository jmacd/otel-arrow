// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Read-only projections of inferred absences at a clocked input cut.

use super::{CounterContributor, InputJournal, InputOrdinal, JournalError};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, num::NonZeroU64, ops::Bound};

/// An inferred `UNCERTAIN | NO_RECORDED_VALUE` transition. Both timestamps use
/// the integrator's receipt clock; neither is a counter measurement timestamp.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MissingCounter<'a> {
    /// Selected cumulative monotonic metric.
    pub name: &'a str,
    /// Selected metric unit.
    pub unit: &'a str,
    /// Full writer and series identity, before grouping.
    pub contributor: &'a CounterContributor,
    /// Stable decision position in the selected store and feed.
    pub decision: InputOrdinal,
    /// When the contributor became overdue.
    pub deadline_unix_nano: u64,
    /// When an accepted input actually established the missing transition.
    pub detected_unix_nano: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Feed {
    incarnation: u128,
    name: String,
    unit: String,
}

/// Position of a whole marker batch. Persist per store and destination only after
/// its delivery contract is satisfied. This is not a sealed metric commit token.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CounterTimeoutCursor {
    feed: Feed,
    decision: NonZeroU64,
}

struct Row {
    contributor: usize,
    deadline: u64,
    still_missing: bool,
}

struct Decision {
    detected: u64,
    rows: Vec<Row>,
}

/// Materialized marker history at one retained cut. Reads require no writer,
/// storage I/O or clock sampling; visibility does not control push retention.
pub struct CounterTimeoutView {
    feed: Feed,
    cut: InputOrdinal,
    clock: u64,
    contributors: Vec<CounterContributor>,
    decisions: BTreeMap<InputOrdinal, Decision>,
}

impl InputJournal {
    /// Materialize a marker feed on the writer from a clocked genesis prefix.
    /// Hand the returned view to readers; do not replay the journal on each GET.
    pub async fn evaluate_counter_timeouts(
        &mut self,
        cut: InputOrdinal,
        name: &str,
        unit: &str,
    ) -> Result<CounterTimeoutView, JournalError> {
        let (ledger, times) = self.scan_counters(None, cut, name, unit).await?;
        let clock = times
            .stamp
            .ok_or(JournalError::Invalid(
                "timeout view requires a receipt-clocked journal",
            ))?
            .receipt
            .at;
        let feed = Feed {
            incarnation: self.incarnation,
            name: name.into(),
            unit: unit.into(),
        };
        // Validate and fold the bounded contributor histories off the pipeline thread.
        tokio::task::spawn_blocking(move || {
            let mut view = CounterTimeoutView {
                feed,
                cut,
                clock,
                contributors: Vec::new(),
                decisions: BTreeMap::new(),
            };
            ledger.visit_timeout_history(|key, gaps| {
                let contributor = view.contributors.len();
                view.contributors.push(key);
                for gap in gaps {
                    let decision = view
                        .decisions
                        .entry(gap.decision)
                        .or_insert_with(|| Decision {
                            detected: gap.detected_unix_nano,
                            rows: Vec::new(),
                        });
                    decision.rows.push(Row {
                        contributor,
                        deadline: gap.deadline_unix_nano,
                        still_missing: gap.next_valued_receipt.is_none(),
                    });
                }
            })?;
            Ok(view)
        })
        .await?
    }
}

impl CounterTimeoutView {
    /// Inclusive position this view was evaluated through.
    #[must_use]
    pub const fn cut(&self) -> InputOrdinal {
        self.cut
    }

    fn marker<'a>(
        &'a self,
        position: InputOrdinal,
        decision: &Decision,
        row: &Row,
    ) -> MissingCounter<'a> {
        MissingCounter {
            name: &self.feed.name,
            unit: &self.feed.unit,
            contributor: &self.contributors[row.contributor],
            decision: position,
            deadline_unix_nano: row.deadline,
            detected_unix_nano: decision.detected,
        }
    }

    /// Non-consuming pull: show an open transition for `[detection, detection + visibility)`
    /// in the recorded clock of this cut. A valued return supersedes it in later views.
    pub fn visible(
        &self,
        visibility_nanos: NonZeroU64,
    ) -> impl Iterator<Item = MissingCounter<'_>> {
        self.decisions
            .iter()
            .rev()
            .take_while(move |(_, d)| self.clock - d.detected < visibility_nanos.get())
            .flat_map(move |(&at, d)| {
                d.rows
                    .iter()
                    .filter(|r| r.still_missing)
                    .map(move |r| self.marker(at, d, r))
            })
    }

    /// Select the oldest decision strictly after this reader's saved ACK, or
    /// start at genesis with `None`. Selecting a batch never acknowledges it.
    pub fn next_batch(
        &self,
        after: Option<&CounterTimeoutCursor>,
    ) -> Result<Option<CounterTimeoutBatch<'_>>, JournalError> {
        let lower = match after {
            None => Bound::Unbounded,
            Some(cursor) => {
                let at = InputOrdinal(cursor.decision);
                if cursor.feed != self.feed || at > self.cut || !self.decisions.contains_key(&at) {
                    return Err(JournalError::Invalid(
                        "timeout cursor does not identify a decision in this feed and cut",
                    ));
                }
                Bound::Excluded(at)
            }
        };
        Ok(self
            .decisions
            .range((lower, Bound::Unbounded))
            .next()
            .map(|(&at, decision)| CounterTimeoutBatch {
                view: self,
                at,
                decision,
            }))
    }
}

/// All newly missing contributors at one decision, in full contributor-key order.
pub struct CounterTimeoutBatch<'a> {
    view: &'a CounterTimeoutView,
    at: InputOrdinal,
    decision: &'a Decision,
}

impl CounterTimeoutBatch<'_> {
    /// Immutable payload, including transitions no longer visible to a pull reader.
    #[must_use]
    pub fn markers(&self) -> impl ExactSizeIterator<Item = MissingCounter<'_>> {
        self.decision
            .rows
            .iter()
            .map(|r| self.view.marker(self.at, self.decision, r))
    }

    /// Save this position after all markers in the batch are acknowledged.
    #[must_use]
    pub fn cursor(&self) -> CounterTimeoutCursor {
        CounterTimeoutCursor {
            feed: self.view.feed.clone(),
            decision: self.at.0,
        }
    }
}
