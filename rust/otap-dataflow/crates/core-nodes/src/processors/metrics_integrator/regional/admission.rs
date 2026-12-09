// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::processors::metrics_integrator::LocalInput;
use std::collections::BTreeSet;

/// Reconstructible index through the WAL admission barrier. A staged update
/// contains only new keys/points and the replacement totals for touched services.
pub(in super::super) struct Admission {
    cutoff: u64,
    series: BTreeSet<Key>,
    totals: BTreeMap<String, i64>,
    panes: BTreeMap<u64, RegionalState>,
}

impl Admission {
    fn empty(cutoff: u64) -> Self {
        Self {
            cutoff,
            series: BTreeSet::new(),
            totals: BTreeMap::new(),
            panes: BTreeMap::new(),
        }
    }

    pub fn from_head(epoch: u64, head: Option<&CounterCheckpoint>) -> Self {
        let mut state = Self::empty(head.map_or(epoch, |h| h.boundary));
        if let Some(h) = head {
            state.series.extend(
                h.regional
                    .as_ref()
                    .expect("verified regional checkpoint")
                    .series
                    .keys()
                    .cloned(),
            );
            state.totals.extend(
                h.values(super::super::CounterTemporality::Cumulative)
                    .map(|(s, n)| (s.to_owned(), n)),
            );
        }
        state
    }

    pub fn stage(
        &self,
        inputs: &[LocalInput],
        epoch: u64,
        history: &[Arc<CounterCheckpoint>],
        deferred: bool,
    ) -> Result<Self, JournalError> {
        let published = history.last().map_or(epoch, |h| h.boundary);
        let limit = published.saturating_add(2 * PERIOD);
        let mut update = Self::empty(self.cutoff);
        for input in inputs {
            match input {
                LocalInput::Cutoff { boundary_unix_nano } if !deferred => {
                    if update.cutoff.checked_add(PERIOD) != Some(*boundary_unix_nano)
                        || *boundary_unix_nano > limit
                        || *boundary_unix_nano > i64::MAX as u64
                    {
                        return Err(JournalError::Invalid("invalid regional cutoff"));
                    }
                    update.cutoff = *boundary_unix_nano;
                }
                LocalInput::Cutoff { .. } => (),
                LocalInput::Metrics(metrics) => {
                    super::super::require_metric_table(metrics)?;
                    visit(metrics.clone(), epoch, |key, start, rev, delta| {
                        if deferred && start < published {
                            return Ok(());
                        }
                        let pane_start = start / PERIOD * PERIOD;
                        if pane_start >= limit
                            || pane_start
                                .checked_add(PERIOD)
                                .is_none_or(|end| end > i64::MAX as u64)
                        {
                            return Err(JournalError::Invalid(
                                "regional input exceeds the two-window lookahead",
                            ));
                        }
                        let slot = ((start - pane_start) / MINUTE) as u8;
                        let prior = self.panes.get(&pane_start);
                        let prior_update = update.panes.get(&pane_start);
                        let old = prior_update
                            .and_then(|r| r.lookup(&key, slot, rev))
                            .or_else(|| prior.and_then(|r| r.lookup(&key, slot, rev)))
                            .or_else(|| retained(history, &key, start, rev));
                        if let Some(old) = old {
                            return if old == delta {
                                Ok(())
                            } else {
                                Err(JournalError::Invalid("conflicting regional point revision"))
                            };
                        }
                        // A new revision behind an accepted cutoff is recorded as late.
                        if start < update.cutoff {
                            return Ok(());
                        }
                        if prior.map_or(0, |r| r.revisions)
                            + prior_update.map_or(0, |r| r.revisions)
                            >= MAX_SOURCE_CELLS
                        {
                            return Err(JournalError::Invalid(
                                "regional point revision capacity exceeded",
                            ));
                        }
                        if !self.series.contains(&key)
                            && update.series.insert(key.clone())
                            && self.series.len() + update.series.len() > MAX_SERIES
                        {
                            return Err(JournalError::Invalid(
                                "regional writer/service capacity exceeded",
                            ));
                        }
                        if let Some(n) = delta {
                            let total = update
                                .totals
                                .entry(key.1.clone())
                                .or_insert_with(|| self.totals.get(&key.1).copied().unwrap_or(0));
                            *total = total
                                .checked_add(n)
                                .ok_or(JournalError::Invalid("regional requests sum overflow"))?;
                        }
                        update
                            .panes
                            .entry(pane_start)
                            .or_default()
                            .add(key, slot, rev, delta)
                    })?;
                }
            }
        }
        Ok(update)
    }

    pub fn confirm(&mut self, update: Self) {
        self.cutoff = update.cutoff;
        self.series.extend(update.series);
        self.totals.extend(update.totals);
        for (start, delta) in update.panes {
            let pane = self.panes.entry(start).or_default();
            pane.revisions += delta.revisions;
            for (key, row) in delta.series {
                match pane.series.entry(key) {
                    std::collections::btree_map::Entry::Vacant(e) => {
                        let _ = e.insert(row);
                    }
                    std::collections::btree_map::Entry::Occupied(mut e) => {
                        let s = e.get_mut();
                        s.first = s.first.min(row.first);
                        s.changes.extend(row.changes);
                    }
                }
            }
        }
    }

    pub fn published(&mut self, end: u64) {
        self.panes.retain(|start, _| *start >= end);
    }
}
