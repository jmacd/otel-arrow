// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use otel_arrow_dfe_pdata::otap::Metrics;

/// Local compare-and-set coordinates for one explicitly selected edge store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PushReaderGuard {
    /// Incarnation of the inspected store.
    pub incarnation: u128,
    /// Changes at each explicit edit; zero means no reader has ever registered.
    pub generation: u64,
    /// Last consumed position, including any explicitly agreed baseline.
    pub through: u64,
    /// Latest published commit, or zero at genesis.
    pub head: u64,
}

/// State visible to an operator holding the edge writer lock.
#[derive(Debug, PartialEq, Eq)]
pub struct PushReaderStatus<'a> {
    /// Supply these coordinates unchanged when editing this store.
    pub guard: PushReaderGuard,
    /// Earliest retained commit; absent at genesis.
    pub earliest: Option<NonZeroU64>,
    /// Registered or last retired output; absent before first registration.
    pub output: Option<&'a str>,
    /// Operator-selected baseline; zero for a reader starting at genesis.
    pub baseline: u64,
    /// Head at explicit retirement. `(through, retired_at]` was abandoned.
    pub retired_at: Option<u64>,
}

/// Explicit edits to the local reader contract, never remote delivery receipts.
#[derive(Clone, Copy, Debug)]
pub enum PushReaderEdit {
    /// Register a new generation after a retained commit, or from genesis.
    RegisterAfter(Option<CounterCommit>),
    /// Advance an active reader to an operator-agreed, retained destination baseline.
    ResyncThrough(CounterCommit),
    /// Relinquish a reader only if it has consumed the whole published prefix.
    Retire,
    /// Relinquish the reader and explicitly abandon the guard's `(through, head]`.
    AbandonUnread,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PushCursor {
    output: String,
    through: u64,
    #[serde(
        default = "first_generation",
        skip_serializing_if = "is_first_generation"
    )]
    generation: NonZeroU64,
    #[serde(default, skip_serializing_if = "is_zero")]
    baseline: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retired_at: Option<u64>,
}

const fn first_generation() -> NonZeroU64 {
    NonZeroU64::MIN
}
fn is_first_generation(g: &NonZeroU64) -> bool {
    *g == NonZeroU64::MIN
}

impl PushCursor {
    pub(super) fn validate(
        &self,
        rule: CounterRule,
        history: &History,
    ) -> Result<(), JournalError> {
        super::super::journal::check_instance(&self.output)?;
        let head = history.last().map_or(0, |h| h.sequence);
        if rule != CounterRule::RequestsByService
            || self.baseline > self.through
            || self.through > head
            || self
                .retired_at
                .is_some_and(|p| !(self.through..=head).contains(&p))
        {
            return Err(JournalError::Invalid("invalid edge push cursor"));
        }
        if self.retired_at.is_some() {
            return Ok(()); // A retired registration no longer pins history.
        }
        if let Some(first) = history.first()
            && self.through.saturating_add(1) < first.sequence
        {
            return Err(JournalError::HistoryExpired {
                requested: self.through + 1,
                earliest: first.sequence,
            });
        }
        if history
            .iter()
            .any(|h| h.sequence > self.through && h.publication.is_none())
        {
            return Err(JournalError::Invalid(
                "unread checkpoint predates intermediate point identities",
            ));
        }
        Ok(())
    }
}

impl FirstCounter {
    fn saved_cursor(&self) -> Result<Option<&PushCursor>, JournalError> {
        self.check_ready()?;
        let Phase::Ready(store) = &self.phase else {
            unreachable!("ready writer")
        };
        Ok(store.push.as_deref())
    }

    fn cursor(&self) -> Result<Option<&PushCursor>, JournalError> {
        Ok(self.saved_cursor()?.filter(|c| c.retired_at.is_none()))
    }

    /// Inspect local delivery state without publishing, registering or consuming a cut.
    pub fn push_reader_status(&self) -> Result<PushReaderStatus<'_>, JournalError> {
        if self.rule != CounterRule::RequestsByService {
            return Err(JournalError::Invalid(
                "push reader requires the one-minute edge rule",
            ));
        }
        let c = self.saved_cursor()?;
        Ok(PushReaderStatus {
            guard: PushReaderGuard {
                incarnation: self.incarnation,
                generation: c.map_or(0, |c| c.generation.get()),
                through: c.map_or(0, |c| c.through),
                head: self.head.last().map_or(0, |h| h.sequence),
            },
            earliest: self.head.first().and_then(|h| NonZeroU64::new(h.sequence)),
            output: c.map(|c| c.output.as_str()),
            baseline: c.map_or(0, |c| c.baseline),
            retired_at: c.and_then(|c| c.retired_at),
        })
    }

    fn retained_baseline(&self, cut: CounterCommit) -> Result<u64, JournalError> {
        let s = snapshot::select(self.readable_history()?, self.incarnation, Some(cut), |s| {
            s.sequence
        })?
        .ok_or(JournalError::Invalid(
            "push baseline has not been published",
        ))?;
        if s.publication.is_none() {
            return Err(JournalError::Invalid(
                "push baseline predates intermediate point identities",
            ));
        }
        Ok(s.sequence)
    }

    /// Edit a stopped edge's cursor under its exclusive writer lock. The
    /// guard must match a prior inspection of this store. An active reader
    /// cannot be replaced by registering another name or an older baseline.
    pub async fn edit_push_reader(
        &mut self,
        output: &str,
        expected: PushReaderGuard,
        edit: PushReaderEdit,
    ) -> Result<(), JournalError> {
        let actual = self.push_reader_status()?.guard;
        if expected != actual {
            return Err(JournalError::Invalid(
                "push reader or head changed; inspect the stopped edge again",
            ));
        }
        super::super::journal::check_instance(output)?;
        let generation = expected
            .generation
            .checked_add(1)
            .and_then(NonZeroU64::new)
            .ok_or(JournalError::Invalid("push reader generation exhausted"))?;
        let active = || {
            self.cursor()?
                .filter(|c| c.output == output)
                .cloned()
                .ok_or(JournalError::Invalid(
                    "expected the named active push reader",
                ))
        };
        let mut next = match edit {
            PushReaderEdit::RegisterAfter(cut) => {
                if self.cursor()?.is_some() {
                    return Err(JournalError::Invalid(
                        "retire the active push reader before registering another",
                    ));
                }
                let baseline = cut
                    .map(|c| self.retained_baseline(c))
                    .transpose()?
                    .unwrap_or(0);
                PushCursor {
                    output: output.to_owned(),
                    generation,
                    baseline,
                    through: baseline,
                    retired_at: None,
                }
            }
            PushReaderEdit::ResyncThrough(cut) => {
                let mut next = active()?;
                let baseline = self.retained_baseline(cut)?;
                if baseline <= next.through {
                    return Err(JournalError::Invalid(
                        "resync must advance to a retained baseline",
                    ));
                }
                next.through = baseline;
                next.baseline = baseline;
                next
            }
            PushReaderEdit::Retire | PushReaderEdit::AbandonUnread => {
                let mut next = active()?;
                if matches!(edit, PushReaderEdit::Retire) && next.through != actual.head {
                    return Err(JournalError::Invalid(
                        "push reader has unread windows; drain or explicitly abandon the inspected range",
                    ));
                }
                next.retired_at = Some(actual.head);
                next
            }
        };
        next.generation = generation;
        next.validate(self.rule, &self.head)?;
        self.persist_cursor(next).await
    }

    #[cfg(any(test, feature = "metrics-integrator"))]
    pub(in super::super) async fn configure_push(
        &mut self,
        output: Option<&str>,
    ) -> Result<(), JournalError> {
        match (self.saved_cursor()?, output) {
            (None, None) => Ok(()),
            (Some(saved), None) if saved.retired_at.is_some() => Ok(()),
            (Some(saved), Some(_)) if saved.retired_at.is_some() => Err(JournalError::Invalid(
                "push reader was retired; explicitly register at an agreed cut",
            )),
            (Some(saved), Some(name)) if saved.output == name => Ok(()),
            (Some(_), _) => Err(JournalError::Invalid(
                "configured push reader does not match the stored reader",
            )),
            (None, Some(name)) => {
                let guard = self.push_reader_status()?.guard;
                self.edit_push_reader(name, guard, PushReaderEdit::RegisterAfter(None))
                    .await
            }
        }
    }

    pub(in super::super) fn push_at_limit(&self) -> bool {
        matches!(&self.phase, Phase::Ready(s) if self.head.len()==RETAINED &&
            s.push.as_ref().is_some_and(|c| c.retired_at.is_none() && c.through < self.head[0].sequence))
    }

    pub(in super::super) fn push_next(&self) -> Result<Option<NonZeroU64>, JournalError> {
        let Some(c) = self.cursor()? else {
            return Ok(None);
        };
        Ok(self
            .head
            .last()
            .filter(|s| s.sequence > c.through)
            .and_then(|_| NonZeroU64::new(c.through + 1)))
    }

    pub(in super::super) fn push_points(
        &self,
        seq: NonZeroU64,
    ) -> Result<Option<Metrics>, JournalError> {
        let s = self
            .checkpoint_at(seq)?
            .ok_or(JournalError::Invalid("unpublished push position"))?;
        let stamp = s
            .publication
            .as_ref()
            .ok_or(JournalError::Invalid("missing push point identity"))?;
        if s.by_service.is_empty() {
            return Ok(None);
        }
        s.project_metrics(CounterTemporality::Delta, Some(stamp))
            .map(Some)
    }

    pub(in super::super) fn push_binding(
        &self,
    ) -> Result<Option<(&str, NonZeroU64)>, JournalError> {
        Ok(self.cursor()?.map(|c| (c.output.as_str(), c.generation)))
    }

    #[cfg(feature = "metrics-integrator")]
    pub(in super::super) fn push_progress(&self) -> Result<Option<u64>, JournalError> {
        Ok(self.cursor()?.map(|c| c.through))
    }

    pub(in super::super) async fn advance_push(
        &mut self,
        generation: NonZeroU64,
        seq: NonZeroU64,
    ) -> Result<(), JournalError> {
        let Some(cursor) = self.cursor()? else {
            return Err(JournalError::Invalid("no active push reader"));
        };
        if cursor.generation != generation || self.push_next()? != Some(seq) {
            return Err(JournalError::Invalid("out-of-order push completion"));
        }
        let mut next = cursor.clone();
        next.through = seq.get();
        self.persist_cursor(next).await
    }

    // Same head and writer lock as publication. An ambiguous replacement
    // fences the writer; no ACK update can race range eviction or raw GC.
    async fn persist_cursor(&mut self, cursor: PushCursor) -> Result<(), JournalError> {
        let Phase::Ready(mut store) = std::mem::replace(&mut self.phase, Phase::Publishing) else {
            unreachable!("ready writer")
        };
        let notify = reader::PendingPublication::new(self.reader_binding.as_ref());
        match store.push.as_deref_mut() {
            Some(saved) => *saved = cursor,
            None => store.push = Some(Box::new(cursor)),
        }
        let (rule, incarnation, epoch, history) =
            (self.rule, self.incarnation, self.epoch, self.head.clone());
        let (store, _) =
            tokio::task::spawn_blocking(move || publish(rule, store, incarnation, epoch, history))
                .await??;
        self.phase = Phase::Ready(store);
        notify.confirm_unchanged();
        Ok(())
    }
}
