// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use otel_arrow_dfe_pdata::otap::Metrics;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PushCursor {
    output: String,
    through: u64,
}

impl PushCursor {
    pub(super) fn validate(
        &self,
        rule: CounterRule,
        history: &History,
    ) -> Result<(), JournalError> {
        super::super::journal::check_instance(&self.output)?;
        if rule != CounterRule::RequestsByService
            || self.through > history.last().map_or(0, |h| h.sequence)
        {
            return Err(JournalError::Invalid("invalid edge push cursor"));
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
    fn cursor(&self) -> Result<Option<&PushCursor>, JournalError> {
        self.check_ready()?;
        let Phase::Ready(store) = &self.phase else {
            unreachable!("ready writer")
        };
        Ok(store.push.as_ref())
    }

    #[cfg(any(test, feature = "metrics-integrator"))]
    pub(in super::super) async fn configure_push(
        &mut self,
        output: Option<&str>,
    ) -> Result<(), JournalError> {
        match (self.cursor()?, output) {
            (None, None) => Ok(()),
            (Some(saved), Some(name)) if saved.output == name => Ok(()),
            (Some(_), _) => Err(JournalError::Invalid(
                "configured push reader does not match the stored reader",
            )),
            (None, Some(name)) => {
                let cursor = PushCursor {
                    output: name.to_owned(),
                    through: 0,
                };
                cursor.validate(self.rule, &self.head)?;
                self.persist_cursor(cursor).await
            }
        }
    }

    pub(in super::super) fn push_at_limit(&self) -> bool {
        matches!(&self.phase, Phase::Ready(s) if self.head.len()==RETAINED &&
            s.push.as_ref().is_some_and(|c| c.through < self.head[0].sequence))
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

    pub(in super::super) fn push_output(&self) -> Result<Option<&str>, JournalError> {
        Ok(self.cursor()?.map(|c| c.output.as_str()))
    }

    #[cfg(feature = "metrics-integrator")]
    pub(in super::super) fn push_progress(&self) -> Result<Option<u64>, JournalError> {
        Ok(self.cursor()?.map(|c| c.through))
    }

    pub(in super::super) async fn advance_push(
        &mut self,
        seq: NonZeroU64,
    ) -> Result<(), JournalError> {
        if self.push_next()? != Some(seq) {
            return Err(JournalError::Invalid("out-of-order push completion"));
        }
        let mut next = self.cursor()?.expect("registered push reader").clone();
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
        store.push = Some(cursor);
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
