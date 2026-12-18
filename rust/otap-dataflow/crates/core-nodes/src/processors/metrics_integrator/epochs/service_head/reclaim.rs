// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Timer rollovers close acceptance at the recorded horizon. Manually submitted
//! cutoffs still require an explicit release from the owner.

use super::*;

// Count the escaped representation without allocating a potentially oversized
// temporary. Reserve the rest of the head for both public tables and IPC framing.
struct SeedBudget(u64);

impl std::io::Write for SeedBudget {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.checked_sub(bytes.len() as u64).ok_or_else(|| {
            std::io::Error::other("service recovery seed exceeds private checkpoint budget")
        })?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Carry {
    pub(super) fn at_cut(
        sequence: NonZeroU64,
        cut: InputOrdinal,
        boundary: u64,
        times: super::super::CutTimes,
    ) -> Result<Self, JournalError> {
        let location = times
            .location
            .ok_or(JournalError::Invalid("missing service rollover location"))?;
        let stamp = times
            .stamp
            .filter(|s| s.rollover && times.closing == Some(boundary))
            .ok_or(JournalError::Invalid("expected a clocked service rollover"))?;
        Ok(Self {
            sequence,
            ordinal: cut.0,
            boundary,
            segment: location.segment_seq.raw(),
            index: location.bundle_index.raw(),
            receipt: stamp.receipt.at,
            timeout: stamp.receipt.timeout,
            writers: Vec::new(),
            automatic: stamp.final_rollover,
            deferred: Vec::new(),
        })
    }

    pub(super) fn prepare(self, profile: &Profile) -> Result<(Arc<Self>, Usage), JournalError> {
        if let Err(error) = serde_json::to_writer(SeedBudget(MAX_HEAD_BYTES.get() / 2), &self) {
            // SeedBudget has just one I/O failure mode. Propagate serialization
            // errors separately; they must not masquerade as capacity pressure.
            if error.is_io() {
                return Err(JournalError::ServiceSeedLimit);
            }
            return Err(error.into());
        }
        let mut restored = Ledger::new(&profile.name, &profile.unit)?;
        restored.seed(&self)?;
        Ok((Arc::new(self), Usage::from_ledger(restored)))
    }
}

impl ServiceCounterPublisher {
    /// Most recent confirmed release, even after its public cut has expired.
    /// Reopen after an ambiguous replacement or interrupted bookmark advance.
    pub fn reclaimed_through(&self) -> Result<Option<CounterCommit>, JournalError> {
        self.state.ready()?;
        Ok(self.state.carry.as_ref().map(|base| CounterCommit {
            incarnation: self.state.profile.incarnation,
            sequence: base.sequence,
        }))
    }

    /// Assert that correction, replay and retry obligations through `through` have
    /// finished and retire inactive inputs. The token must name the latest published
    /// rollover, with no later raw records or future measurements. This operation
    /// closes the input history through that event time: later batches containing
    /// selected measurements at or before it are rejected.
    ///
    /// Returns the number of contributor slots released. No public commit is added.
    /// Reopening reconciles a crash between checkpoint and raw bookmark publication.
    pub async fn reclaim_through(&mut self, through: CounterCommit) -> Result<usize, JournalError> {
        self.state.ready()?;
        let head = self
            .snapshot(None)?
            .filter(|s| s.commit == through && s.opens_next_epoch)
            .ok_or(JournalError::Invalid(
                "reclamation requires the current published rollover token",
            ))?;
        let cut = head.window.closing_cut;
        let boundary = head.window.end_unix_nano;
        if self.journal.accepted_through()? != Some(cut) || !self.state.pending.is_empty() {
            return Err(JournalError::Invalid(
                "later service input still depends on the rollover",
            ));
        }
        if self
            .state
            .carry
            .as_ref()
            .is_some_and(|base| base.ordinal == cut.0)
        {
            return Ok(0);
        }
        if self.state.usage.max_end > boundary {
            return Err(JournalError::Invalid(
                "future observations still depend on the service prefix",
            ));
        }
        let profile = &self.state.profile;
        let (ledger, times) = self
            .journal
            .scan_from(
                self.state.carry.clone(),
                None,
                cut,
                &profile.name,
                &profile.unit,
            )
            .await?;
        let mut base = Carry::at_cut(through.sequence, cut, boundary, times)?;
        if base.timeout != profile.timeout || base.receipt != self.state.cutoff_receipt {
            return Err(JournalError::Invalid(
                "service rollover no longer matches the published head",
            ));
        }
        // Build and size-check the private seed off the pipeline thread. A refusal
        // here has not transferred the checkpoint handle or changed any budget.
        let profile = profile.clone();
        let (base, usage) = tokio::task::spawn_blocking(move || {
            ledger.continuing(&mut base)?;
            base.prepare(&profile)
        })
        .await??;
        let released = self
            .state
            .usage
            .keys
            .len()
            .checked_sub(usage.keys.len())
            .ok_or(JournalError::Invalid(
                "service recovery seed exceeds admitted writer count",
            ))?;
        let profile = self.state.profile.clone();
        let history = self.state.history.clone();
        let files = self.state.files.take().expect("ready publisher");
        let notify = leases::Pending::new(self.reader.as_ref());
        let (files, base) = tokio::task::spawn_blocking(move || {
            let files = storage::publish(files, &profile, &history, Some(&base))?;
            Ok::<_, JournalError>((files, base))
        })
        .await??;
        // The public cuts are unchanged. Keep the writer fenced until the durable
        // bookmark catches up, even if the caller drops this future during cleanup.
        notify.confirm_unchanged();
        self.install_seed(files, base, usage).await?;
        Ok(released)
    }

    pub(super) async fn install_seed(
        &mut self,
        files: ReplayCheckpoint,
        base: Arc<Carry>,
        usage: Usage,
    ) -> Result<(), JournalError> {
        self.state.reconciling = true;
        self.journal
            .release_prefix(base.segment, base.sequence.get())
            .await?;
        self.state.last_data_receipt = base.last_data_receipt();
        self.state.closed_through = base.boundary;
        self.state.carry = Some(base);
        self.state.usage = usage;
        self.state.files = Some(files);
        self.state.reconciling = false;
        Ok(())
    }
}
