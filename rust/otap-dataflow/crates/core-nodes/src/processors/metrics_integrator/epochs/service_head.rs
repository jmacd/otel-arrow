// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Embedded publication of full strict service-counter evaluations. The entire
//! bounded public history fits in the atomic head; the raw genesis prefix stays pinned.

use super::super::{
    CounterCommit, LocalInput,
    checkpoint::{CHECKPOINT_NAME, MAX_HEAD_BYTES, RETAINED, select_retained},
    counter_pane::{CounterRule, MAX_LABEL, MAX_SERVICES, MAX_SOURCE_CELLS, MINUTE},
    journal::{JournalLocation, RecoveryStart},
    leases,
};
use super::{
    CounterContributor, InputJournal, InputOrdinal, JournalError, MAX_INPUT_RECORDS,
    ServiceCounterWindow, input::Ledger,
};
use otel_arrow_dfe_engine::state_dir::StateDirectory;
use otel_arrow_dfe_quiver::{QuiverConfig, QuiverEngine, ReplayCheckpoint};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeSet, VecDeque},
    num::NonZeroU64,
    ops::RangeInclusive,
    sync::Arc,
    time::Duration,
};

mod reader;
mod storage;
pub use reader::{ServiceCounterReadLease, ServiceCounterReader};

/// One cumulative monotonic metric grouped by `service.name` on the strict service profile.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrictServiceConfig {
    /// Exact input metric name.
    pub name: String,
    /// Exact input metric unit (possibly empty).
    pub unit: String,
    /// Receipt-clock silence required for an inferred no-value transition.
    #[serde(with = "humantime_serde")]
    pub inactivity_timeout: Duration,
}

impl StrictServiceConfig {
    pub(in crate::processors::metrics_integrator) fn validate(
        &self,
    ) -> Result<NonZeroU64, JournalError> {
        if self.name.is_empty() || self.name.len() > MAX_LABEL || self.unit.len() > MAX_LABEL {
            return Err(JournalError::Invalid("invalid cumulative counter selector"));
        }
        self.inactivity_timeout
            .as_nanos()
            .try_into()
            .ok()
            .and_then(NonZeroU64::new)
            .ok_or(JournalError::Invalid(
                "inactivity_timeout must fit positive nanoseconds",
            ))
    }

    /// Provision a fresh named instance under the held engine root. The opening UTC
    /// boundary and the provisioner's actual receipt clock are independent coordinates.
    pub async fn provision_in(
        &self,
        root: &StateDirectory,
        instance: &str,
        incarnation: u128,
        capacity: u64,
        epoch: u64,
        receipt_unix_nano: u64,
    ) -> Result<ServiceCounterPublisher, JournalError> {
        let timeout = self.validate()?;
        CounterRule::RequestsByService.check_epoch(epoch)?;
        let mut journal = InputJournal::create_at(
            JournalLocation::Instance(root, instance),
            incarnation,
            capacity,
        )
        .await?;
        let _ = journal
            .admit_with_inactivity(
                vec![LocalInput::Cutoff {
                    boundary_unix_nano: epoch,
                }],
                receipt_unix_nano,
                timeout,
            )
            .await?;
        let mut writer = journal
            .into_service_publisher(&self.name, &self.unit)
            .await?;
        writer.state.minute_grid = true;
        Ok(writer)
    }

    /// Open an existing named writer. Refuse changes to the provisioned selector,
    /// opening epoch or timeout and require pipeline cutoffs to lie on the UTC minute grid.
    pub async fn resume_in(
        &self,
        root: &StateDirectory,
        instance: &str,
        incarnation: u128,
        capacity: u64,
        epoch: u64,
    ) -> Result<ServiceCounterPublisher, JournalError> {
        let timeout = self.validate()?;
        CounterRule::RequestsByService.check_epoch(epoch)?;
        ServiceCounterPublisher::resume_at(
            JournalLocation::Instance(root, instance),
            incarnation,
            capacity,
            &self.name,
            &self.unit,
            Some((epoch, timeout)),
        )
        .await
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    incarnation: u128,
    name: String,
    unit: String,
    opening: NonZeroU64,
    start: u64,
    timeout: NonZeroU64,
}

/// One full typed result: the commit token is distinct from either raw input cutoff.
#[derive(Debug, PartialEq)]
pub struct PublishedServiceCounters {
    /// Contiguous publication sequence in this store incarnation.
    pub commit: CounterCommit,
    /// Measured subtotals and coverage at exactly the same cut.
    pub window: ServiceCounterWindow,
    rows: arrow::record_batch::RecordBatch,
}

impl PublishedServiceCounters {
    /// Borrow the public Arrow projection with its commit, selector and interval in
    /// schema metadata. A shallow batch clone owns its buffers beyond writer closure.
    #[must_use]
    pub const fn service_rows(&self) -> &arrow::record_batch::RecordBatch {
        &self.rows
    }
}

type History = Vec<Arc<PublishedServiceCounters>>;

#[derive(Default)]
struct Usage {
    points: usize,
    keys: BTreeSet<CounterContributor>,
    max_end: u64,
}

impl Usage {
    fn from_ledger(ledger: Ledger) -> Self {
        let (points, keys, max_end) = ledger.into_usage();
        Self {
            points,
            keys,
            max_end,
        }
    }

    fn check(&self, next: &Self) -> Result<(), JournalError> {
        if self.points + next.points > MAX_SOURCE_CELLS
            || self.keys.len() + next.keys.len() > MAX_SERVICES
                && self.keys.len() + next.keys.difference(&self.keys).count() > MAX_SERVICES
        {
            return Err(JournalError::Invalid(
                "service publisher's retained contributor or observation limit reached",
            ));
        }
        Ok(())
    }

    fn include(&mut self, next: Self) {
        self.points += next.points;
        self.keys.extend(next.keys);
        self.max_end = self.max_end.max(next.max_end);
    }
}

/// Sole owner of an embedded, clocked service-counter instance. The fixed edge and
/// regional recorders use the same head name with incompatible, checked profiles.
pub struct ServiceCounterPublisher {
    journal: InputJournal,
    state: State,
    reader: Option<leases::Binding<reader::ServiceCut>>,
}

struct State {
    profile: Profile,
    history: History,
    // The blocking publisher owns this lock-holding capability until directory sync.
    // Cancellation or ambiguous failure leaves the instance fenced until reopen.
    files: Option<ReplayCheckpoint>,
    pending: VecDeque<InputOrdinal>,
    last_boundary: u64,
    minute_grid: bool,
    last_data_receipt: Option<u64>,
    cutoff_receipt: u64,
    usage: Usage,
}

impl State {
    fn needs_tick(&self) -> bool {
        self.history.is_empty()
            || self.usage.max_end > self.last_boundary
            || self.last_data_receipt.is_some_and(|at| {
                self.cutoff_receipt.saturating_sub(at) < self.profile.timeout.get()
            })
    }

    fn ready(&self) -> Result<(), JournalError> {
        self.files
            .as_ref()
            .map(|_| ())
            .ok_or(JournalError::PublicationUnresolved)
    }
}

fn check_boundary(previous: u64, next: u64, minute_grid: bool) -> Result<(), JournalError> {
    if next <= previous || next > i64::MAX as u64 {
        return Err(JournalError::Invalid(
            "service publication cutoffs must advance in event time",
        ));
    }
    if minute_grid && !next.is_multiple_of(MINUTE) {
        return Err(JournalError::Invalid(
            "service pipeline cutoff is not minute-aligned",
        ));
    }
    Ok(())
}

impl InputJournal {
    /// Provision a service-publication head on this writer. Its latest accepted record
    /// must be the clocked opening cutoff. Existing heads are never replaced by genesis.
    pub async fn into_service_publisher(
        mut self,
        name: &str,
        unit: &str,
    ) -> Result<ServiceCounterPublisher, JournalError> {
        let opening = self
            .accepted_through()?
            .ok_or(JournalError::Invalid("expected an opening cutoff"))?;
        if opening.0.get() >= MAX_INPUT_RECORDS {
            return Err(JournalError::Invalid(
                "no retained-prefix room for a closing cutoff",
            ));
        }
        let (ledger, times) = self.scan_counters(None, opening, name, unit).await?;
        let (Some(clock), Some(start)) = (times.clock, times.closing) else {
            return Err(JournalError::Invalid(
                "service publication requires a clocked opening cutoff",
            ));
        };
        check_boundary(0, start, false)?;
        let profile = Profile {
            incarnation: self.incarnation,
            name: name.into(),
            unit: unit.into(),
            opening: opening.0,
            start,
            timeout: clock.timeout,
        };
        let engine = Arc::clone(&self.engine);
        let state = tokio::task::spawn_blocking(move || {
            let usage = Usage::from_ledger(ledger);
            let files = engine.create_replay_checkpoint(CHECKPOINT_NAME, MAX_HEAD_BYTES)?;
            let files = storage::publish(files, &profile, &[])?;
            Ok::<_, JournalError>(State {
                files: Some(files),
                profile,
                history: Vec::new(),
                pending: VecDeque::new(),
                last_boundary: start,
                minute_grid: false,
                last_data_receipt: (usage.points != 0).then_some(clock.at),
                cutoff_receipt: clock.at,
                usage,
            })
        })
        .await??;
        Ok(ServiceCounterPublisher {
            journal: self,
            state,
            reader: None,
        })
    }
}

impl ServiceCounterPublisher {
    /// Recover the published head and verify its raw dependencies before admitting input
    /// or cleaning staging. Durable but unpublished cutoffs remain pending in original order.
    pub async fn resume(
        config: QuiverConfig,
        incarnation: u128,
        raw_capacity: u64,
        name: &str,
        unit: &str,
    ) -> Result<Self, JournalError> {
        Self::resume_at(
            JournalLocation::Standalone(config),
            incarnation,
            raw_capacity,
            name,
            unit,
            None,
        )
        .await
    }

    async fn resume_at(
        location: JournalLocation<'_>,
        incarnation: u128,
        raw_capacity: u64,
        name: &str,
        unit: &str,
        pipeline: Option<(u64, NonZeroU64)>,
    ) -> Result<Self, JournalError> {
        if name.is_empty() || name.len() > MAX_LABEL || unit.len() > MAX_LABEL {
            return Err(JournalError::Invalid("invalid cumulative counter selector"));
        }
        let (name, unit) = (name.to_owned(), unit.to_owned());
        let (journal, (mut state, count)) = InputJournal::resume_with_checkpoint(
            location,
            incarnation,
            raw_capacity,
            move |recovery| {
                let files = recovery.open_checkpoint(CHECKPOINT_NAME, MAX_HEAD_BYTES)?;
                let (profile, history) = storage::read(files.read()?)?;
                if profile.incarnation != incarnation
                    || profile.name != name
                    || profile.unit != unit
                {
                    return Err(JournalError::Invalid(
                        "service publication identity or selector mismatch",
                    ));
                }
                if pipeline.is_some_and(|expected| expected != (profile.start, profile.timeout)) {
                    return Err(JournalError::Invalid("configured service epoch or inactivity timeout differs from the published profile"));
                }
                let start = profile.start;
                Ok((
                    RecoveryStart::GENESIS,
                    (
                        State {
                            files: Some(files),
                            profile,
                            history,
                            pending: VecDeque::new(),
                            last_boundary: start,
                            minute_grid: pipeline.is_some(),
                            last_data_receipt: None,
                            cutoff_receipt: 0,
                            usage: Usage::default(),
                        },
                        0u64,
                    ),
                ))
            },
            move |(state, count), ordinal, input, clock| {
                let clock = clock.filter(|c| c.timeout == state.profile.timeout).ok_or(
                    JournalError::Invalid("service publication receipt policy mismatch"),
                )?;
                if ordinal.0.get() > MAX_INPUT_RECORDS {
                    return Err(JournalError::Invalid(
                        "service publication replay limit exceeded",
                    ));
                }
                if ordinal.0 == state.profile.opening
                    && input
                        != (LocalInput::Cutoff {
                            boundary_unix_nano: state.profile.start,
                        })
                {
                    return Err(JournalError::Invalid(
                        "service publication opening does not match raw input",
                    ));
                }
                match input {
                    LocalInput::Metrics(metrics) => {
                        let mut ledger = Ledger::new(&state.profile.name, &state.profile.unit)?;
                        ledger.observe(metrics)?;
                        let next = Usage::from_ledger(ledger);
                        state.usage.check(&next)?;
                        if next.points != 0 {
                            state.last_data_receipt = Some(clock.at);
                        }
                        state.usage.include(next);
                    }
                    LocalInput::Cutoff { boundary_unix_nano }
                        if ordinal.0 > state.profile.opening =>
                    {
                        check_boundary(state.last_boundary, boundary_unix_nano, state.minute_grid)?;
                        state.last_boundary = boundary_unix_nano;
                        state.cutoff_receipt = clock.at;
                        *count += 1;
                        if let Some(s) = state
                            .history
                            .iter()
                            .find(|s| s.commit.sequence.get() == *count)
                            && (s.window.closing_cut != ordinal
                                || s.window.end_unix_nano != boundary_unix_nano)
                        {
                            return Err(JournalError::Invalid(
                                "service publication does not match raw cutoff",
                            ));
                        }
                        if state
                            .history
                            .last()
                            .is_none_or(|s| *count > s.commit.sequence.get())
                        {
                            state.pending.push_back(ordinal);
                        }
                    }
                    LocalInput::Cutoff { .. } if ordinal.0 == state.profile.opening => {
                        state.cutoff_receipt = clock.at;
                        state.last_data_receipt = (state.usage.points != 0).then_some(clock.at);
                    }
                    LocalInput::Cutoff { .. } => (),
                }
                Ok(())
            },
        )
        .await?;
        if journal.accepted_through()? < Some(InputOrdinal(state.profile.opening))
            || journal.receipt_clock()?.map(|c| c.timeout) != Some(state.profile.timeout)
            || state
                .history
                .last()
                .is_some_and(|s| s.commit.sequence.get() > count)
        {
            return Err(JournalError::Invalid(
                "service publication has missing raw dependencies",
            ));
        }
        let files = state.files.take().expect("loaded head");
        state.files = Some(tokio::task::spawn_blocking(move || files.finish_recovery()).await??);
        Ok(Self {
            journal,
            state,
            reader: None,
        })
    }

    /// Durably admit clocked raw records, reserving their selected identities and work
    /// before WAL submission. Acceptance is not publication of a validated window.
    pub async fn admit(
        &mut self,
        inputs: Vec<LocalInput>,
        receipt_unix_nano: u64,
    ) -> Result<RangeInclusive<InputOrdinal>, JournalError> {
        self.state.ready()?;
        let accepted = self
            .journal
            .accepted_through()?
            .expect("durable opening cutoff")
            .0
            .get();
        let end = accepted.saturating_add(inputs.len() as u64);
        if inputs.is_empty()
            || inputs.len() > QuiverEngine::MAX_INGEST_GROUP_BUNDLES
            || end > MAX_INPUT_RECORDS
            || end == MAX_INPUT_RECORDS && !matches!(inputs.last(), Some(LocalInput::Cutoff { .. }))
        {
            return Err(JournalError::Invalid(
                "service input exceeds group or retained prefix limit including closing cutoff",
            ));
        }
        let mut last_boundary = self.state.last_boundary;
        let mut cutoffs = Vec::new();
        for (i, input) in inputs.iter().enumerate() {
            if let LocalInput::Cutoff { boundary_unix_nano } = input {
                check_boundary(last_boundary, *boundary_unix_nano, self.state.minute_grid)?;
                last_boundary = *boundary_unix_nano;
                cutoffs.push(InputOrdinal(
                    NonZeroU64::new(accepted + 1 + i as u64).expect("positive ordinal"),
                ));
            }
        }
        let (inputs, usage) = if inputs.iter().any(|i| matches!(i, LocalInput::Metrics(_))) {
            let mut probe = Ledger::new(&self.state.profile.name, &self.state.profile.unit)?;
            // The WAL needs the original Arrow tables. The shallow copy is only for
            // decoding transport IDs and reserving selected keys on the blocking worker.
            tokio::task::spawn_blocking(move || {
                for input in &inputs {
                    if let LocalInput::Metrics(metrics) = input {
                        probe
                            .observe(metrics.clone())
                            .map_err(|e| JournalError::RejectedServiceInput(Box::new(e)))?;
                    }
                }
                Ok::<_, JournalError>((inputs, Usage::from_ledger(probe)))
            })
            .await??
        } else {
            (inputs, Usage::default())
        };
        self.state
            .usage
            .check(&usage)
            .map_err(|e| JournalError::RejectedServiceInput(Box::new(e)))?;
        let admitted = self
            .journal
            .admit_with_inactivity(inputs, receipt_unix_nano, self.state.profile.timeout)
            .await?;
        if usage.points != 0 {
            self.state.last_data_receipt = Some(receipt_unix_nano);
        }
        if !cutoffs.is_empty() {
            self.state.cutoff_receipt = receipt_unix_nano;
        }
        self.state.usage.include(usage);
        self.state.pending.extend(cutoffs);
        self.state.last_boundary = last_boundary;
        Ok(admitted)
    }

    pub(in crate::processors::metrics_integrator) fn remaining_records(
        &self,
    ) -> Result<u64, JournalError> {
        self.state.ready()?;
        let through = self
            .journal
            .accepted_through()?
            .expect("durable opening cutoff");
        Ok(MAX_INPUT_RECORDS - through.0.get())
    }

    pub(in crate::processors::metrics_integrator) fn wakeup_delay(
        &self,
        horizon: u64,
        pressured: bool,
    ) -> Result<Option<Duration>, JournalError> {
        if !self.state.pending.is_empty() {
            return Ok(Some(Duration::ZERO));
        }
        if self.remaining_records()? == 0 || (!pressured && !self.state.needs_tick()) {
            return Ok(None);
        }
        let last_minute = self.state.last_boundary - self.state.last_boundary % MINUTE;
        let next = last_minute
            .checked_add(MINUTE)
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or(JournalError::Invalid(
                "service cutoff timestamp space exhausted",
            ))?;
        Ok(Some(Duration::from_nanos(next.saturating_sub(horizon))))
    }

    pub(in crate::processors::metrics_integrator) async fn on_wakeup(
        &mut self,
        horizon: u64,
        receipt: u64,
        pressured: bool,
    ) -> Result<bool, JournalError> {
        if self.state.pending.is_empty() {
            let boundary = horizon - horizon % MINUTE;
            if boundary <= self.state.last_boundary
                || self.remaining_records()? == 0
                || (!pressured && !self.state.needs_tick())
            {
                return Ok(false);
            }
            let _ = self
                .admit(
                    vec![LocalInput::Cutoff {
                        boundary_unix_nano: boundary,
                    }],
                    receipt,
                )
                .await?;
        }
        self.publish_next().await.map(|s| s.is_some())
    }

    /// Materialize the next recorded cutoff. Readers see the new sequence only after
    /// its numbers and coverage have passed the same atomic head replacement.
    pub async fn publish_next(
        &mut self,
    ) -> Result<Option<&PublishedServiceCounters>, JournalError> {
        self.state.ready()?;
        let _ = self.journal.accepted_through()?;
        let Some(&cut) = self.state.pending.front() else {
            return Ok(None);
        };
        let profile = &self.state.profile;
        let window = self
            .journal
            .evaluate_service_counters(
                InputOrdinal(profile.opening),
                cut,
                &profile.name,
                &profile.unit,
            )
            .await?;
        let sequence = self
            .state
            .history
            .last()
            .map_or(1, |s| s.commit.sequence.get() + 1);
        let commit = CounterCommit {
            incarnation: profile.incarnation,
            sequence: NonZeroU64::new(sequence).expect("limited by retained prefix"),
        };
        let mut history: History = self.state.history.last().cloned().into_iter().collect();
        let profile = profile.clone();
        let files = self.state.files.take().expect("ready publisher");
        let notify = leases::Pending::new(self.reader.as_ref());
        let (files, history) = tokio::task::spawn_blocking(move || {
            history.push(Arc::new(storage::materialize(commit, window)));
            let files = storage::publish(files, &profile, &history)?;
            Ok::<_, JournalError>((files, history))
        })
        .await??;
        self.state.files = Some(files);
        self.state.history = history;
        notify.confirm(|_| reader::public_cuts(&self.state.history));
        let _ = self.state.pending.pop_front();
        self.snapshot(None)
    }

    /// Read the latest or a retained as-of token. This performs no replay or filesystem I/O.
    pub fn snapshot(
        &self,
        at: Option<CounterCommit>,
    ) -> Result<Option<&PublishedServiceCounters>, JournalError> {
        self.state.ready()?;
        Ok(select_retained(
            &self.state.history,
            self.state.profile.incarnation,
            at,
            |s| s.commit.sequence.get(),
        )?
        .map(Arc::as_ref))
    }
}
