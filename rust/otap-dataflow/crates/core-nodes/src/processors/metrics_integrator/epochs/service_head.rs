// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Embedded publication of full strict service-counter evaluations. The entire
//! bounded public history and any rollover replay seed fit in the atomic head.

use super::super::{
    CounterCommit, LocalInput,
    checkpoint::{CHECKPOINT_NAME, MAX_HEAD_BYTES, RETAINED, select_retained},
    counter_pane::{CounterRule, MAX_LABEL, MAX_SERVICES, MAX_SOURCE_CELLS, MINUTE},
    journal::{JournalLocation, RecoveryStart},
    leases,
};
use super::{
    CounterContributor, InputJournal, InputOrdinal, JournalError, MAX_INPUT_RECORDS,
    ServiceCounterWindow, carry::Carry, input::Ledger,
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
mod reclaim;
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
    /// Optional maximum output epoch age, in whole UTC minutes. Omission keeps one epoch.
    #[serde(default, with = "humantime_serde")]
    pub max_output_epoch_age: Option<Duration>,
}

impl StrictServiceConfig {
    pub(in crate::processors::metrics_integrator) fn validate(
        &self,
        epoch: u64,
    ) -> Result<(NonZeroU64, Option<NonZeroU64>), JournalError> {
        CounterRule::RequestsByService.check_epoch(epoch)?;
        if self.name.is_empty() || self.name.len() > MAX_LABEL || self.unit.len() > MAX_LABEL {
            return Err(JournalError::Invalid("invalid cumulative counter selector"));
        }
        let timeout = self
            .inactivity_timeout
            .as_nanos()
            .try_into()
            .ok()
            .and_then(NonZeroU64::new)
            .ok_or(JournalError::Invalid(
                "inactivity_timeout must fit positive nanoseconds",
            ))?;
        let age = self.max_output_epoch_age.map(|d| {
            u64::try_from(d.as_nanos()).ok().and_then(NonZeroU64::new)
                .filter(|n| n.get() <= i64::MAX as u64 && n.get().is_multiple_of(MINUTE))
                .ok_or(JournalError::Invalid("max_output_epoch_age must be a positive whole number of minutes in the timestamp range"))
        }).transpose()?;
        check_age(epoch, age)?;
        Ok((timeout, age))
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
        let (timeout, age) = self.validate(epoch)?;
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
            .into_service_publisher_at(&self.name, &self.unit, age)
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
        let (timeout, age) = self.validate(epoch)?;
        ServiceCounterPublisher::resume_at(
            JournalLocation::Instance(root, instance),
            incarnation,
            capacity,
            &self.name,
            &self.unit,
            Some((epoch, timeout, age)),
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_output_epoch_age_ns: Option<NonZeroU64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Seal {
    ordinal: NonZeroU64,
    boundary: u64,
}

impl Profile {
    fn initial(&self) -> Seal {
        Seal {
            ordinal: self.opening,
            boundary: self.start,
        }
    }

    fn rolls_at(&self, opening: Seal, boundary: u64) -> bool {
        self.max_output_epoch_age_ns
            .is_some_and(|age| boundary.saturating_sub(opening.boundary) >= age.get())
    }
}

#[derive(Clone, Copy)]
struct Decision {
    seal: Seal,
    rollover: bool,
    automatic: bool,
}

fn check_age(start: u64, age: Option<NonZeroU64>) -> Result<(), JournalError> {
    if age.is_some_and(|n| {
        start
            .checked_add(n.get())
            .is_none_or(|b| b > i64::MAX as u64)
    }) {
        return Err(JournalError::Invalid(
            "first service rollover outside the timestamp range",
        ));
    }
    Ok(())
}

/// One full typed result: the commit token is distinct from either raw input cutoff.
#[derive(Debug, PartialEq)]
pub struct PublishedServiceCounters {
    /// Contiguous publication sequence in this store incarnation.
    pub commit: CounterCommit,
    /// Measured subtotals and coverage at exactly the same cut.
    pub window: ServiceCounterWindow,
    /// This closing cutoff is also the durable opening of the next output epoch.
    pub opens_next_epoch: bool,
    rows: arrow::record_batch::RecordBatch,
}

impl PublishedServiceCounters {
    fn following_opening(&self) -> Seal {
        if self.opens_next_epoch {
            Seal {
                ordinal: self.window.closing_cut.0,
                boundary: self.window.end_unix_nano,
            }
        } else {
            Seal {
                ordinal: self.window.opening_cut.0,
                boundary: self.window.start_unix_nano,
            }
        }
    }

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
    carry: Option<Arc<Carry>>,
    history: History,
    // The blocking publisher owns this lock-holding capability until directory sync.
    // Cancellation or ambiguous failure leaves the instance fenced until reopen.
    files: Option<ReplayCheckpoint>,
    reconciling: bool,
    pending: VecDeque<Decision>,
    // Admission may be several cutoffs ahead of the published head.
    admitted_opening: Seal,
    last_boundary: u64,
    // Acceptance can close even when an oversized checkpoint keeps the older raw pin.
    closed_through: u64,
    minute_grid: bool,
    last_data_receipt: Option<u64>,
    cutoff_receipt: u64,
    usage: Usage,
}

impl State {
    fn before(&self) -> u64 {
        self.carry.as_ref().map_or(0, |c| c.ordinal.get() - 1)
    }

    fn probe(&self) -> Result<Ledger, JournalError> {
        let mut ledger = Ledger::new(&self.profile.name, &self.profile.unit)?;
        ledger.after(self.closed_through);
        Ok(ledger)
    }

    fn published_opening(&self) -> Seal {
        self.history
            .last()
            .map_or_else(|| self.profile.initial(), |s| s.following_opening())
    }

    fn idle_roll_boundary(&self) -> Option<u64> {
        let previous = self.history.last()?;
        if previous.opens_next_epoch || previous.window.services.is_empty() {
            return None;
        }
        self.roll_boundary()
    }

    fn roll_boundary(&self) -> Option<u64> {
        let due = self
            .admitted_opening
            .boundary
            .checked_add(self.profile.max_output_epoch_age_ns?.get())?;
        due.div_ceil(MINUTE)
            .checked_mul(MINUTE)
            .filter(|n| *n <= i64::MAX as u64)
    }

    fn needs_tick(&self) -> bool {
        self.history.is_empty()
            || self.usage.max_end > self.last_boundary
            || self.last_data_receipt.is_some_and(|at| {
                self.cutoff_receipt.saturating_sub(at) < self.profile.timeout.get()
            })
    }

    fn ready(&self) -> Result<(), JournalError> {
        if self.reconciling {
            return Err(JournalError::Invalid(
                "resume before writing after service retention publication",
            ));
        }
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
        self,
        name: &str,
        unit: &str,
    ) -> Result<ServiceCounterPublisher, JournalError> {
        self.into_service_publisher_at(name, unit, None).await
    }

    /// Bind an immutable event-time rollover policy when provisioning a standalone
    /// publisher. The first recorded cutoff at or beyond this age closes its epoch.
    pub async fn into_rolling_service_publisher(
        self,
        name: &str,
        unit: &str,
        max_age_ns: NonZeroU64,
    ) -> Result<ServiceCounterPublisher, JournalError> {
        self.into_service_publisher_at(name, unit, Some(max_age_ns))
            .await
    }

    async fn into_service_publisher_at(
        mut self,
        name: &str,
        unit: &str,
        age: Option<NonZeroU64>,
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
        let (Some(stamp), Some(start)) = (times.stamp, times.closing) else {
            return Err(JournalError::Invalid(
                "service publication requires a clocked opening cutoff",
            ));
        };
        let clock = stamp.receipt;
        if stamp.rollover {
            return Err(JournalError::Invalid(
                "initial service cutoff already declares a rollover",
            ));
        }
        check_boundary(0, start, false)?;
        check_age(start, age)?;
        let profile = Profile {
            incarnation: self.incarnation,
            name: name.into(),
            unit: unit.into(),
            opening: opening.0,
            start,
            timeout: clock.timeout,
            max_output_epoch_age_ns: age,
        };
        let engine = Arc::clone(&self.engine);
        let state = tokio::task::spawn_blocking(move || {
            let usage = Usage::from_ledger(ledger);
            let files = engine.create_replay_checkpoint(CHECKPOINT_NAME, MAX_HEAD_BYTES)?;
            let files = storage::publish(files, &profile, &[], None)?;
            Ok::<_, JournalError>(State {
                files: Some(files),
                reconciling: false,
                carry: None,
                admitted_opening: profile.initial(),
                profile,
                history: Vec::new(),
                pending: VecDeque::new(),
                last_boundary: start,
                closed_through: 0,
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
    pub(in crate::processors::metrics_integrator) fn finalizing(&self) -> bool {
        self.state.pending.back().is_some_and(|cut| cut.automatic)
    }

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
        pipeline: Option<(u64, NonZeroU64, Option<NonZeroU64>)>,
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
                let end = recovery.segments().end;
                let files = recovery.open_checkpoint(CHECKPOINT_NAME, MAX_HEAD_BYTES)?;
                let (profile, history, carry) = storage::read(files.read()?)?;
                if profile.incarnation != incarnation
                    || profile.name != name
                    || profile.unit != unit
                {
                    return Err(JournalError::Invalid(
                        "service publication identity or selector mismatch",
                    ));
                }
                if pipeline.is_some_and(|expected| expected != (profile.start, profile.timeout, profile.max_output_epoch_age_ns)) {
                    return Err(JournalError::Invalid("configured service epoch, inactivity timeout or rollover age differs from the published profile"));
                }
                let mut start = RecoveryStart::GENESIS;
                let mut usage = Usage::default();
                let mut opening = profile.initial();
                let mut count = 0;
                let mut last_data_receipt = None;
                if let Some(seed) = &carry {
                    start = seed.start();
                    if start.segment >= end || pipeline.is_some() && !seed.boundary.is_multiple_of(MINUTE) {
                        return Err(JournalError::Invalid("missing or misaligned service replay anchor"));
                    }
                    let mut ledger = Ledger::new(&profile.name, &profile.unit)?;
                    ledger.seed(seed)?;
                    usage = Usage::from_ledger(ledger);
                    opening = Seal { ordinal: seed.ordinal, boundary: seed.boundary };
                    count = seed.sequence.get();
                    last_data_receipt = seed.last_data_receipt();
                }
                Ok((
                    start,
                    (
                        State {
                            files: Some(files),
                            reconciling: false,
                            closed_through: carry.as_ref().map_or(0, |seed| seed.boundary),
                            carry,
                            admitted_opening: opening,
                            profile,
                            history,
                            pending: VecDeque::new(),
                            last_boundary: opening.boundary,
                            minute_grid: pipeline.is_some(),
                            last_data_receipt,
                            cutoff_receipt: 0,
                            usage,
                        },
                        count,
                    ),
                ))
            },
            move |(state, count), ordinal, input, stamp| {
                let stamp = stamp.filter(|s| s.receipt.timeout == state.profile.timeout).ok_or(
                    JournalError::Invalid("service publication receipt policy mismatch"),
                )?;
                if ordinal.0.get() - state.before() > MAX_INPUT_RECORDS {
                    return Err(JournalError::Invalid(
                        "service publication replay limit exceeded",
                    ));
                }
                let clock = stamp.receipt;
                if state.pending.back().is_some_and(|cut| cut.automatic) {
                    return Err(JournalError::Invalid("input behind an unpublished final rollover"));
                }
                if let Some(seed) = &state.carry && ordinal.0 == seed.ordinal {
                    seed.check_marker(&input, Some(stamp))?;
                    state.cutoff_receipt = clock.at;
                    return Ok(());
                }
                if stamp.rollover && ordinal.0 <= state.profile.opening {
                    return Err(JournalError::Invalid("service rollover before the initial output epoch"));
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
                        let mut ledger = state.probe()?;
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
                        let opening = state.admitted_opening;
                        if stamp.rollover != state.profile.rolls_at(opening, boundary_unix_nano) {
                            return Err(JournalError::Invalid("raw rollover decision does not match the provisioned policy"));
                        }
                        let seal = Seal { ordinal: ordinal.0, boundary: boundary_unix_nano };
                        state.last_boundary = boundary_unix_nano;
                        state.cutoff_receipt = clock.at;
                        *count = count.checked_add(1).ok_or(JournalError::Invalid("service commit sequence exhausted"))?;
                        if let Some(s) = state
                            .history
                            .iter()
                            .find(|s| s.commit.sequence.get() == *count)
                            && (s.window.closing_cut != ordinal
                                || s.window.end_unix_nano != boundary_unix_nano
                                || s.window.opening_cut.0 != opening.ordinal || s.window.start_unix_nano != opening.boundary
                                || s.opens_next_epoch != stamp.rollover)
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
                            state.pending.push_back(Decision { seal, rollover: stamp.rollover, automatic: stamp.final_rollover });
                        } else if stamp.final_rollover {
                            state.closed_through = boundary_unix_nano;
                        }
                        if stamp.rollover { state.admitted_opening = seal; }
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
        if journal.accepted_through()?
            < Some(InputOrdinal(
                state
                    .carry
                    .as_ref()
                    .map_or(state.profile.opening, |b| b.ordinal),
            ))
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
        if let Some(base) = &state.carry {
            journal
                .release_prefix(base.segment, base.sequence.get())
                .await?;
        }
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
        self.admit_group(inputs, receipt_unix_nano, false).await
    }

    async fn admit_group(
        &mut self,
        inputs: Vec<LocalInput>,
        receipt_unix_nano: u64,
        timer: bool,
    ) -> Result<RangeInclusive<InputOrdinal>, JournalError> {
        self.state.ready()?;
        if self.finalizing() {
            return Err(JournalError::Invalid(
                "publish the final rollover before admitting more input",
            ));
        }
        let accepted = self
            .journal
            .accepted_through()?
            .expect("durable opening cutoff")
            .0
            .get();
        let end = (accepted - self.state.before()).saturating_add(inputs.len() as u64);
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
        let mut rollovers = Vec::new();
        let mut opening = self.state.admitted_opening;
        for (i, input) in inputs.iter().enumerate() {
            if let LocalInput::Cutoff { boundary_unix_nano } = input {
                check_boundary(last_boundary, *boundary_unix_nano, self.state.minute_grid)?;
                last_boundary = *boundary_unix_nano;
                let seal = Seal {
                    ordinal: accepted
                        .checked_add(1 + i as u64)
                        .and_then(NonZeroU64::new)
                        .ok_or(JournalError::Invalid("input ordinal space exhausted"))?,
                    boundary: last_boundary,
                };
                let rollover = self.state.profile.rolls_at(opening, last_boundary);
                if rollover {
                    rollovers.push(InputOrdinal(seal.ordinal));
                    opening = seal;
                }
                cutoffs.push(Decision {
                    seal,
                    rollover,
                    automatic: timer && rollover,
                });
            }
        }
        let (inputs, usage) = if inputs.iter().any(|i| matches!(i, LocalInput::Metrics(_))) {
            let mut probe = self.state.probe()?;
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
            .admit_service_group(
                inputs,
                receipt_unix_nano,
                self.state.profile.timeout,
                &rollovers,
                timer && !rollovers.is_empty(),
            )
            .await?;
        if usage.points != 0 {
            self.state.last_data_receipt = Some(receipt_unix_nano);
        }
        if !cutoffs.is_empty() {
            self.state.cutoff_receipt = receipt_unix_nano;
        }
        self.state.usage.include(usage);
        self.state.pending.extend(cutoffs);
        self.state.admitted_opening = opening;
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
        Ok(MAX_INPUT_RECORDS - (through.0.get() - self.state.before()))
    }

    pub(in crate::processors::metrics_integrator) fn wakeup_delay(
        &self,
        horizon: u64,
        pressured: bool,
    ) -> Result<Option<Duration>, JournalError> {
        if !self.state.pending.is_empty() {
            return Ok(Some(Duration::ZERO));
        }
        let remaining = self.remaining_records()?;
        if remaining == 0 {
            return Ok(None);
        }
        if remaining == 1
            && let Some(due) = self.state.roll_boundary()
        {
            // Spending this last control slot on an ordinary minute would leave
            // no way to journal the handoff that can reopen admission.
            return Ok(Some(Duration::from_nanos(due.saturating_sub(horizon))));
        }
        if !pressured && !self.state.needs_tick() {
            return Ok(self
                .state
                .idle_roll_boundary()
                .map(|b| Duration::from_nanos(b.saturating_sub(horizon))));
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
            let horizon = horizon.min(receipt);
            let boundary = horizon - horizon % MINUTE;
            if self.wakeup_delay(horizon, pressured)? != Some(Duration::ZERO) {
                return Ok(false);
            }
            let _ = self
                .admit_group(
                    vec![LocalInput::Cutoff {
                        boundary_unix_nano: boundary,
                    }],
                    receipt,
                    true,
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
        let opening = self.state.published_opening();
        let (ledger, times) = self
            .journal
            .scan_from(
                self.state.carry.clone(),
                Some(InputOrdinal(opening.ordinal)),
                InputOrdinal(cut.seal.ordinal),
                &profile.name,
                &profile.unit,
            )
            .await?;
        let stamp = times
            .stamp
            .ok_or(JournalError::Invalid("missing service cutoff receipt"))?;
        if times.opening != Some(opening.boundary)
            || times.closing != Some(cut.seal.boundary)
            || stamp.rollover != cut.rollover
            || stamp.final_rollover != cut.automatic
            || stamp.receipt.timeout != profile.timeout
            || profile.rolls_at(opening, cut.seal.boundary) != cut.rollover
        {
            return Err(JournalError::Invalid(
                "service evaluation disagrees with recorded epoch decision",
            ));
        }
        let sequence = self
            .state
            .history
            .last()
            .map_or(Some(NonZeroU64::MIN), |s| s.commit.sequence.checked_add(1))
            .ok_or(JournalError::Invalid("service commit sequence exhausted"))?;
        let commit = CounterCommit {
            incarnation: profile.incarnation,
            sequence,
        };
        let mut history: History = self.state.history.last().cloned().into_iter().collect();
        let profile = profile.clone();
        // Build the closing aggregate and its next-epoch predecessors from exactly
        // the same event-time partition before transferring the publishing handle.
        let (window, prepared, profile) = tokio::task::spawn_blocking(move || {
            let mut base = cut
                .automatic
                .then(|| {
                    Carry::at_cut(
                        sequence,
                        InputOrdinal(cut.seal.ordinal),
                        cut.seal.boundary,
                        times,
                    )
                })
                .transpose()?;
            let window = ledger.group_and_carry(
                InputOrdinal(opening.ordinal),
                InputOrdinal(cut.seal.ordinal),
                opening.boundary,
                cut.seal.boundary,
                base.as_mut(),
            )?;
            let prepared = match base.map(|b| b.prepare(&profile)).transpose() {
                Err(JournalError::ServiceSeedLimit) => {
                    otel_arrow_dfe_telemetry::otel_warn!(
                        "metrics_integrator.service_reclamation_deferred",
                        message = "service checkpoint budget exceeded; retaining raw history until a later rollover"
                    );
                    None
                }
                result => result?,
            };
            Ok::<_, JournalError>((window, prepared, profile))
        })
        .await??;
        let carry = prepared
            .as_ref()
            .map(|(base, _)| base.clone())
            .or_else(|| self.state.carry.clone());
        let files = self.state.files.take().expect("ready publisher");
        let notify = leases::Pending::new(self.reader.as_ref());
        let (files, history) = tokio::task::spawn_blocking(move || {
            history.push(Arc::new(storage::materialize(commit, window, cut.rollover)));
            let files = storage::publish(files, &profile, &history, carry.as_ref())?;
            Ok::<_, JournalError>((files, history))
        })
        .await??;
        self.state.history = history;
        if cut.automatic {
            self.state.closed_through = cut.seal.boundary;
        }
        notify.confirm(|_| reader::public_cuts(&self.state.history));
        let _ = self.state.pending.pop_front();
        if let Some((base, usage)) = prepared {
            self.install_seed(files, base, usage).await?;
        } else {
            self.state.files = Some(files);
        }
        self.snapshot(None)
    }

    /// Read the latest or a retained as-of token. This performs no replay or filesystem I/O.
    pub fn snapshot(
        &self,
        at: Option<CounterCommit>,
    ) -> Result<Option<&PublishedServiceCounters>, JournalError> {
        if !self.state.reconciling {
            self.state.ready()?;
        }
        Ok(select_retained(
            &self.state.history,
            self.state.profile.incarnation,
            at,
            |s| s.commit.sequence.get(),
        )?
        .map(Arc::as_ref))
    }
}
