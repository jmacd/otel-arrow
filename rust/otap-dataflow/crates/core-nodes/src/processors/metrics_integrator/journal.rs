// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroU64;
use std::ops::ControlFlow;
use std::ops::RangeInclusive;
use std::sync::Arc;

use otel_arrow_dfe_engine::state_dir::StateDirectory;
use otel_arrow_dfe_quiver::segment::{OpenSegment, SegmentSeq, SegmentWriter};
use otel_arrow_dfe_quiver::{
    BundleIndex, BundleRef, DiskBudget, DurabilityMode, QuiverConfig, QuiverEngine,
    QuiverEngineBuilder, ReplayRecovery, RetentionPolicy, SegmentProvider, SegmentStore,
};

use super::{ClockedRecord, InputOrdinal, JournalError, LocalInput, ReceiptClock};

const OWNER: &str = "metrics_integrator";
// The v1 cutoff has only the fixed-width header table; the cap includes WAL framing.
const CUTOFF_FRAME_BYTES: NonZeroU64 = NonZeroU64::new(4096).expect("positive frame limit");

pub(super) enum JournalLocation<'a> {
    Standalone(QuiverConfig),
    Instance(&'a StateDirectory, &'a str),
}

pub(crate) fn check_instance(instance: &str) -> Result<(), JournalError> {
    if instance.is_empty()
        || instance.len() > 64
        || !instance
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err(JournalError::Invalid(
            "expected a 1-64 byte ASCII instance ID (letters, digits, hyphens or underscores)",
        ));
    }
    Ok(())
}

async fn storage(
    location: JournalLocation<'_>,
    raw_capacity: u64,
    incarnation: u128,
    create: bool,
) -> Result<QuiverEngineBuilder, JournalError> {
    let (config, owner, root) = match location {
        JournalLocation::Standalone(config) => (config, OWNER, None),
        JournalLocation::Instance(root, instance) => {
            check_instance(instance)?;
            (QuiverConfig::default(), instance, Some(root))
        }
    };
    if config.durability != DurabilityMode::Wal {
        return Err(JournalError::Invalid(
            "the input journal requires WAL durability",
        ));
    }
    if raw_capacity == u64::MAX {
        return Err(JournalError::Invalid(
            "the input journal requires a finite raw capacity",
        ));
    }
    let budget = DiskBudget::for_config(raw_capacity, &config, RetentionPolicy::Backpressure)?;
    // Every cutoff has the same fixed-width physical shape. Reject a target
    // too small to finalize one before creating or reopening the namespace.
    let target = config.segment.target_size_bytes.get();
    tokio::task::spawn_blocking(move || {
        let cutoff = LocalInput::Cutoff {
            boundary_unix_nano: 0,
        }
        .into_bundle(InputOrdinal::FIRST)?;
        let mut segment = OpenSegment::new();
        let _ = segment.append(&cutoff)?;
        if !SegmentWriter::certify_size(&mut segment, target)? {
            return Err(JournalError::Invalid(
                "raw segment target cannot hold a finalized cutoff",
            ));
        }
        Ok(())
    })
    .await??;
    let builder = QuiverEngine::builder(config)
        .with_budget(Arc::new(budget))
        .with_control_reserve(CUTOFF_FRAME_BYTES);
    let builder = if create {
        builder.create_replay_bookmark(owner, incarnation)
    } else {
        builder.resume_replay_bookmark(owner, incarnation)
    };
    if let Some(root) = root {
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsFd;
            return Ok(builder
                .with_owner_directory(root.as_fd(), &format!("metrics_integrator.{owner}"))?);
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = root;
            return Err(JournalError::Invalid(
                "engine-backed counter storage requires Linux",
            ));
        }
    }
    Ok(builder)
}

fn successor(accepted: Option<InputOrdinal>) -> Result<InputOrdinal, JournalError> {
    accepted
        .map_or(Some(InputOrdinal::FIRST), InputOrdinal::next)
        .ok_or(JournalError::Invalid("input ordinal space exhausted"))
}

/// The published owner checkpoint accounts for all ordinals before the
/// first bundle of `segment`. That segment may be the next one to be written.
pub(super) struct RecoveryStart {
    pub segment: SegmentSeq,
    pub before: Option<InputOrdinal>,
    pub first_index: u32,
    pub clock: Option<ReceiptClock>,
}

impl RecoveryStart {
    pub const GENESIS: Self = Self {
        segment: SegmentSeq::new(0),
        before: None,
        first_index: 0,
        clock: None,
    };
}

/// Sole writer of a fixed local rule's raw stream. Only a verified owner
/// checkpoint can replace a released prefix.
pub struct InputJournal {
    pub(super) engine: Arc<QuiverEngine>,
    pub(super) incarnation: u128,
    position: Position,
}

enum Position {
    Confirmed(Frontier),
    NeedsRecovery,
}

#[derive(Clone, Copy, Default)]
struct Frontier {
    accepted: Option<InputOrdinal>,
    clock: Option<ReceiptClock>,
    // Only ordinals beyond the published cut matter to the wakeup driver.
    last_cutoff: Option<InputOrdinal>,
}

fn check_clock(
    previous: Option<ReceiptClock>,
    next: Option<ReceiptClock>,
    ordinal: InputOrdinal,
) -> Result<(), JournalError> {
    if ordinal != InputOrdinal::FIRST && previous.map(|c| c.timeout) != next.map(|c| c.timeout) {
        return Err(JournalError::Invalid(
            "inactivity policy changed within the raw journal",
        ));
    }
    if let (Some(a), Some(b)) = (previous, next)
        && b.at < a.at
    {
        return Err(JournalError::Invalid("receipt clock moved backwards"));
    }
    Ok(())
}

/// Visit a pinned segment in logical order. The cutoff record itself is
/// included when an evaluator stops the scan.
pub(super) fn visit_segment<B>(
    store: &SegmentStore,
    seq: SegmentSeq,
    first_index: u32,
    accepted: &mut Option<InputOrdinal>,
    mut visit: impl FnMut(
        BundleRef,
        InputOrdinal,
        LocalInput,
        Option<ClockedRecord>,
    ) -> Result<ControlFlow<B>, JournalError>,
) -> Result<ControlFlow<B>, JournalError> {
    for index in first_index..store.bundle_count(seq)? {
        let ordinal = successor(*accepted)?;
        let location = BundleRef::new(seq, BundleIndex::new(index));
        let (input, stamp) =
            LocalInput::from_tables(store.read_bundle(location)?.into_payloads(), ordinal)?;
        *accepted = Some(ordinal);
        if let stop @ ControlFlow::Break(_) = visit(location, ordinal, input, stamp)? {
            return Ok(stop);
        }
    }
    Ok(ControlFlow::Continue(()))
}

impl InputJournal {
    /// Provision a fresh store. Persist the incarnation outside the journal;
    /// ordinary startup must use [`Self::resume`] with the same identity.
    pub async fn create(
        config: QuiverConfig,
        incarnation: u128,
        raw_capacity: u64,
    ) -> Result<Self, JournalError> {
        Self::create_at(
            JournalLocation::Standalone(config),
            incarnation,
            raw_capacity,
        )
        .await
    }

    pub(super) async fn create_at(
        location: JournalLocation<'_>,
        incarnation: u128,
        raw_capacity: u64,
    ) -> Result<Self, JournalError> {
        let engine = storage(location, raw_capacity, incarnation, true)
            .await?
            .build()
            .await?;
        Ok(Self {
            engine,
            incarnation,
            position: Position::Confirmed(Frontier::default()),
        })
    }

    /// Reopen an existing store and verify all accepted input, including a
    /// tail that only reached the WAL. Never infer an ordinal from the WAL
    /// length, the number of bundles or the last surviving header.
    pub async fn resume(
        config: QuiverConfig,
        incarnation: u128,
        raw_capacity: u64,
    ) -> Result<Self, JournalError> {
        Self::resume_with_checkpoint(
            JournalLocation::Standalone(config),
            incarnation,
            raw_capacity,
            |_| Ok((RecoveryStart::GENESIS, ())),
            |_, _, _, _| Ok(()),
        )
        .await
        .map(|(journal, ())| journal)
    }

    pub(super) async fn resume_with_checkpoint<T: Send + 'static>(
        location: JournalLocation<'_>,
        incarnation: u128,
        raw_capacity: u64,
        load: impl FnOnce(ReplayRecovery<'_>) -> Result<(RecoveryStart, T), JournalError>
        + Send
        + 'static,
        replay: impl Fn(
            &mut T,
            InputOrdinal,
            LocalInput,
            Option<ClockedRecord>,
        ) -> Result<(), JournalError>
        + Copy
        + Send
        + 'static,
    ) -> Result<(Self, T), JournalError> {
        let (engine, (start, mut state)) = storage(location, raw_capacity, incarnation, false)
            .await?
            .build_with_replay_owner(move |recovery| {
                let pinned = recovery.segments();
                let (start, state) = load(recovery)?;
                if pinned.start > start.segment || start.segment > pinned.end {
                    return Err(JournalError::Invalid(
                        "raw bookmark does not cover the checkpoint recovery range",
                    ));
                }
                Ok((start, state))
            })
            .await?;
        // Quiver has rebuilt the admitted WAL tail. Publish any remainder
        // so finalized records and WAL-only records use the same decoder.
        engine.flush().await?;
        let mut frontier = Frontier {
            accepted: start.before,
            last_cutoff: None,
            clock: start.clock,
        };
        // After WAL recovery the exclusive end is absolute, even when old
        // files have already been unlinked or some await reclamation.
        let end = engine.replay_finalized_end().expect("bookmarked store");
        for raw in start.segment.raw()..end.raw() {
            let store = Arc::clone(engine.segment_store());
            let first_index = if raw == start.segment.raw() {
                start.first_index
            } else {
                0
            };
            (frontier, state) = tokio::task::spawn_blocking(move || {
                if first_index != 0 && first_index >= store.bundle_count(SegmentSeq::new(raw))? {
                    return Err(JournalError::Invalid("raw replay anchor outside segment"));
                }
                let _ = visit_segment(
                    &store,
                    SegmentSeq::new(raw),
                    first_index,
                    &mut frontier.accepted,
                    |_, ordinal, input, stamp| {
                        let clock = stamp.map(|s| s.receipt);
                        check_clock(frontier.clock, clock, ordinal)?;
                        frontier.clock = clock;
                        if matches!(input, LocalInput::Cutoff { .. }) {
                            frontier.last_cutoff = Some(ordinal);
                        }
                        replay(&mut state, ordinal, input, stamp)?;
                        Ok(ControlFlow::<()>::Continue(()))
                    },
                )?;
                Ok::<_, JournalError>((frontier, state))
            })
            .await??;
        }
        Ok((
            Self {
                engine,
                incarnation,
                position: Position::Confirmed(frontier),
            },
            state,
        ))
    }

    /// Highest contiguous confirmed ordinal, or `None` for an empty journal.
    pub fn accepted_through(&self) -> Result<Option<InputOrdinal>, JournalError> {
        Ok(self.frontier()?.accepted)
    }

    pub(super) fn receipt_clock(&self) -> Result<Option<ReceiptClock>, JournalError> {
        Ok(self.frontier()?.clock)
    }

    /// Only a synced owner head can authorize releasing a raw prefix. A lagging
    /// bookmark after a crash reconciles by repeating the same advance and cleanup.
    pub(super) async fn release_prefix(
        &self,
        keep_from: u64,
        sequence: u64,
    ) -> Result<(), JournalError> {
        if keep_from == 0 {
            return Ok(());
        }
        let engine = Arc::clone(&self.engine);
        engine
            .advance_replay_bookmark(SegmentSeq::new(keep_from))
            .await
            .map_err(|source| JournalError::PublishedRetention { sequence, source })?;
        let _ = tokio::task::spawn_blocking(move || engine.cleanup_completed_segments()).await??;
        Ok(())
    }

    pub(super) fn has_cutoff_after(&self, cut: Option<InputOrdinal>) -> Result<bool, JournalError> {
        Ok(self.frontier()?.last_cutoff > cut)
    }

    fn frontier(&self) -> Result<Frontier, JournalError> {
        match self.position {
            Position::Confirmed(frontier) => Ok(frontier),
            Position::NeedsRecovery => Err(JournalError::RecoveryRequired),
        }
    }

    /// Assign consecutive ordinals in submission order and durably admit
    /// the entire group. Only the returned inclusive range may be ACKed.
    /// A confirmed rejection consumes no ordinals. If the future is dropped
    /// during submission, resume the journal before issuing another group.
    pub async fn admit(
        &mut self,
        inputs: Vec<LocalInput>,
    ) -> Result<RangeInclusive<InputOrdinal>, JournalError> {
        self.admit_group(inputs, None, &[], false).await
    }

    /// Admit a group with the integrator's sampled receipt clock, independent of measurement
    /// times and event-time cutoff boundaries. Use this profile from genesis, including for
    /// idle cutoffs. Clock samples must not decrease; the timeout is fixed for the incarnation.
    pub async fn admit_with_inactivity(
        &mut self,
        inputs: Vec<LocalInput>,
        receipt_unix_nano: u64,
        timeout_nanos: NonZeroU64,
    ) -> Result<RangeInclusive<InputOrdinal>, JournalError> {
        self.admit_service_group(inputs, receipt_unix_nano, timeout_nanos, &[], false)
            .await
    }

    pub(super) async fn admit_service_group(
        &mut self,
        inputs: Vec<LocalInput>,
        receipt_unix_nano: u64,
        timeout_nanos: NonZeroU64,
        rollovers: &[InputOrdinal],
        final_rollover: bool,
    ) -> Result<RangeInclusive<InputOrdinal>, JournalError> {
        self.admit_group(
            inputs,
            Some(ReceiptClock {
                at: receipt_unix_nano,
                timeout: timeout_nanos,
            }),
            rollovers,
            final_rollover,
        )
        .await
    }

    async fn admit_group(
        &mut self,
        inputs: Vec<LocalInput>,
        clock: Option<ReceiptClock>,
        rollovers: &[InputOrdinal],
        final_rollover: bool,
    ) -> Result<RangeInclusive<InputOrdinal>, JournalError> {
        let current = self.frontier()?;
        if inputs.is_empty() || inputs.len() > QuiverEngine::MAX_INGEST_GROUP_BUNDLES {
            return Err(JournalError::Invalid(
                "input group outside the Quiver bundle count limit",
            ));
        }
        let first = successor(current.accepted)?;
        check_clock(current.clock, clock, first)?;
        let control = matches!(inputs.as_slice(), [LocalInput::Cutoff { .. }]);
        if final_rollover && (!control || rollovers != [first]) {
            return Err(JournalError::Invalid(
                "automatic reclamation requires a single rollover cutoff",
            ));
        }
        let mut last = first;
        let mut last_cutoff = current.last_cutoff;
        let mut marks = rollovers.iter().peekable();
        let mut bundles = Vec::with_capacity(inputs.len());
        for input in inputs {
            if !bundles.is_empty() {
                last = successor(Some(last))?;
            }
            if matches!(input, LocalInput::Cutoff { .. }) {
                last_cutoff = Some(last);
            }
            let rollover = marks.next_if_eq(&&last).is_some();
            let stamp = clock.map(|receipt| ClockedRecord {
                receipt,
                rollover,
                final_rollover,
            });
            bundles.push(input.into_bundle_with_clock(last, stamp)?);
        }
        if marks.next().is_some() {
            return Err(JournalError::Invalid(
                "rollover position outside ordered admission",
            ));
        }
        let before = self.engine.replay_wal_accepted_end()?;
        // No await between fencing this writer and submitting. Dropping
        // our future cannot cancel a WAL worker that already owns the group.
        self.position = Position::NeedsRecovery;
        let result = if control {
            self.engine.ingest_control(&bundles[0]).await
        } else {
            self.engine.ingest_group(&bundles).await
        };
        match result {
            Ok(_) => {
                self.position = Position::Confirmed(Frontier {
                    accepted: Some(last),
                    last_cutoff,
                    clock,
                });
                Ok(first..=last)
            }
            Err(error) => {
                if self
                    .engine
                    .replay_wal_accepted_end()
                    .is_ok_and(|end| end == before)
                {
                    self.position = Position::Confirmed(current);
                    Err(error.into())
                } else {
                    Err(JournalError::UncertainAdmission(error))
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use otel_arrow_dfe_quiver::SegmentConfig;
    use std::time::Duration;

    const CAP: u64 = 256 << 20;
    const INCARNATION: u128 = 27;

    fn config(parent: &std::path::Path) -> QuiverConfig {
        QuiverConfig::builder()
            .data_dir(parent.join("input"))
            .segment(SegmentConfig {
                max_open_duration: Duration::MAX,
                ..Default::default()
            })
            .build()
            .expect("config")
    }

    fn cutoff(boundary_unix_nano: u64) -> LocalInput {
        LocalInput::Cutoff { boundary_unix_nano }
    }

    /// Scenario: A new raw journal has no room to serialize the fixed cutoff table and its file metadata.
    /// Guarantees: Provisioning reports the encoded cutoff limit before creating a partial store.
    #[tokio::test]
    async fn refuses_unfinalizable_cutoff_before_provisioning() {
        let parent = tempfile::tempdir().unwrap();
        let mut config = config(parent.path());
        config.segment.target_size_bytes = NonZeroU64::MIN;
        let root = config.data_dir.clone();
        assert!(matches!(
            InputJournal::create(config, INCARNATION, CAP).await,
            Err(JournalError::Invalid(
                "raw segment target cannot hold a finalized cutoff"
            ))
        ));
        assert!(!root.exists());
    }

    /// Scenario: A group is backpressured after segment publication; a later admission reaches only the WAL before restart.
    /// Guarantees: Rejection consumes no ordinals and the next writer continues after both the segment and WAL records.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn continues_after_segment_and_wal_input() {
        let parent = tempfile::tempdir().expect("parent");
        let config = config(parent.path());
        let mut writer = InputJournal::create(config.clone(), INCARNATION, CAP)
            .await
            .expect("create");
        let first = InputOrdinal::FIRST;
        let second = first.next().unwrap();
        let third = second.next().unwrap();
        assert_eq!(writer.accepted_through().unwrap(), None);
        assert_eq!(writer.admit(vec![cutoff(60)]).await.unwrap(), first..=first);
        writer.engine.flush().await.expect("finalize first segment");
        let budget = Arc::clone(writer.engine.budget());
        let other_usage = budget.soft_cap_headroom();
        budget.add(other_usage);
        assert!(
            matches!(writer.admit(vec![cutoff(120), cutoff(180)]).await, Err(JournalError::Storage(e)) if e.is_at_capacity())
        );
        assert_eq!(writer.accepted_through().unwrap(), Some(first));
        budget.remove(other_usage);
        assert_eq!(
            writer.admit(vec![cutoff(120), cutoff(180)]).await.unwrap(),
            second..=third
        );
        assert_eq!(writer.engine.segment_store().segment_count(), 1);
        drop(writer);

        let mut writer = InputJournal::resume(config, INCARNATION, CAP)
            .await
            .expect("recover full prefix");
        assert_eq!(writer.accepted_through().unwrap(), Some(third));
        let fourth = third.next().unwrap();
        assert_eq!(
            writer.admit(vec![cutoff(240)]).await.unwrap(),
            fourth..=fourth
        );
    }

    /// Scenario: A physically valid retained prefix has ordinals 1,3,3; both the bundle count and last ordinal are three.
    /// Guarantees: Resume refuses the interior gap before permitting writes, even when the last record alone looks correct.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn refuses_interior_gap() {
        let parent = tempfile::tempdir().expect("parent");
        let config = config(parent.path());
        let engine = storage(
            JournalLocation::Standalone(config.clone()),
            CAP,
            INCARNATION,
            true,
        )
        .await
        .unwrap()
        .build()
        .await
        .unwrap();
        let first = InputOrdinal::FIRST;
        let second = first.next().unwrap();
        let third = second.next().unwrap();
        let malformed =
            [first, third, third].map(|ordinal| cutoff(60).into_bundle(ordinal).unwrap());
        let _bytes = engine.ingest_group(&malformed).await.unwrap();
        drop(engine);
        assert!(
            matches!(InputJournal::resume(config, INCARNATION, CAP).await,
            Err(JournalError::Ordinal { expected, found: 3 }) if expected == second)
        );
    }

    /// Scenario: A store's first segment was released and reclaimed before the integrator had a checkpoint.
    /// Guarantees: Resume rejects the lost prefix even when the remaining inventory looks like a fresh, empty journal.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn released_prefix_is_not_an_empty_journal() {
        let parent = tempfile::tempdir().expect("parent");
        let config = config(parent.path());
        let mut writer = InputJournal::create(config.clone(), INCARNATION, CAP)
            .await
            .unwrap();
        let _first = writer.admit(vec![cutoff(60)]).await.unwrap();
        writer.engine.flush().await.unwrap();
        writer
            .engine
            .advance_replay_bookmark(SegmentSeq::new(1))
            .await
            .unwrap();
        assert_eq!(writer.engine.cleanup_completed_segments().unwrap(), 1);
        drop(writer);
        assert!(matches!(
            InputJournal::resume(config, INCARNATION, CAP).await,
            Err(JournalError::Invalid(_))
        ));
    }

    /// Scenario: WAL rotation fails after the admission record is durable, so the caller receives an error instead of its range.
    /// Guarantees: The writer reports an uncertain outcome and resume discovers the accepted ordinal rather than assigning it again.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn recovers_admission_after_rotation_error() {
        let parent = tempfile::tempdir().expect("parent");
        let mut config = config(parent.path());
        config.wal.rotation_target_bytes = NonZeroU64::MIN;
        let target = config.data_dir.join("wal").join("quiver.wal.1");
        let mut writer = InputJournal::create(config.clone(), INCARNATION, CAP)
            .await
            .unwrap();
        std::fs::create_dir(&target).expect("prevent WAL rename");
        assert!(matches!(
            writer.admit(vec![cutoff(60)]).await,
            Err(JournalError::UncertainAdmission(_))
        ));
        assert!(matches!(
            writer.accepted_through(),
            Err(JournalError::RecoveryRequired)
        ));
        drop(writer);
        std::fs::remove_dir(target).expect("remove rotation fault");
        let mut writer = InputJournal::resume(config, INCARNATION, CAP)
            .await
            .unwrap();
        let first = InputOrdinal::FIRST;
        assert_eq!(writer.accepted_through().unwrap(), Some(first));
        let second = first.next().unwrap();
        assert_eq!(
            writer.admit(vec![cutoff(120)]).await.unwrap(),
            second..=second
        );
    }

    /// Scenario: A caller drops its submission future while a group may still be owned by Quiver.
    /// Guarantees: The live writer issues no new ordinals; after quiescence, resume assigns the next ordinal after the durable group or its predecessor.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn cancelled_admission_requires_recovery() {
        use std::future::{Future, poll_fn};
        use std::task::Poll;
        let parent = tempfile::tempdir().expect("parent");
        let config = config(parent.path());
        let mut writer = InputJournal::create(config.clone(), INCARNATION, CAP)
            .await
            .unwrap();
        {
            let mut in_flight = std::pin::pin!(writer.admit(vec![cutoff(60), cutoff(120)]));
            poll_fn(|cx| {
                assert!(in_flight.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
        }
        assert!(matches!(
            writer.accepted_through(),
            Err(JournalError::RecoveryRequired)
        ));
        assert!(matches!(
            writer.admit(vec![cutoff(180)]).await,
            Err(JournalError::RecoveryRequired)
        ));
        // Join any transferred admission through Quiver's publication gate.
        writer.engine.flush().await.unwrap();
        let store = writer.engine.segment_store();
        let count = if store.segment_count() == 0 {
            0
        } else {
            store.bundle_count(SegmentSeq::new(0)).unwrap()
        };
        assert!(matches!(count, 0 | 2));
        drop(writer);
        let mut writer = InputJournal::resume(config, INCARNATION, CAP)
            .await
            .unwrap();
        let next = writer.admit(vec![cutoff(180)]).await.unwrap();
        assert_eq!(next.start().0.get(), u64::from(count) + 1);
    }
}
