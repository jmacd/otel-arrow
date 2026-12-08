// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! One atomic head indexes immutable public ranges for the last two counter commits.

use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroU64;
use std::ops::{ControlFlow, RangeInclusive};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::counter_pane::{CounterPane, MAX_LABEL, MAX_SERVICES, MINUTE, check_epoch};
use arrow::array::{Array, AsArray, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Fields, Int64Type, Schema};
use otel_arrow_dfe_engine::state_dir::StateDirectory;
use otel_arrow_dfe_quiver::record_bundle::{
    BundleDescriptor, PayloadRef, RecordBundle, SlotDescriptor, SlotId,
};
use otel_arrow_dfe_quiver::segment::{OpenSegment, SegmentReader, SegmentSeq};
use otel_arrow_dfe_quiver::{
    BundleIndex, BundleRef, QuiverConfig, ReplayCheckpoint, SegmentProvider,
};
use serde::{Deserialize, Serialize};

use super::journal::{JournalLocation, RecoveryStart, visit_segment};
use super::{InputJournal, InputOrdinal, JournalError, LocalInput};

mod publication;
mod ranges;
mod reader;
mod snapshot;
use publication::Publication;
pub(super) use publication::check_spatial_id;
use ranges::{Catalog, ReadObject, ServiceRange, Store};
pub use reader::{CounterReadLease, CounterReader, CounterSourceConfig};
pub use snapshot::{CounterCommit, CounterSnapshot};

#[cfg(test)]
mod tests;

const CHECKPOINT_NAME: &str = "metrics";
const LEGACY_PROFILE: &str = "metrics_integrator.first_requests_minute.v1";
const PROFILE: &str = "metrics_integrator.requests_minute.v2";
const MAX_HEAD_BYTES: NonZeroU64 = NonZeroU64::new(1 << 20).expect("positive checkpoint limit");
const RESULT: SlotId = SlotId::new(0);

/// Reader-selected temporality for a sealed service counter.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CounterTemporality {
    /// Only contributions in this sealed minute.
    Delta,
    /// All sealed contributions since the output epoch.
    Cumulative,
}

/// One observed counter value and its `(start, end]` in Unix nanoseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CounterPoint {
    /// Exclusive start.
    pub start: u64,
    /// Inclusive end.
    pub end: u64,
    /// Number of requests.
    pub value: i64,
}

/// Published result of one recorded minute in this instance's commit sequence.
#[derive(Debug, PartialEq, Eq)]
pub struct CounterCheckpoint {
    /// One-based commit sequence, independent of the input ordinal.
    pub sequence: u64,
    /// Inclusive logical position of the recorded cutoff.
    pub processed_through: InputOrdinal,
    /// Start of the output epoch in Unix nanoseconds.
    pub epoch_start: u64,
    /// End of the sealed minute in Unix nanoseconds.
    pub boundary: u64,
    /// Counts observed in this minute; absence is distinct from an observed zero.
    pub by_service: BTreeMap<String, i64>,
    /// Points admitted behind the previous seal and excluded from both projections.
    pub late_points: u64,
    // Absent on retained cuts published before intermediate readers existed.
    publication: Option<Publication>,
    ranges: Vec<ServiceRange>,
    marker: BundleRef,
    replay_from: Option<SourceRef>,
    keep_from: u64,
}

impl CounterCheckpoint {
    fn recovery_start(&self) -> Result<RecoveryStart, JournalError> {
        let segment = SegmentSeq::new(self.keep_from);
        if self.keep_from == 0 {
            return Ok(RecoveryStart::GENESIS);
        }
        // A cutoff at the end of a fully processed segment can replace the
        // entire raw prefix, even if no subsequent segment exists yet.
        if self.replay_from.is_none() && segment == self.marker.segment_seq.next() {
            return Ok(RecoveryStart {
                segment,
                before: Some(self.processed_through),
            });
        }
        let first = self
            .replay_from
            .unwrap_or_else(|| SourceRef::new(self.processed_through, self.marker));
        if first.segment != self.keep_from {
            return Err(JournalError::Invalid(
                "raw bookmark does not match the first required segment",
            ));
        }
        Ok(RecoveryStart {
            segment,
            before: first.before_segment()?,
        })
    }

    /// Read either projection at this cut, without consuming any state.
    #[must_use]
    pub fn point(&self, service: &str, temporality: CounterTemporality) -> Option<CounterPoint> {
        let i = self.ranges.partition_point(|r| r.last() < service);
        let value = self.ranges.get(i)?.point(service, temporality)?;
        Some(CounterPoint {
            start: self.start(temporality),
            end: self.boundary,
            value,
        })
    }

    fn start(&self, temporality: CounterTemporality) -> u64 {
        match temporality {
            CounterTemporality::Delta => self.boundary - MINUTE,
            CounterTemporality::Cumulative => self.epoch_start,
        }
    }

    fn values(&self, t: CounterTemporality) -> impl Iterator<Item = (&str, i64)> {
        self.ranges.iter().flat_map(move |r| r.values(t))
    }

    /// Ordered, immutable Arrow ranges: `service`, nullable minute `delta`,
    /// and `cumulative`. An absent delta differs from an observed zero.
    #[must_use]
    pub fn service_ranges(&self) -> impl ExactSizeIterator<Item = &RecordBatch> {
        self.ranges.iter().map(|r| &r.batch)
    }
}

// Workers own their immutable snapshots until publication and its directory sync finish.
type History = Vec<Arc<CounterCheckpoint>>;
const RETAINED: usize = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceRef {
    ordinal: NonZeroU64,
    segment: u64,
    bundle: u32,
}

impl SourceRef {
    fn new(ordinal: InputOrdinal, at: BundleRef) -> Self {
        Self {
            ordinal: ordinal.0,
            segment: at.segment_seq.raw(),
            bundle: at.bundle_index.raw(),
        }
    }
    fn location(self) -> BundleRef {
        BundleRef::new(SegmentSeq::new(self.segment), BundleIndex::new(self.bundle))
    }

    fn before_segment(self) -> Result<Option<InputOrdinal>, JournalError> {
        let before = self
            .ordinal
            .get()
            .checked_sub(u64::from(self.bundle) + 1)
            .filter(|&n| n >= self.segment && (self.segment != 0 || n == 0))
            .ok_or(JournalError::Invalid(
                "invalid checkpoint segment/ordinal anchor",
            ))?;
        Ok(NonZeroU64::new(before).map(InputOrdinal))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    incarnation: u128,
    epoch_start: u64,
    commit: Commit,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    publication: Option<Publication>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(
    variant_size_differences,
    reason = "This short-lived disk manifest also decodes the smaller v1 variant; boxing it would add an allocation."
)]
enum Commit {
    Genesis,
    First(SourceRef),
    Sealed {
        sequence: u64,
        cutoff: SourceRef,
        replay_from: Option<SourceRef>,
        late_points: u64,
        // Original v2 heads retained the whole input history.
        #[serde(default, skip_serializing_if = "is_zero")]
        keep_from: u64,
    },
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

static LEGACY_FIELDS: LazyLock<Fields> = LazyLock::new(|| {
    vec![
        Field::new("service", DataType::Utf8, false),
        Field::new("requests", DataType::Int64, false),
    ]
    .into()
});
static FIELDS: LazyLock<Fields> = LazyLock::new(|| {
    vec![
        Field::new("service", DataType::Utf8, false),
        Field::new("delta", DataType::Int64, true),
        Field::new("cumulative", DataType::Int64, false),
    ]
    .into()
});
static DESCRIPTOR: LazyLock<BundleDescriptor> =
    LazyLock::new(|| BundleDescriptor::new(vec![SlotDescriptor::new(RESULT, "CounterMinute")]));

struct HeadBundle(RecordBatch, [u8; 32]);
impl RecordBundle for HeadBundle {
    fn descriptor(&self) -> &BundleDescriptor {
        &DESCRIPTOR
    }
    fn ingestion_time(&self) -> SystemTime {
        UNIX_EPOCH
    }
    fn payload(&self, slot: SlotId) -> Option<PayloadRef<'_>> {
        (slot == RESULT).then_some(PayloadRef {
            schema_fingerprint: self.1,
            batch: &self.0,
        })
    }
}

fn head_bundle(
    incarnation: u128,
    epoch_start: u64,
    result: Option<&CounterCheckpoint>,
    store: &mut Store,
    retained: &mut Catalog,
) -> Result<HeadBundle, JournalError> {
    let publication = result.and_then(|s| s.publication.as_ref());
    let manifest = serde_json::to_string(&Manifest {
        incarnation,
        epoch_start,
        publication: publication.cloned(),
        commit: result.map_or(Commit::Genesis, |s| Commit::Sealed {
            sequence: s.sequence,
            cutoff: SourceRef::new(s.processed_through, s.marker),
            replay_from: s.replay_from,
            late_points: s.late_points,
            keep_from: s.keep_from,
        }),
    })?;
    ranges::index_bundle(
        if publication.is_some() {
            ranges::INDEX
        } else {
            ranges::UNSTAMPED_INDEX
        },
        manifest,
        result.map_or(&[], |s| s.ranges.as_slice()),
        store,
        retained,
    )
}

fn boundary(epoch: u64, sequence: u64) -> Result<u64, JournalError> {
    sequence
        .checked_mul(MINUTE)
        .and_then(|n| epoch.checked_add(n))
        .filter(|&end| sequence != 0 && end <= i64::MAX as u64)
        .ok_or(JournalError::Invalid(
            "counter boundary out of timestamp range",
        ))
}

fn next_minute(
    epoch: u64,
    previous: Option<&CounterCheckpoint>,
) -> Result<(u64, u64), JournalError> {
    let sequence = previous
        .map_or(0, |s| s.sequence)
        .checked_add(1)
        .ok_or(JournalError::Invalid("counter commit sequence exhausted"))?;
    Ok((sequence, boundary(epoch, sequence)?))
}

fn cumulative_counts(
    previous: Option<&CounterCheckpoint>,
    delta: &BTreeMap<String, i64>,
) -> Result<BTreeMap<String, i64>, JournalError> {
    let mut counts: BTreeMap<_, _> = previous
        .into_iter()
        .flat_map(|s| s.values(CounterTemporality::Cumulative))
        .map(|(key, n)| (key.to_owned(), n))
        .collect();
    for (service, value) in delta {
        if let Some(total) = counts.get_mut(service) {
            *total = total
                .checked_add(*value)
                .ok_or(JournalError::Invalid("cumulative requests overflow"))?;
        } else {
            if counts.len() == MAX_SERVICES {
                return Err(JournalError::Invalid(
                    "counter epoch service capacity exceeded",
                ));
            }
            let _ = counts.insert(service.clone(), *value);
        }
    }
    Ok(counts)
}

fn decode(
    batch: &RecordBatch,
    incarnation: u128,
    epoch: u64,
    read: &ReadObject<'_>,
    cache: &mut BTreeMap<u8, ServiceRange>,
) -> Result<Option<CounterCheckpoint>, JournalError> {
    let schema = batch.schema_ref();
    let legacy = schema.metadata().contains_key(LEGACY_PROFILE);
    let stamped = schema.metadata().contains_key(ranges::INDEX);
    let indexed = stamped || schema.metadata().contains_key(ranges::UNSTAMPED_INDEX);
    let fields = if legacy { &*LEGACY_FIELDS } else { &*FIELDS };
    if (indexed && schema.metadata().len() != 1)
        || (!indexed && schema.fields() != fields)
        || batch.num_rows() > MAX_SERVICES
    {
        return Err(JournalError::Invalid("invalid checkpoint table shape"));
    }
    let header = schema
        .metadata()
        .get(if stamped {
            ranges::INDEX
        } else if indexed {
            ranges::UNSTAMPED_INDEX
        } else if legacy {
            LEGACY_PROFILE
        } else {
            PROFILE
        })
        .filter(|s| s.len() <= if stamped { 768 } else { 512 })
        .ok_or(JournalError::Invalid(
            "unknown checkpoint profile or oversized manifest",
        ))?;
    let manifest: Manifest = serde_json::from_str(header)?;
    if stamped != manifest.publication.is_some() {
        return Err(JournalError::Invalid(
            "checkpoint publication metadata mismatch",
        ));
    }
    if let Some(p) = &manifest.publication {
        check_spatial_id(&p.spatial)?;
        if p.temporal < 0 {
            return Err(JournalError::Invalid("negative publication revision"));
        }
    }
    if manifest.incarnation != incarnation || manifest.epoch_start != epoch {
        return Err(JournalError::Invalid(
            "checkpoint incarnation or rule epoch mismatch",
        ));
    }
    let (sequence, cutoff, replay_from, late_points, keep_from) = match manifest.commit {
        Commit::Genesis if !stamped && batch.num_rows() == 0 => {
            if indexed {
                let _ = ranges::resolve(batch, read, cache)?;
            }
            return Ok(None);
        }
        Commit::First(cutoff) if legacy => {
            // A v1 head left early cells in the pinned prefix without an index.
            let replay = (cutoff.ordinal != NonZeroU64::MIN).then_some(SourceRef {
                ordinal: NonZeroU64::MIN,
                segment: 0,
                bundle: 0,
            });
            (1, cutoff, replay, 0, 0)
        }
        Commit::Sealed {
            sequence,
            cutoff,
            replay_from,
            late_points,
            keep_from,
        } if !legacy => (sequence, cutoff, replay_from, late_points, keep_from),
        _ => {
            return Err(JournalError::Invalid(
                "invalid commit for checkpoint profile",
            ));
        }
    };
    let end = boundary(epoch, sequence)?;
    let _ = cutoff.before_segment()?;
    if let Some(from) = replay_from {
        let _ = from.before_segment()?;
    }
    if cutoff.ordinal.get() < sequence
        || (sequence == 1 && late_points != 0)
        || replay_from
            .is_some_and(|r| r.ordinal >= cutoff.ordinal || r.location() >= cutoff.location())
    {
        return Err(JournalError::Invalid("invalid checkpoint input references"));
    }
    let ranges = if indexed {
        ranges::resolve(batch, read, cache)?
    } else {
        legacy_ranges(batch, legacy)?
    };
    let mut by_service = BTreeMap::new();
    for r in &ranges {
        for (key, n) in r.values(CounterTemporality::Delta) {
            let _ = by_service.insert(key.to_owned(), n);
        }
        if sequence == 1
            && !r
                .values(CounterTemporality::Cumulative)
                .eq(r.values(CounterTemporality::Delta))
        {
            return Err(JournalError::Invalid("inconsistent first minute totals"));
        }
    }
    let snapshot = CounterCheckpoint {
        sequence,
        processed_through: InputOrdinal(cutoff.ordinal),
        epoch_start: epoch,
        boundary: end,
        by_service,
        publication: manifest.publication,
        ranges,
        marker: cutoff.location(),
        replay_from,
        late_points,
        keep_from,
    };
    let _ = snapshot.recovery_start()?;
    Ok(Some(snapshot))
}

fn legacy_ranges(batch: &RecordBatch, legacy: bool) -> Result<Vec<ServiceRange>, JournalError> {
    let keys = batch.column(0).as_string::<i32>();
    let deltas = batch.column(1).as_primitive::<Int64Type>();
    let totals = if legacy {
        deltas
    } else {
        batch.column(2).as_primitive::<Int64Type>()
    };
    let mut by_service = BTreeMap::new();
    let mut cumulative = BTreeMap::new();
    for row in 0..batch.num_rows() {
        let key = keys.value(row);
        let total = totals.value(row);
        if keys.is_null(row)
            || totals.is_null(row)
            || key.is_empty()
            || key.len() > MAX_LABEL
            || total < 0
            || cumulative.insert(key.to_owned(), total).is_some()
        {
            return Err(JournalError::Invalid("invalid service count in checkpoint"));
        }
        let delta = deltas.is_valid(row).then(|| deltas.value(row));
        if delta.is_some_and(|v| v < 0 || v > total) {
            return Err(JournalError::Invalid(
                "inconsistent delta and cumulative count",
            ));
        }
        if let Some(value) = delta {
            let _ = by_service.insert(key.to_owned(), value);
        }
    }
    ranges::build(&cumulative, &by_service, &[])
}

fn load(
    reader: SegmentReader,
    incarnation: u128,
    epoch: u64,
    read: &ReadObject<'_>,
) -> Result<(History, Catalog), JournalError> {
    if !(1..=RETAINED).contains(&reader.bundle_count()) {
        return Err(JournalError::Invalid("invalid retained checkpoint count"));
    }
    let mut history: History = Vec::with_capacity(reader.bundle_count());
    let mut cache = BTreeMap::new();
    for entry in reader.manifest() {
        let record = reader.read_bundle(entry)?;
        let batch = record
            .payload(RESULT)
            .filter(|_| record.slot_count() == 1)
            .ok_or(JournalError::Invalid(
                "expected one result table per commit",
            ))?;
        let Some(s) = decode(batch, incarnation, epoch, read, &mut cache)? else {
            if reader.bundle_count() == 1 {
                return Ok((history, Catalog::new()));
            }
            return Err(JournalError::Invalid("genesis mixed with sealed commits"));
        };
        if let Some(old) = history.last().and_then(|s| s.publication.as_ref())
            && s.publication
                .as_ref()
                .is_none_or(|new| new.spatial != old.spatial || new.temporal <= old.temporal)
        {
            return Err(JournalError::Invalid(
                "discontinuous checkpoint writer or revision",
            ));
        }
        if let Some(prev) = history.last()
            && (prev.sequence.checked_add(1) != Some(s.sequence)
                || prev.marker >= s.marker
                || prev.processed_through >= s.processed_through
                || prev.keep_from > s.keep_from
                || !cumulative_counts(Some(prev), &s.by_service)?
                    .iter()
                    .map(|(k, n)| (k.as_str(), *n))
                    .eq(s.values(CounterTemporality::Cumulative)))
        {
            return Err(JournalError::Invalid("discontinuous checkpoint history"));
        }
        history.push(Arc::new(s));
    }
    if history.len() == 1 && history[0].sequence != 1 {
        return Err(JournalError::Invalid("missing checkpoint predecessor"));
    }
    Ok((history, ranges::catalog(cache)?))
}

fn publish(
    mut store: Store,
    incarnation: u128,
    epoch: u64,
    history: History,
) -> Result<(Store, History), JournalError> {
    let mut segment = OpenSegment::new();
    let mut live = Catalog::new();
    if history.is_empty() {
        let _ = segment.append(&head_bundle(
            incarnation,
            epoch,
            None,
            &mut store,
            &mut live,
        )?)?;
    } else {
        for snapshot in &history {
            let _ = segment.append(&head_bundle(
                incarnation,
                epoch,
                Some(snapshot),
                &mut store,
                &mut live,
            )?)?;
        }
    }
    let files = store.files.publish_with_objects(segment, |reader, read| {
        let (actual, slots) = load(reader, incarnation, epoch, read)?;
        if actual != history || slots != live {
            return Err(JournalError::Invalid("checkpoint readback mismatch"));
        }
        Ok(())
    })?;
    Ok((Store { files, live }, history))
}

/// Embedded, single-writer fixed counter, retaining the current and preceding minute commits.
pub struct FirstCounter {
    configured_spatial: Option<String>,
    reader_binding: Option<reader::ReaderBinding>,
    journal: InputJournal,
    incarnation: u128,
    epoch: u64,
    head: History,
    phase: Phase,
}

enum Phase {
    // The blocking publisher takes this handle, including the raw writer lock,
    // and returns it only after directory sync. Cancellation leaves no writer.
    Ready(Store),
    Publishing,
    Reconciling,
}

enum NextCutoff {
    Recorded,
    AwaitBoundary(u64),
}

impl FirstCounter {
    /// Provision a fresh Quiver namespace and its checked genesis head.
    pub async fn create(
        config: QuiverConfig,
        incarnation: u128,
        raw_capacity: u64,
        epoch: u64,
    ) -> Result<Self, JournalError> {
        Self::create_at(
            JournalLocation::Standalone(config),
            incarnation,
            raw_capacity,
            epoch,
        )
        .await
    }

    /// Provision a fresh named instance under the engine's validated Linux
    /// state root. An existing or partially provisioned namespace is never reset.
    pub async fn create_in(
        root: &StateDirectory,
        instance: &str,
        incarnation: u128,
        raw_capacity: u64,
        epoch: u64,
    ) -> Result<Self, JournalError> {
        Self::create_at(
            JournalLocation::Instance(root, instance),
            incarnation,
            raw_capacity,
            epoch,
        )
        .await
    }

    async fn create_at(
        location: JournalLocation<'_>,
        incarnation: u128,
        raw_capacity: u64,
        epoch: u64,
    ) -> Result<Self, JournalError> {
        check_epoch(epoch)?;
        let journal = InputJournal::create_at(location, incarnation, raw_capacity).await?;
        let engine = Arc::clone(&journal.engine);
        let (checkpoint_files, head) = tokio::task::spawn_blocking(move || {
            let files =
                Store::arena(engine.create_replay_checkpoint(CHECKPOINT_NAME, MAX_HEAD_BYTES)?)?;
            publish(
                Store {
                    files,
                    live: Catalog::new(),
                },
                incarnation,
                epoch,
                Vec::new(),
            )
        })
        .await??;
        Ok(Self {
            configured_spatial: None,
            reader_binding: None,
            journal,
            incarnation,
            epoch,
            head,
            phase: Phase::Ready(checkpoint_files),
        })
    }

    /// Recover the published head and verify its cutoff against the pinned journal.
    pub async fn resume(
        config: QuiverConfig,
        incarnation: u128,
        raw_capacity: u64,
        epoch: u64,
    ) -> Result<Self, JournalError> {
        Self::resume_at(
            JournalLocation::Standalone(config),
            incarnation,
            raw_capacity,
            epoch,
        )
        .await
    }

    /// Resume the original instance, incarnation and epoch beneath this state
    /// root descriptor. A missing namespace or incompatible subscriber state
    /// fails closed rather than provisioning a replacement.
    pub async fn resume_in(
        root: &StateDirectory,
        instance: &str,
        incarnation: u128,
        raw_capacity: u64,
        epoch: u64,
    ) -> Result<Self, JournalError> {
        Self::resume_at(
            JournalLocation::Instance(root, instance),
            incarnation,
            raw_capacity,
            epoch,
        )
        .await
    }

    async fn resume_at(
        location: JournalLocation<'_>,
        incarnation: u128,
        raw_capacity: u64,
        epoch: u64,
    ) -> Result<Self, JournalError> {
        check_epoch(epoch)?;
        let (journal, (files, head)) = InputJournal::resume_with_checkpoint(
            location,
            incarnation,
            raw_capacity,
            move |recovery| {
                let end = recovery.segments().end;
                let files =
                    Store::arena(recovery.open_checkpoint(CHECKPOINT_NAME, MAX_HEAD_BYTES)?)?;
                let (head, live) = load(files.read()?, incarnation, epoch, &|slot| {
                    files.read_object(slot)
                })?;
                let start = if let Some(s) = head.last() {
                    if s.marker.segment_seq >= end {
                        return Err(JournalError::Invalid(
                            "checkpoint cutoff beyond finalized input",
                        ));
                    }
                    s.recovery_start()?
                } else {
                    RecoveryStart::GENESIS
                };
                Ok((start, (Store { files, live }, head)))
            },
        )
        .await?;
        let engine = Arc::clone(&journal.engine);
        let accepted = journal.accepted_through()?;
        let (checkpoint_files, head) = tokio::task::spawn_blocking(move || {
            let pinned = engine.replay_keep_from().expect("bookmarked store");
            for s in &head {
                if Some(s.processed_through) > accepted {
                    return Err(JournalError::Invalid(
                        "checkpoint is ahead of accepted input",
                    ));
                }
                // Materialized public snapshots outlive their raw references.
                // A lagging pin still lets us verify the original evidence.
                if s.marker.segment_seq >= pinned {
                    let store = engine.segment_store();
                    let record = store.read_bundle(s.marker)?;
                    if LocalInput::replay(record, s.processed_through)?
                        != (LocalInput::Cutoff {
                            boundary_unix_nano: s.boundary,
                        })
                    {
                        return Err(JournalError::Invalid(
                            "checkpoint references the wrong cutoff",
                        ));
                    }
                    if s.keep_from > s.marker.segment_seq.raw()
                        && s.marker.bundle_index.raw().checked_add(1)
                            != Some(store.bundle_count(s.marker.segment_seq)?)
                    {
                        return Err(JournalError::Invalid(
                            "raw bookmark would release unprocessed bundles",
                        ));
                    }
                }
                if let Some(from) = s.replay_from
                    && from.location().segment_seq >= pinned
                {
                    let record = engine.segment_store().read_bundle(from.location())?;
                    if !matches!(
                        LocalInput::replay(record, InputOrdinal(from.ordinal))?,
                        LocalInput::Metrics(_)
                    ) {
                        return Err(JournalError::Invalid(
                            "deferred counter input is not a metric bundle",
                        ));
                    }
                }
            }
            // Only after validating the published head and its dependencies.
            let store = Store {
                files: files.files.finish_recovery()?,
                live: files.live,
            };
            Ok((store.prune()?, head))
        })
        .await??;
        if let Some(s) = head.last() {
            Self::release_prefix(&journal, s).await?;
        }
        Ok(Self {
            configured_spatial: None,
            reader_binding: None,
            journal,
            incarnation,
            epoch,
            head,
            phase: Phase::Ready(checkpoint_files),
        })
    }

    /// Admit raw input independently of publishing an evaluation.
    pub async fn admit(
        &mut self,
        inputs: Vec<LocalInput>,
    ) -> Result<RangeInclusive<InputOrdinal>, JournalError> {
        self.check_ready()?;
        self.journal.admit(inputs).await
    }

    pub(super) fn validate_metrics(
        &self,
        metrics: &otel_arrow_dfe_pdata::otap::Metrics,
    ) -> Result<(), JournalError> {
        super::counter_pane::validate_input(metrics, self.epoch)
    }

    fn check_ready(&self) -> Result<(), JournalError> {
        let _ = self.checkpoint()?;
        if matches!(self.phase, Phase::Reconciling) {
            return Err(JournalError::Invalid(
                "published checkpoint needs retention recovery; resume the instance",
            ));
        }
        Ok(())
    }

    /// Latest published minute, if any. Reading neither evaluates nor consumes input.
    pub fn checkpoint(&self) -> Result<Option<&CounterCheckpoint>, JournalError> {
        Ok(self.readable_history()?.last().map(AsRef::as_ref))
    }

    fn readable_history(&self) -> Result<&History, JournalError> {
        if matches!(self.phase, Phase::Publishing) {
            return Err(JournalError::PublicationUnresolved);
        }
        Ok(&self.head)
    }

    /// Read a specific sealed commit. A future commit is absent; a retired
    /// one reports the history floor instead of substituting the latest view.
    pub fn checkpoint_at(
        &self,
        sequence: NonZeroU64,
    ) -> Result<Option<&CounterCheckpoint>, JournalError> {
        Ok(snapshot::select_at(self.readable_history()?, sequence)?.map(AsRef::as_ref))
    }

    /// Publish at the first recorded cutoff, or return `None` if it has not
    /// been admitted. Repeating this call reads commit one while it is retained.
    pub async fn evaluate_first(&mut self) -> Result<Option<&CounterCheckpoint>, JournalError> {
        if self.checkpoint()?.is_none() {
            return self.evaluate_next().await;
        }
        self.checkpoint_at(NonZeroU64::MIN)
    }

    fn next_cutoff(&self) -> Result<NextCutoff, JournalError> {
        self.check_ready()?;
        let previous = self.head.last().map(AsRef::as_ref);
        if self
            .journal
            .has_cutoff_after(previous.map(|s| s.processed_through))?
        {
            return Ok(NextCutoff::Recorded);
        }
        let (_, end) = next_minute(self.epoch, previous)?;
        Ok(NextCutoff::AwaitBoundary(end))
    }

    /// Delay for the owner's local timer. Arm on create/resume, then refresh
    /// after admission or publication. The horizon is UTC now less any time
    /// the owner allows for lateness. A recorded decision is immediately ready.
    pub fn wakeup_delay(&self, cutoff_horizon_unix_nano: u64) -> Result<Duration, JournalError> {
        Ok(match self.next_cutoff()? {
            NextCutoff::Recorded => Duration::ZERO,
            NextCutoff::AwaitBoundary(end) => {
                Duration::from_nanos(end.saturating_sub(cutoff_horizon_unix_nano))
            }
        })
    }

    /// Service one timer turn using a freshly sampled cutoff horizon. Publish
    /// an already admitted decision first; otherwise journal a standalone
    /// cutoff only if due. A stale/early wakeup performs no storage I/O.
    pub async fn on_wakeup(
        &mut self,
        cutoff_horizon_unix_nano: u64,
    ) -> Result<Option<&CounterCheckpoint>, JournalError> {
        if let NextCutoff::AwaitBoundary(end) = self.next_cutoff()? {
            if cutoff_horizon_unix_nano < end {
                return Ok(None);
            }
            let _marker = self
                .admit(vec![LocalInput::Cutoff {
                    boundary_unix_nano: end,
                }])
                .await?;
        }
        self.evaluate_next().await
    }

    /// Publish at most one new minute, returning `None` when its cutoff has
    /// not been admitted. Keep both snapshots visible together after sync.
    pub async fn evaluate_next(&mut self) -> Result<Option<&CounterCheckpoint>, JournalError> {
        self.check_ready()?;
        let previous = self.head.last().map(AsRef::as_ref);
        let Some(next) = self.next_candidate(previous).await? else {
            return Ok(None);
        };
        let mut history: History = self.head.last().cloned().into_iter().collect();
        history.push(Arc::new(next));
        let Phase::Ready(files) = std::mem::replace(&mut self.phase, Phase::Publishing) else {
            unreachable!("check_ready requires the publishing handle");
        };
        let notify = reader::PendingPublication::new(self.reader_binding.as_ref());
        let (incarnation, epoch) = (self.incarnation, self.epoch);
        let (files, head) =
            tokio::task::spawn_blocking(move || publish(files, incarnation, epoch, history))
                .await??;
        self.head = head;
        notify.confirm(&self.head);
        self.phase = Phase::Reconciling;
        let sequence = self.head.last().expect("published a cutoff").sequence;
        let files = tokio::task::spawn_blocking(move || files.prune())
            .await
            .map_err(std::io::Error::other)
            .and_then(|result| result)
            .map_err(|source| JournalError::PublishedRangeRetention { sequence, source })?;
        Self::release_prefix(&self.journal, self.head.last().expect("published a cutoff")).await?;
        self.phase = Phase::Ready(files);
        self.checkpoint()
    }

    async fn release_prefix(
        journal: &InputJournal,
        head: &CounterCheckpoint,
    ) -> Result<(), JournalError> {
        if head.keep_from == 0 {
            return Ok(());
        }
        let engine = Arc::clone(&journal.engine);
        engine
            .advance_replay_bookmark(SegmentSeq::new(head.keep_from))
            .await
            .map_err(|source| JournalError::PublishedRetention {
                sequence: head.sequence,
                source,
            })?;
        // A crash after advance may leave released segments on disk. Use
        // Quiver's normal cleanup gate even when the bookmark already matches.
        let _ = tokio::task::spawn_blocking(move || engine.cleanup_completed_segments()).await??;
        Ok(())
    }

    async fn next_candidate(
        &self,
        previous: Option<&CounterCheckpoint>,
    ) -> Result<Option<CounterCheckpoint>, JournalError> {
        let previous_cut = previous.map(|s| s.processed_through);
        if !self.journal.has_cutoff_after(previous_cut)? {
            return Ok(None);
        }
        self.journal.engine.flush().await?;
        let epoch = self.epoch;
        let (sequence, end) = next_minute(epoch, previous)?;
        let start = end - MINUTE;
        // An early bundle can contain cells for several panes. Revisit it
        // until none of its cells are in the future; otherwise start after C.
        let (first, mut through) = match previous {
            Some(s) if let Some(from) = s.replay_from => (
                from.location(),
                NonZeroU64::new(from.ordinal.get() - 1).map(InputOrdinal),
            ),
            Some(s) if s.keep_from > s.marker.segment_seq.raw() => (
                BundleRef::new(SegmentSeq::new(s.keep_from), BundleIndex::new(0)),
                Some(s.processed_through),
            ),
            Some(s) => (
                BundleRef::new(s.marker.segment_seq, s.marker.bundle_index.next()),
                Some(s.processed_through),
            ),
            None => (
                BundleRef::new(SegmentSeq::new(0), BundleIndex::new(0)),
                None,
            ),
        };
        let mut pane = CounterPane::default();
        let mut deferred = None;
        let finalized_end = self
            .journal
            .engine
            .replay_finalized_end()
            .expect("bookmarked store");
        for seq in first.segment_seq.raw()..finalized_end.raw() {
            let store = Arc::clone(self.journal.engine.segment_store());
            let (next, folded, earliest, stop) = tokio::task::spawn_blocking(move || {
                let stop = visit_segment(
                    &store,
                    SegmentSeq::new(seq),
                    if seq == first.segment_seq.raw() {
                        first.bundle_index.raw()
                    } else {
                        0
                    },
                    &mut through,
                    |at, ordinal, input| {
                        let newly_admitted = Some(ordinal) > previous_cut;
                        match input {
                            LocalInput::Metrics(metrics) => {
                                if pane.observe(metrics, epoch, start, newly_admitted)?
                                    && deferred.is_none()
                                {
                                    deferred = Some(SourceRef::new(ordinal, at));
                                }
                            }
                            LocalInput::Cutoff { .. } if !newly_admitted => {}
                            LocalInput::Cutoff { boundary_unix_nano }
                                if boundary_unix_nano == end =>
                            {
                                return Ok(ControlFlow::Break((at, ordinal)));
                            }
                            LocalInput::Cutoff { .. } => {
                                return Err(JournalError::Invalid(
                                    "cutoff must advance by exactly one UTC minute",
                                ));
                            }
                        }
                        Ok(ControlFlow::Continue(()))
                    },
                )?;
                Ok::<_, JournalError>((through, pane, deferred, stop))
            })
            .await??;
            through = next;
            pane = folded;
            deferred = earliest;
            if let ControlFlow::Break((marker, ordinal)) = stop {
                let keep_from = if let Some(from) = deferred {
                    from.segment
                } else if marker.bundle_index.raw().checked_add(1)
                    == Some(
                        self.journal
                            .engine
                            .segment_store()
                            .bundle_count(marker.segment_seq)?,
                    )
                {
                    marker.segment_seq.next().raw()
                } else {
                    marker.segment_seq.raw()
                };
                return Ok(Some(CounterCheckpoint {
                    sequence,
                    publication: Some(Publication::next(
                        previous.and_then(|p| p.publication.as_ref()),
                        self.configured_spatial.as_deref(),
                        SystemTime::now(),
                    )?),
                    processed_through: ordinal,
                    epoch_start: epoch,
                    boundary: end,
                    ranges: ranges::build(
                        &cumulative_counts(previous, &pane.totals)?,
                        &pane.totals,
                        previous.map_or(&[], |s| s.ranges.as_slice()),
                    )?,
                    by_service: pane.totals,
                    late_points: pane.late_points,
                    marker,
                    replay_from: deferred,
                    keep_from,
                }));
            }
        }
        Err(JournalError::Invalid(
            "accepted cutoff missing from the evaluation scan",
        ))
    }
}
