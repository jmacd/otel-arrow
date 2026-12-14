// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! One atomic head indexes immutable public ranges for the last two counter commits.

use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroU64;
use std::ops::{ControlFlow, RangeInclusive};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::counter_pane::{CounterPane, CounterRule, MAX_LABEL, MAX_SERVICES, MINUTE};
use super::regional::{self, RegionalState};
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

mod cursor;
mod publication;
mod ranges;
mod reader;
mod snapshot;
use cursor::PushCursor;
pub use cursor::{PushReaderEdit, PushReaderGuard, PushReaderStatus};
use publication::Publication;
pub(super) use publication::check_spatial_id;
use ranges::{Catalog, ReadObject, ServiceRange, Store};
pub use reader::{CounterReadLease, CounterReader, CounterSourceConfig};
pub(super) use snapshot::select as select_retained;
pub use snapshot::{CounterCommit, CounterSnapshot};

#[cfg(test)]
mod tests;

pub(super) const CHECKPOINT_NAME: &str = "metrics";
const LEGACY_PROFILE: &str = "metrics_integrator.first_requests_minute.v1";
const PROFILE: &str = "metrics_integrator.requests_minute.v2";
pub(super) const MAX_HEAD_BYTES: NonZeroU64 =
    NonZeroU64::new(1 << 20).expect("positive checkpoint limit");
pub(super) const RESULT: SlotId = SlotId::new(0);
const LEDGER: SlotId = SlotId::new(1);
const REGIONAL_INDEX: &str = "metrics_integrator.regional_requests_5m.v1";
const PUSH_INDEX: &str = "metrics_integrator.requests_minute.push.v1";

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

/// Published result of one recorded window in this instance's commit sequence.
#[derive(Debug, PartialEq, Eq)]
pub struct CounterCheckpoint {
    /// One-based commit sequence, independent of the input ordinal.
    pub sequence: u64,
    /// Inclusive logical position of the recorded cutoff.
    pub processed_through: InputOrdinal,
    /// Start of the output epoch in Unix nanoseconds.
    pub epoch_start: u64,
    /// End of the sealed window in Unix nanoseconds.
    pub boundary: u64,
    /// Counts observed in this window; absence is distinct from an observed zero.
    pub by_service: BTreeMap<String, i64>,
    /// Points admitted behind the previous seal and excluded from both projections.
    pub late_points: u64,
    // Absent on retained cuts published before intermediate readers existed.
    publication: Option<Publication>,
    pub(super) regional: Option<RegionalState>,
    ranges: Arc<[ServiceRange]>,
    marker: BundleRef,
    replay_from: Option<SourceRef>,
    keep_from: u64,
}

impl CounterCheckpoint {
    /// Writer and revision carried by intermediate points at this cut, if stamped.
    #[must_use]
    pub fn intermediate_identity(&self) -> Option<(&str, i64)> {
        self.publication
            .as_ref()
            .map(|p| (p.spatial.as_str(), p.temporal))
    }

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
            CounterTemporality::Delta => {
                self.boundary
                    - if self.regional.is_some() {
                        regional::PERIOD
                    } else {
                        MINUTE
                    }
            }
            CounterTemporality::Cumulative => self.epoch_start,
        }
    }

    pub(super) fn values(&self, t: CounterTemporality) -> impl Iterator<Item = (&str, i64)> {
        self.ranges.iter().flat_map(move |r| r.values(t))
    }

    /// Ordered, immutable Arrow ranges: `service`, nullable minute `delta`,
    /// and `cumulative`. An absent delta differs from an observed zero.
    #[must_use]
    pub fn service_ranges(&self) -> impl ExactSizeIterator<Item = &RecordBatch> {
        self.ranges.iter().map(|r| &r.batch)
    }

    /// Missing expected edge minutes as (spatial writer, service, inclusive end
    /// in Unix nanoseconds). A gap does not remove previously observed counts.
    pub fn regional_gaps(&self) -> impl Iterator<Item = (&str, &str, u64)> {
        regional::gaps(
            self.start(CounterTemporality::Delta),
            self.regional.iter().flat_map(RegionalState::gap_masks),
        )
    }
}

// Workers own their immutable snapshots until publication and its directory sync finish.
type History = Vec<Arc<CounterCheckpoint>>;
pub(super) const RETAINED: usize = 2;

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    push: Option<PushCursor>,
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

pub(super) struct HeadBundle(pub(super) RecordBatch, pub(super) [u8; 32]);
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

static REGION_DESCRIPTOR: LazyLock<BundleDescriptor> = LazyLock::new(|| {
    BundleDescriptor::new(vec![
        SlotDescriptor::new(RESULT, "CounterMinute"),
        SlotDescriptor::new(LEDGER, "RegionalRevisions"),
    ])
});
static LEDGER_FINGERPRINT: LazyLock<[u8; 32]> =
    LazyLock::new(|| *blake3::hash(REGIONAL_INDEX.as_bytes()).as_bytes());
struct IndexedCut(HeadBundle, Option<RecordBatch>);
impl RecordBundle for IndexedCut {
    fn descriptor(&self) -> &BundleDescriptor {
        if self.1.is_some() {
            &REGION_DESCRIPTOR
        } else {
            self.0.descriptor()
        }
    }
    fn ingestion_time(&self) -> SystemTime {
        UNIX_EPOCH
    }
    fn payload(&self, slot: SlotId) -> Option<PayloadRef<'_>> {
        if slot == LEDGER {
            self.1.as_ref().map(|batch| PayloadRef {
                schema_fingerprint: *LEDGER_FINGERPRINT,
                batch,
            })
        } else {
            self.0.payload(slot)
        }
    }
}

fn head_bundle(
    rule: CounterRule,
    incarnation: u128,
    epoch_start: u64,
    result: Option<&CounterCheckpoint>,
    latest: bool,
    store: &mut Store,
    retained: &mut Catalog,
) -> Result<IndexedCut, JournalError> {
    let publication = result.and_then(|s| s.publication.as_ref());
    let push = store.push.as_deref().filter(|_| latest);
    let manifest = serde_json::to_string(&Manifest {
        incarnation,
        epoch_start,
        publication: publication.cloned(),
        push: push.cloned(),
        commit: result.map_or(Commit::Genesis, |s| Commit::Sealed {
            sequence: s.sequence,
            cutoff: SourceRef::new(s.processed_through, s.marker),
            replay_from: s.replay_from,
            late_points: s.late_points,
            keep_from: s.keep_from,
        }),
    })?;
    let regional = rule == CounterRule::RegionalRequestsByService;
    let index = ranges::index_bundle(
        if push.is_some() {
            PUSH_INDEX
        } else if regional {
            REGIONAL_INDEX
        } else if publication.is_some() {
            ranges::INDEX
        } else {
            ranges::UNSTAMPED_INDEX
        },
        manifest,
        result.map_or(&[], |s| s.ranges.as_ref()),
        store,
        retained,
    )?;
    let ledger = if regional {
        Some(match result {
            None => RegionalState::default().to_batch(),
            Some(s) => s
                .regional
                .as_ref()
                .ok_or(JournalError::Invalid("missing regional ledger"))?
                .to_batch(),
        })
    } else {
        None
    };
    Ok(IndexedCut(index, ledger))
}

fn boundary(rule: CounterRule, epoch: u64, sequence: u64) -> Result<u64, JournalError> {
    sequence
        .checked_mul(rule.period())
        .and_then(|n| epoch.checked_add(n))
        .filter(|&end| sequence != 0 && end <= i64::MAX as u64)
        .ok_or(JournalError::Invalid(
            "counter boundary out of timestamp range",
        ))
}

fn next_window(
    rule: CounterRule,
    epoch: u64,
    previous: Option<&CounterCheckpoint>,
) -> Result<(u64, u64), JournalError> {
    let sequence = previous
        .map_or(0, |s| s.sequence)
        .checked_add(1)
        .ok_or(JournalError::Invalid("counter commit sequence exhausted"))?;
    Ok((sequence, boundary(rule, epoch, sequence)?))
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
    rule: CounterRule,
    regional: Option<RegionalState>,
    batch: &RecordBatch,
    incarnation: u128,
    epoch: u64,
    read: &ReadObject<'_>,
    cache: &mut BTreeMap<u8, ServiceRange>,
) -> Result<(Option<CounterCheckpoint>, Option<PushCursor>), JournalError> {
    let schema = batch.schema_ref();
    let is_region = schema.metadata().contains_key(REGIONAL_INDEX);
    let push_index = schema.metadata().contains_key(PUSH_INDEX);
    if is_region != (rule == CounterRule::RegionalRequestsByService)
        || regional.is_some() != is_region
    {
        return Err(JournalError::Invalid("checkpoint counter rule mismatch"));
    }
    let legacy = schema.metadata().contains_key(LEGACY_PROFILE);
    let stamped = schema.metadata().contains_key(ranges::INDEX);
    let indexed = push_index
        || is_region
        || stamped
        || schema.metadata().contains_key(ranges::UNSTAMPED_INDEX);
    let fields = if legacy { &*LEGACY_FIELDS } else { &*FIELDS };
    if (indexed && schema.metadata().len() != 1)
        || (!indexed && schema.fields() != fields)
        || batch.num_rows() > MAX_SERVICES
    {
        return Err(JournalError::Invalid("invalid checkpoint table shape"));
    }
    let header = schema
        .metadata()
        .get(if push_index {
            PUSH_INDEX
        } else if is_region {
            REGIONAL_INDEX
        } else if stamped {
            ranges::INDEX
        } else if indexed {
            ranges::UNSTAMPED_INDEX
        } else if legacy {
            LEGACY_PROFILE
        } else {
            PROFILE
        })
        .filter(|s| {
            s.len()
                <= if push_index {
                    1024
                } else if stamped || is_region {
                    768
                } else {
                    512
                }
        })
        .ok_or(JournalError::Invalid(
            "unknown checkpoint profile or oversized manifest",
        ))?;
    let manifest: Manifest = serde_json::from_str(header)?;
    if push_index != manifest.push.is_some()
        || (stamped || ((is_region || push_index) && !matches!(manifest.commit, Commit::Genesis)))
            != manifest.publication.is_some()
    {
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
            if regional
                .as_ref()
                .is_some_and(|r| *r != RegionalState::default())
            {
                return Err(JournalError::Invalid(
                    "regional genesis has revision evidence",
                ));
            }
            if indexed {
                let _ = ranges::resolve(batch, read, cache)?;
            }
            return Ok((None, manifest.push));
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
    let end = boundary(rule, epoch, sequence)?;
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
    if let Some(state) = &regional
        && state.totals()? != by_service
    {
        return Err(JournalError::Invalid(
            "regional ledger disagrees with public counts",
        ));
    }
    let snapshot = CounterCheckpoint {
        sequence,
        processed_through: InputOrdinal(cutoff.ordinal),
        epoch_start: epoch,
        boundary: end,
        by_service,
        publication: manifest.publication,
        regional,
        ranges: ranges.into(),
        marker: cutoff.location(),
        replay_from,
        late_points,
        keep_from,
    };
    let _ = snapshot.recovery_start()?;
    Ok((Some(snapshot), manifest.push))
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
    rule: CounterRule,
    reader: SegmentReader,
    incarnation: u128,
    epoch: u64,
    read: &ReadObject<'_>,
) -> Result<(History, Catalog, Option<PushCursor>), JournalError> {
    if !(1..=RETAINED).contains(&reader.bundle_count()) {
        return Err(JournalError::Invalid("invalid retained checkpoint count"));
    }
    let mut history: History = Vec::with_capacity(reader.bundle_count());
    let mut cache = BTreeMap::new();
    let mut push = None;
    for (i, entry) in reader.manifest().iter().enumerate() {
        let record = reader.read_bundle(entry)?;
        let ledger = record
            .payload(LEDGER)
            .map(RegionalState::from_batch)
            .transpose()?;
        let batch = record
            .payload(RESULT)
            .filter(|_| record.slot_count() == if ledger.is_some() { 2 } else { 1 })
            .ok_or(JournalError::Invalid(
                "expected one result table per commit",
            ))?;
        let (snapshot, saved) = decode(rule, ledger, batch, incarnation, epoch, read, &mut cache)?;
        if let Some(cursor) = saved {
            if i + 1 != reader.bundle_count() {
                return Err(JournalError::Invalid("push cursor outside latest head"));
            }
            push = Some(cursor);
        }
        let Some(s) = snapshot else {
            if reader.bundle_count() == 1 {
                break;
            }
            return Err(JournalError::Invalid("genesis mixed with sealed commits"));
        };
        if let Some(regional) = &s.regional
            && (s.sequence == 1 || !history.is_empty())
        {
            regional.check_carry(history.last().and_then(|p| p.regional.as_ref()))?;
        }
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
    if let Some(cursor) = &push {
        cursor.validate(rule, &history)?;
    }
    Ok((history, ranges::catalog(cache)?, push))
}

fn publish(
    rule: CounterRule,
    mut store: Store,
    incarnation: u128,
    epoch: u64,
    history: History,
) -> Result<(Store, History), JournalError> {
    let mut segment = OpenSegment::new();
    let mut live = Catalog::new();
    if history.is_empty() {
        let _ = segment.append(&head_bundle(
            rule,
            incarnation,
            epoch,
            None,
            true,
            &mut store,
            &mut live,
        )?)?;
    } else {
        for (i, snapshot) in history.iter().enumerate() {
            let _ = segment.append(&head_bundle(
                rule,
                incarnation,
                epoch,
                Some(snapshot),
                i + 1 == history.len(),
                &mut store,
                &mut live,
            )?)?;
        }
    }
    let files = store.files.publish_with_objects(segment, |reader, read| {
        let (actual, slots, push) = load(rule, reader, incarnation, epoch, read)?;
        if actual != history || slots != live || push.as_ref() != store.push.as_deref() {
            return Err(JournalError::Invalid("checkpoint readback mismatch"));
        }
        Ok(())
    })?;
    Ok((
        Store {
            files,
            live,
            push: store.push,
        },
        history,
    ))
}

/// Embedded, single-writer service counter, retaining the current and preceding windows.
pub struct FirstCounter {
    rule: CounterRule,
    regional_admission: Option<Box<regional::Admission>>,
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

impl CounterRule {
    /// Provision a standalone counter with this input contract and output grid.
    pub async fn create(
        self,
        config: QuiverConfig,
        incarnation: u128,
        raw_capacity: u64,
        epoch: u64,
    ) -> Result<FirstCounter, JournalError> {
        FirstCounter::create_at(
            self,
            JournalLocation::Standalone(config),
            incarnation,
            raw_capacity,
            epoch,
        )
        .await
    }
    /// Reopen a standalone store, verifying its rule before raw retention runs.
    pub async fn resume(
        self,
        config: QuiverConfig,
        incarnation: u128,
        raw_capacity: u64,
        epoch: u64,
    ) -> Result<FirstCounter, JournalError> {
        FirstCounter::resume_at(
            self,
            JournalLocation::Standalone(config),
            incarnation,
            raw_capacity,
            epoch,
        )
        .await
    }
    /// Provision a named instance for this rule under the engine's state directory.
    pub async fn create_in(
        self,
        root: &StateDirectory,
        instance: &str,
        incarnation: u128,
        raw_capacity: u64,
        epoch: u64,
    ) -> Result<FirstCounter, JournalError> {
        FirstCounter::create_at(
            self,
            JournalLocation::Instance(root, instance),
            incarnation,
            raw_capacity,
            epoch,
        )
        .await
    }
    /// Resume the named instance for this rule; a different rule is incompatible.
    pub async fn resume_in(
        self,
        root: &StateDirectory,
        instance: &str,
        incarnation: u128,
        raw_capacity: u64,
        epoch: u64,
    ) -> Result<FirstCounter, JournalError> {
        FirstCounter::resume_at(
            self,
            JournalLocation::Instance(root, instance),
            incarnation,
            raw_capacity,
            epoch,
        )
        .await
    }
}

impl FirstCounter {
    /// Provision a fresh Quiver namespace and its checked genesis head.
    pub async fn create(
        config: QuiverConfig,
        incarnation: u128,
        raw_capacity: u64,
        epoch: u64,
    ) -> Result<Self, JournalError> {
        CounterRule::RequestsByService
            .create(config, incarnation, raw_capacity, epoch)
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
        CounterRule::RequestsByService
            .create_in(root, instance, incarnation, raw_capacity, epoch)
            .await
    }

    async fn create_at(
        rule: CounterRule,
        location: JournalLocation<'_>,
        incarnation: u128,
        raw_capacity: u64,
        epoch: u64,
    ) -> Result<Self, JournalError> {
        rule.check_epoch(epoch)?;
        let journal = InputJournal::create_at(location, incarnation, raw_capacity).await?;
        let engine = Arc::clone(&journal.engine);
        let (checkpoint_files, head) = tokio::task::spawn_blocking(move || {
            let files =
                Store::arena(engine.create_replay_checkpoint(CHECKPOINT_NAME, MAX_HEAD_BYTES)?)?;
            publish(
                rule,
                Store {
                    files,
                    live: Catalog::new(),
                    push: None,
                },
                incarnation,
                epoch,
                Vec::new(),
            )
        })
        .await??;
        Ok(Self {
            rule,
            regional_admission: (rule == CounterRule::RegionalRequestsByService)
                .then(|| Box::new(regional::Admission::from_head(epoch, None))),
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
        CounterRule::RequestsByService
            .resume(config, incarnation, raw_capacity, epoch)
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
        CounterRule::RequestsByService
            .resume_in(root, instance, incarnation, raw_capacity, epoch)
            .await
    }

    async fn resume_at(
        rule: CounterRule,
        location: JournalLocation<'_>,
        incarnation: u128,
        raw_capacity: u64,
        epoch: u64,
    ) -> Result<Self, JournalError> {
        rule.check_epoch(epoch)?;
        let (journal, (files, head, regional_admission)) = InputJournal::resume_with_checkpoint(
            location,
            incarnation,
            raw_capacity,
            move |recovery| {
                let end = recovery.segments().end;
                let files =
                    Store::arena(recovery.open_checkpoint(CHECKPOINT_NAME, MAX_HEAD_BYTES)?)?;
                let (head, live, push) = load(rule, files.read()?, incarnation, epoch, &|slot| {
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
                let admission = (rule == CounterRule::RegionalRequestsByService).then(|| {
                    Box::new(regional::Admission::from_head(
                        epoch,
                        head.last().map(AsRef::as_ref),
                    ))
                });
                let store = Store {
                    files,
                    live,
                    push: push.map(Box::new),
                };
                Ok((start, (store, head, admission)))
            },
            move |(_, head, admission), ordinal, input, _clock| {
                if let Some(admission) = admission {
                    let deferred = head.last().is_some_and(|s| ordinal <= s.processed_through);
                    if deferred
                        && head
                            .last()
                            .and_then(|s| s.replay_from)
                            .is_none_or(|from| ordinal.0 < from.ordinal)
                    {
                        return Ok(());
                    }
                    let update =
                        admission.stage(std::slice::from_ref(&input), epoch, head, deferred)?;
                    admission.confirm(update);
                }
                Ok(())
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
                push: files.push,
            };
            Ok((store.prune()?, head))
        })
        .await??;
        if let Some(s) = head.last() {
            Self::release_prefix(&journal, s).await?;
        }
        Ok(Self {
            rule,
            regional_admission,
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
        if self.push_at_limit() {
            let _ = self.journal.accepted_through()?;
            return Err(JournalError::PushReaderLag);
        }
        let update = if let Some(admission) = &self.regional_admission {
            if inputs.len() > otel_arrow_dfe_quiver::QuiverEngine::MAX_INGEST_GROUP_BUNDLES {
                return Err(JournalError::Invalid("oversized regional input group"));
            }
            // A cancelled or ambiguous WAL admission fences even a subsequent
            // malformed request: do not claim a definite rejection in that state.
            let _ = self.journal.accepted_through()?;
            Some(
                admission
                    .stage(&inputs, self.epoch, &self.head, false)
                    .map_err(|e| JournalError::RejectedRegionalInput(Box::new(e)))?,
            )
        } else {
            None
        };
        let accepted = self.journal.admit(inputs).await?;
        if let (Some(admission), Some(update)) = (&mut self.regional_admission, update) {
            admission.confirm(update);
        }
        Ok(accepted)
    }

    pub(super) fn validate_metrics(
        &self,
        metrics: &otel_arrow_dfe_pdata::otap::Metrics,
    ) -> Result<(), JournalError> {
        match self.rule {
            CounterRule::RequestsByService => {
                super::counter_pane::validate_input(metrics, self.epoch)
            }
            // Cross-bundle validation is atomic with the whole group in admit.
            CounterRule::RegionalRequestsByService => Ok(()),
        }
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
        Ok(
            snapshot::select_at(self.readable_history()?, sequence, |s| s.sequence)?
                .map(AsRef::as_ref),
        )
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
        let (_, end) = next_window(self.rule, self.epoch, previous)?;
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
        if self.push_at_limit() {
            return Err(JournalError::PushReaderLag);
        }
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
        let (rule, incarnation, epoch) = (self.rule, self.incarnation, self.epoch);
        let (files, head) =
            tokio::task::spawn_blocking(move || publish(rule, files, incarnation, epoch, history))
                .await??;
        self.head = head;
        if let Some(admission) = &mut self.regional_admission {
            admission.published(self.head.last().expect("published window").boundary);
        }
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
        let (sequence, end) = next_window(self.rule, epoch, previous)?;
        let start = end - self.rule.period();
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
        let mut region = (self.rule == CounterRule::RegionalRequestsByService)
            .then(|| RegionalState::next(previous.and_then(|s| s.regional.as_ref())));
        let mut deferred = None;
        let finalized_end = self
            .journal
            .engine
            .replay_finalized_end()
            .expect("bookmarked store");
        for seq in first.segment_seq.raw()..finalized_end.raw() {
            let store = Arc::clone(self.journal.engine.segment_store());
            let history = region
                .as_ref()
                .map(|_| self.head.clone())
                .unwrap_or_default();
            let (next, folded, regional, earliest, stop) = tokio::task::spawn_blocking(move || {
                let stop = visit_segment(
                    &store,
                    SegmentSeq::new(seq),
                    if seq == first.segment_seq.raw() {
                        first.bundle_index.raw()
                    } else {
                        0
                    },
                    &mut through,
                    |at, ordinal, input, _clock| {
                        let newly_admitted = Some(ordinal) > previous_cut;
                        match input {
                            LocalInput::Metrics(metrics) => {
                                let future = if let Some(r) = &mut region {
                                    r.observe(
                                        metrics,
                                        epoch,
                                        start,
                                        newly_admitted,
                                        &history,
                                        &mut pane.late_points,
                                    )?
                                } else {
                                    pane.observe(metrics, epoch, start, newly_admitted)?
                                };
                                if future && deferred.is_none() {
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
                                    "cutoff must advance by exactly one counter period",
                                ));
                            }
                        }
                        Ok(ControlFlow::Continue(()))
                    },
                )?;
                Ok::<_, JournalError>((through, pane, region, deferred, stop))
            })
            .await??;
            through = next;
            pane = folded;
            region = regional;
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
                if let Some(r) = &region {
                    pane.totals = r.totals()?;
                }
                return Ok(Some(CounterCheckpoint {
                    sequence,
                    regional: region,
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
                        previous.map_or(&[], |s| s.ranges.as_ref()),
                    )?
                    .into(),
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
