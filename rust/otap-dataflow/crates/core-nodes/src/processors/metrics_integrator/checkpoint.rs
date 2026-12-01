// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! First local evaluation. The result is small enough that the checked
//! manifest and all its public rows fit in one atomically replaced segment.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::num::NonZeroU64;
use std::ops::{ControlFlow, RangeInclusive};
use std::path::Path;
use std::sync::{Arc, LazyLock};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::{Array, AsArray, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Fields, Int64Type, Schema};
use otel_arrow_dfe_quiver::record_bundle::{
    BundleDescriptor, PayloadRef, RecordBundle, SlotDescriptor, SlotId,
};
use otel_arrow_dfe_quiver::segment::{OpenSegment, SegmentReader, SegmentSeq, SegmentWriter};
use otel_arrow_dfe_quiver::{BundleIndex, BundleRef, QuiverConfig, QuiverEngine, SegmentProvider};
use serde::{Deserialize, Serialize};

use super::first_minute::{FirstPane, MAX_LABEL, MAX_SERVICES, MINUTE, check_epoch};
use super::journal::visit_segment;
use super::{InputJournal, InputOrdinal, JournalError, LocalInput};

#[cfg(test)]
mod tests;

const DIRECTORY: &str = "metrics_checkpoints";
const HEAD: &str = "head.qseg";
const STAGING: &str = "head.tmp";
const PROFILE: &str = "metrics_integrator.first_requests_minute.v1";
const MAX_HEAD_BYTES: u64 = 1 << 20;
const RESULT: SlotId = SlotId::new(0);

/// Published result of the first recorded minute (instance commit one).
#[derive(Debug, PartialEq, Eq)]
pub struct CounterCheckpoint {
    /// Inclusive logical position of the recorded cutoff.
    pub processed_through: InputOrdinal,
    /// Start of the output epoch and this first pane in Unix nanoseconds.
    pub epoch_start: u64,
    /// End of the sealed minute in Unix nanoseconds.
    pub boundary: u64,
    /// Both first-minute delta and cumulative counts. An absent service has no observation.
    pub by_service: BTreeMap<String, i64>,
    marker: BundleRef,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    incarnation: u128,
    epoch_start: u64,
    commit: Commit,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum Commit {
    Genesis,
    First {
        ordinal: NonZeroU64,
        segment: u64,
        bundle: u32,
    },
}

static FIELDS: LazyLock<Fields> = LazyLock::new(|| {
    vec![
        Field::new("service", DataType::Utf8, false),
        Field::new("requests", DataType::Int64, false),
    ]
    .into()
});
static DESCRIPTOR: LazyLock<BundleDescriptor> =
    LazyLock::new(|| BundleDescriptor::new(vec![SlotDescriptor::new(RESULT, "FirstMinute")]));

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

fn head_segment(
    incarnation: u128,
    epoch_start: u64,
    result: Option<&CounterCheckpoint>,
) -> Result<OpenSegment, JournalError> {
    let manifest = serde_json::to_string(&Manifest {
        incarnation,
        epoch_start,
        commit: result.map_or(Commit::Genesis, |s| Commit::First {
            ordinal: s.processed_through.0,
            segment: s.marker.segment_seq.raw(),
            bundle: s.marker.bundle_index.raw(),
        }),
    })?;
    let fingerprint = *blake3::hash(manifest.as_bytes()).as_bytes();
    let schema =
        Schema::new_with_metadata(FIELDS.clone(), HashMap::from([(PROFILE.into(), manifest)]));
    let rows = result.into_iter().flat_map(|s| &s.by_service);
    let batch = RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(StringArray::from_iter_values(
                rows.clone().map(|(key, _)| key.as_str()),
            )),
            Arc::new(Int64Array::from_iter_values(rows.map(|(_, n)| *n))),
        ],
    )
    .expect("same ordered rows supply both fixed columns");
    let mut segment = OpenSegment::new();
    let _ = segment.append(&HeadBundle(batch, fingerprint))?;
    Ok(segment)
}

fn load(
    path: &Path,
    incarnation: u128,
    epoch: u64,
) -> Result<Option<CounterCheckpoint>, JournalError> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_file() || metadata.len() > MAX_HEAD_BYTES {
        return Err(JournalError::Invalid(
            "invalid checkpoint file type or length",
        ));
    }
    let reader = SegmentReader::open(path)?;
    let [entry] = reader.manifest() else {
        return Err(JournalError::Invalid("expected one checkpoint bundle"));
    };
    let record = reader.read_bundle(entry)?;
    let batch = record
        .payload(RESULT)
        .ok_or(JournalError::Invalid("missing result table"))?;
    if record.slot_count() != 1
        || batch.schema_ref().fields() != &*FIELDS
        || batch.num_rows() > MAX_SERVICES
    {
        return Err(JournalError::Invalid("invalid checkpoint table shape"));
    }
    let header = batch
        .schema_ref()
        .metadata()
        .get(PROFILE)
        .filter(|s| s.len() <= 512)
        .ok_or(JournalError::Invalid(
            "unknown checkpoint profile or oversized manifest",
        ))?;
    let manifest: Manifest = serde_json::from_str(header)?;
    if manifest.incarnation != incarnation || manifest.epoch_start != epoch {
        return Err(JournalError::Invalid(
            "checkpoint incarnation or rule epoch mismatch",
        ));
    }
    let Commit::First {
        ordinal,
        segment,
        bundle,
    } = manifest.commit
    else {
        if batch.num_rows() != 0 {
            return Err(JournalError::Invalid("genesis contains results"));
        }
        return Ok(None);
    };
    let keys = batch.column(0).as_string::<i32>();
    let values = batch.column(1).as_primitive::<Int64Type>();
    let mut by_service = BTreeMap::new();
    for row in 0..batch.num_rows() {
        let key = keys.value(row);
        let value = values.value(row);
        if keys.is_null(row)
            || values.is_null(row)
            || key.is_empty()
            || key.len() > MAX_LABEL
            || value < 0
            || by_service.insert(key.to_owned(), value).is_some()
        {
            return Err(JournalError::Invalid("invalid service count in checkpoint"));
        }
    }
    Ok(Some(CounterCheckpoint {
        processed_through: InputOrdinal(ordinal),
        epoch_start: epoch,
        boundary: epoch + MINUTE,
        by_service,
        marker: BundleRef::new(SegmentSeq::new(segment), BundleIndex::new(bundle)),
    }))
}

async fn publish(
    engine: Arc<QuiverEngine>,
    incarnation: u128,
    epoch: u64,
    result: Option<CounterCheckpoint>,
) -> Result<Option<CounterCheckpoint>, JournalError> {
    // The owned operation retains the raw namespace lock through the last
    // directory sync, even if its caller is cancelled during staging.
    tokio::spawn(async move {
        let dir = engine.config().data_dir.join(DIRECTORY);
        let tmp = dir.join(STAGING);
        let segment = head_segment(incarnation, epoch, result.as_ref())?;
        let writer = SegmentWriter::new(SegmentSeq::new(u64::from(result.is_some())), false);
        let _bytes = writer.write_segment(&tmp, segment).await?;
        tokio::task::spawn_blocking(move || {
            if load(&tmp, incarnation, epoch)? != result {
                return Err(JournalError::Invalid("checkpoint readback mismatch"));
            }
            fs::rename(tmp, dir.join(HEAD))?;
            File::open(dir)?.sync_all()?;
            drop(engine);
            Ok(result)
        })
        .await?
    })
    .await?
}

/// Embedded, single-writer first-minute evaluator; does not register a pipeline node.
pub struct FirstCounter {
    journal: InputJournal,
    incarnation: u128,
    epoch: u64,
    head: Option<CounterCheckpoint>,
    publishing: bool,
}

impl FirstCounter {
    /// Provision a fresh Quiver namespace and its checked genesis head.
    pub async fn create(
        config: QuiverConfig,
        incarnation: u128,
        raw_capacity: u64,
        epoch: u64,
    ) -> Result<Self, JournalError> {
        check_epoch(epoch)?;
        let journal = InputJournal::create(config, incarnation, raw_capacity).await?;
        let engine = Arc::clone(&journal.engine);
        tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            let root = &engine.config().data_dir;
            fs::create_dir(root.join(DIRECTORY))?;
            File::open(root)?.sync_all()
        })
        .await??;
        let head = publish(Arc::clone(&journal.engine), incarnation, epoch, None).await?;
        Ok(Self {
            journal,
            incarnation,
            epoch,
            head,
            publishing: false,
        })
    }

    /// Recover the published head and verify its cutoff against the pinned journal.
    pub async fn resume(
        config: QuiverConfig,
        incarnation: u128,
        raw_capacity: u64,
        epoch: u64,
    ) -> Result<Self, JournalError> {
        check_epoch(epoch)?;
        let journal = InputJournal::resume(config, incarnation, raw_capacity).await?;
        let engine = Arc::clone(&journal.engine);
        let accepted = journal.accepted_through()?;
        let head = tokio::task::spawn_blocking(move || {
            let dir = engine.config().data_dir.join(DIRECTORY);
            File::open(&dir)?.sync_all()?;
            let head = load(&dir.join(HEAD), incarnation, epoch)?;
            if let Some(s) = &head {
                if Some(s.processed_through) > accepted {
                    return Err(JournalError::Invalid(
                        "checkpoint is ahead of accepted input",
                    ));
                }
                let record = engine.segment_store().read_bundle(s.marker)?;
                if LocalInput::replay(record, s.processed_through)?
                    != (LocalInput::Cutoff {
                        boundary_unix_nano: s.boundary,
                    })
                {
                    return Err(JournalError::Invalid(
                        "checkpoint references the wrong cutoff",
                    ));
                }
            }
            // Only after validating the published head and its dependencies.
            // Unlink interrupted staging rather than truncating an old inode.
            if let Err(e) = fs::remove_file(dir.join(STAGING))
                && e.kind() != std::io::ErrorKind::NotFound
            {
                return Err(e.into());
            }
            Ok(head)
        })
        .await??;
        Ok(Self {
            journal,
            incarnation,
            epoch,
            head,
            publishing: false,
        })
    }

    /// Admit raw input independently of publishing an evaluation.
    pub async fn admit(
        &mut self,
        inputs: Vec<LocalInput>,
    ) -> Result<RangeInclusive<InputOrdinal>, JournalError> {
        let _ = self.checkpoint()?;
        self.journal.admit(inputs).await
    }

    /// The published first minute, if any. This read neither evaluates nor consumes input.
    pub fn checkpoint(&self) -> Result<Option<&CounterCheckpoint>, JournalError> {
        if self.publishing {
            return Err(JournalError::Invalid(
                "checkpoint publication unresolved; resume the instance",
            ));
        }
        Ok(self.head.as_ref())
    }

    /// Publish at the first recorded cutoff, or return `None` if it has not
    /// been admitted. Repeating this call returns the same committed result.
    pub async fn evaluate_first(&mut self) -> Result<Option<&CounterCheckpoint>, JournalError> {
        if self.checkpoint()?.is_some() {
            return self.checkpoint();
        }
        self.publishing = true;
        match self.first_candidate().await {
            Ok(Some(result)) => {
                self.head = publish(
                    Arc::clone(&self.journal.engine),
                    self.incarnation,
                    self.epoch,
                    Some(result),
                )
                .await?;
            }
            Ok(None) => {}
            Err(error) => {
                self.publishing = false;
                return Err(error);
            }
        }
        self.publishing = false;
        self.checkpoint()
    }

    async fn first_candidate(&self) -> Result<Option<CounterCheckpoint>, JournalError> {
        let _accepted = self.journal.accepted_through()?;
        self.journal.engine.flush().await?;
        let epoch = self.epoch;
        let mut pane = FirstPane::default();
        let mut through = None;
        for seq in 0..self.journal.engine.segment_store().segment_count() as u64 {
            let store = Arc::clone(self.journal.engine.segment_store());
            let (next, folded, stop) = tokio::task::spawn_blocking(move || {
                let stop = visit_segment(
                    &store,
                    SegmentSeq::new(seq),
                    &mut through,
                    |at, ordinal, input| {
                        match input {
                            LocalInput::Metrics(metrics) => pane.observe(metrics, epoch)?,
                            LocalInput::Cutoff { boundary_unix_nano }
                                if boundary_unix_nano == epoch + MINUTE =>
                            {
                                return Ok(ControlFlow::Break((at, ordinal)));
                            }
                            LocalInput::Cutoff { .. } => {
                                return Err(JournalError::Invalid(
                                    "first cutoff must end the configured UTC minute",
                                ));
                            }
                        }
                        Ok(ControlFlow::Continue(()))
                    },
                )?;
                Ok::<_, JournalError>((through, pane, stop))
            })
            .await??;
            through = next;
            pane = folded;
            if let ControlFlow::Break((marker, ordinal)) = stop {
                return Ok(Some(CounterCheckpoint {
                    processed_through: ordinal,
                    epoch_start: epoch,
                    boundary: epoch + MINUTE,
                    by_service: pane.totals,
                    marker,
                }));
            }
        }
        Ok(None)
    }
}
