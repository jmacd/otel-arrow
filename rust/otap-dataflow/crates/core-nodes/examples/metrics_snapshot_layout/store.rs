// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{EPOCH_NS, MAX_CHUNK_ROWS, MINUTE_NS, Result, SERIES, schema, service};
use arrow::array::{Array, AsArray, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::Int64Type;
use futures::{Stream, StreamExt, stream};
use otel_arrow_dfe_quiver::record_bundle::{
    BundleDescriptor, PayloadRef, RecordBundle, SlotDescriptor, SlotId,
};
use otel_arrow_dfe_quiver::segment::{OpenSegment, SegmentReader, SegmentSeq, SegmentWriter};
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::path::Path;
use std::sync::{Arc, LazyLock};
use std::time::{SystemTime, UNIX_EPOCH};
use tempfile::{NamedTempFile, TempDir};

const SLOT: SlotId = SlotId::new(0);
static DESCRIPTOR: LazyLock<BundleDescriptor> =
    LazyLock::new(|| BundleDescriptor::new(vec![SlotDescriptor::new(SLOT, "requests")]));

struct Rows(RecordBatch);

impl RecordBundle for Rows {
    fn descriptor(&self) -> &BundleDescriptor {
        &DESCRIPTOR
    }
    fn ingestion_time(&self) -> SystemTime {
        UNIX_EPOCH
    }
    fn payload(&self, slot: SlotId) -> Option<PayloadRef<'_>> {
        (slot == SLOT).then_some(PayloadRef {
            schema_fingerprint: *blake3::hash(b"snapshot-layout:service:utf8,requests:int64:v1")
                .as_bytes(),
            batch: &self.0,
        })
    }
    fn item_count(&self) -> u64 {
        self.0.num_rows() as u64
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct Range {
    first: String,
    last: String,
    generation: u64,
    slot: usize,
}

impl Range {
    pub(super) fn contains(&self, key: &str) -> bool {
        self.first.as_str() <= key && key <= self.last.as_str()
    }

    fn filename(&self) -> String {
        format!("{}-{}.qseg", self.generation, self.slot)
    }

    fn load(&self, root: &Path) -> Result<(RecordBatch, usize)> {
        let reader = SegmentReader::open_mmap(root.join(self.filename()))?;
        let [entry] = reader.manifest() else {
            return Err("expected one bundle per fixture segment".into());
        };
        let batch = reader
            .read_bundle(entry)?
            .into_payloads()
            .remove(&SLOT)
            .ok_or("missing requests table")?;
        if batch.schema_ref() != &schema() || !(1..=MAX_CHUNK_ROWS).contains(&batch.num_rows()) {
            return Err("invalid snapshot range shape".into());
        }
        Ok((batch, reader.file_size()))
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct Manifest {
    sequence: u64,
    epoch_start_unix_nano: u64,
    sealed_through_unix_nano: u64,
    ranges: Vec<Range>,
}

/// Each published range is immutable. The private fixture directory retains
/// old objects until all consumers (including DataFusion streams) finish.
#[derive(Debug, Clone)]
pub(super) struct Cut {
    root: Arc<TempDir>,
    manifest: Arc<Manifest>,
}

impl Cut {
    pub(super) fn open(root: &Arc<TempDir>) -> Result<Self> {
        let manifest = serde_json::from_reader(File::open(root.path().join("head.json"))?)?;
        Ok(Self {
            root: root.clone(),
            manifest: Arc::new(manifest),
        })
    }

    pub(super) fn ranges(&self) -> &[Range] {
        &self.manifest.ranges
    }

    pub(super) fn boundary_ms(&self) -> u64 {
        self.manifest.sealed_through_unix_nano / 1_000_000
    }

    fn find(&self, key: &str) -> Option<usize> {
        let ranges = self.ranges();
        let i = ranges.partition_point(|r| r.last.as_str() < key);
        ranges.get(i).filter(|r| r.contains(key)).map(|_| i)
    }

    pub(super) fn scan(
        &self,
        key: Option<&str>,
    ) -> impl Stream<Item = Result<(RecordBatch, usize)>> + Send + 'static + use<> {
        let selected = match key {
            None => 0..self.ranges().len(),
            Some(key) => self.find(key).map_or(0..0, |i| i..i + 1),
        };
        let pinned = self.clone();
        stream::iter(selected).then(move |i| {
            let pinned = pinned.clone();
            async move {
                tokio::task::spawn_blocking(move || pinned.ranges()[i].load(pinned.root.path()))
                    .await?
            }
        })
    }
}

pub(super) struct Written {
    pub(super) data: u64,
    pub(super) head: u64,
}

async fn write_range(
    root: &Path,
    generation: u64,
    slot: usize,
    batch: RecordBatch,
) -> Result<(Range, u64)> {
    let names = batch.column(0).as_string::<i32>();
    let range = Range {
        first: names.value(0).into(),
        last: names.value(names.len() - 1).into(),
        generation,
        slot,
    };
    let mut segment = OpenSegment::new();
    let _ = segment.append(&Rows(batch))?;
    let staging = NamedTempFile::new_in(root)?.into_temp_path();
    let (bytes, _) = SegmentWriter::new(SegmentSeq::new(generation), cfg!(unix))
        .write_segment(&staging, segment)
        .await?;
    staging.persist_noclobber(root.join(range.filename()))?;
    Ok((range, bytes))
}

fn publish(root: &Path, manifest: &Manifest, data: u64) -> Result<Written> {
    let mut stage = NamedTempFile::new_in(root)?;
    serde_json::to_writer(stage.as_file_mut(), manifest)?;
    stage.as_file().sync_all()?;
    #[cfg(unix)]
    File::open(root)?.sync_all()?;
    let head = stage.persist(root.join("head.json"))?.metadata()?.len();
    #[cfg(unix)]
    File::open(root)?.sync_all()?;
    Ok(Written { data, head })
}

pub(super) async fn seed(root: &Path, chunk_rows: usize) -> Result<Written> {
    if !(1..=MAX_CHUNK_ROWS).contains(&chunk_rows) {
        return Err("unsupported snapshot range size".into());
    }
    let mut ranges = Vec::new();
    let mut bytes = 0;
    for (slot, first) in (0..SERIES).step_by(chunk_rows).enumerate() {
        let rows = first..SERIES.min(first + chunk_rows);
        let names = StringArray::from_iter_values(rows.clone().map(service));
        let counts = Int64Array::from_iter_values(rows.map(|i| i as i64 + 1));
        let batch = RecordBatch::try_new(schema(), vec![Arc::new(names), Arc::new(counts)])?;
        let (range, written) = write_range(root, 1, slot, batch).await?;
        ranges.push(range);
        bytes += written;
    }
    publish(
        root,
        &Manifest {
            sequence: 1,
            epoch_start_unix_nano: EPOCH_NS,
            sealed_through_unix_nano: EPOCH_NS + MINUTE_NS,
            ranges,
        },
        bytes,
    )
}

pub(super) async fn increment(old: &Cut, key: &str, delta: i64) -> Result<Written> {
    let mut ranges = old.ranges().to_vec();
    let range = &mut ranges[old.find(key).ok_or("no range for key")?];
    let (batch, _) = range.load(old.root.path())?;
    let names = batch.column(0).as_string::<i32>();
    let pos = names
        .iter()
        .position(|v| v == Some(key))
        .ok_or("missing series")?;
    let counts = batch.column(1).as_primitive::<Int64Type>();
    let mut counts = counts.values().to_vec();
    counts[pos] = counts[pos].checked_add(delta).ok_or("counter overflow")?;
    let batch = RecordBatch::try_new(
        schema(),
        vec![batch.column(0).clone(), Arc::new(Int64Array::from(counts))],
    )?;
    let sequence = old.manifest.sequence + 1;
    let (replacement, bytes) = write_range(old.root.path(), sequence, range.slot, batch).await?;
    *range = replacement;
    publish(
        old.root.path(),
        &Manifest {
            sequence,
            epoch_start_unix_nano: old.manifest.epoch_start_unix_nano,
            sealed_through_unix_nano: old.manifest.sealed_through_unix_nano + MINUTE_NS,
            ranges,
        },
        bytes,
    )
}
