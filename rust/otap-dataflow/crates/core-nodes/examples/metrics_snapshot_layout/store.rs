// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{EPOCH_NS, MAX_CHUNK_ROWS, MINUTE_NS, Result, SERIES, schema, service};
use arrow::array::{Array, AsArray, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::Int64Type;
use futures::{Stream, stream};
use otel_arrow_dfe_quiver::record_bundle::{
    BundleDescriptor, PayloadRef, RecordBundle, SlotDescriptor, SlotId,
};
use otel_arrow_dfe_quiver::segment::{OpenSegment, SegmentSeq, SegmentWriter};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::File;
use std::path::Path;
use std::sync::{Arc, LazyLock};
use std::time::{SystemTime, UNIX_EPOCH};
use tempfile::{NamedTempFile, TempDir, TempPath};

mod files;
pub(super) mod retention;
pub(super) use files::MAX_PACK_WIDTH;
use files::{Files, Layer};

const SLOT: SlotId = SlotId::new(0);
pub(super) const MAX_OVERLAYS: usize = 7;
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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    overlays: Vec<Layer>,
}

#[derive(Debug, Default, Clone, Copy)]
pub(super) struct Reads {
    pub(super) files: usize,
    pub(super) bytes: usize,
    pub(super) largest: usize,
    pub(super) peak_pack_cache: usize,
}

impl std::ops::AddAssign for Reads {
    fn add_assign(&mut self, rhs: Self) {
        self.files += rhs.files;
        self.bytes += rhs.bytes;
        self.largest = self.largest.max(rhs.largest);
        self.peak_pack_cache = self.peak_pack_cache.max(rhs.peak_pack_cache);
    }
}

fn row(names: &StringArray, key: &str) -> Option<usize> {
    let (mut lo, mut hi) = (0, names.len());
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        match names.value(mid).cmp(key) {
            std::cmp::Ordering::Less => lo = mid + 1,
            std::cmp::Ordering::Greater => hi = mid,
            std::cmp::Ordering::Equal => return Some(mid),
        }
    }
    None
}

impl Range {
    pub(super) fn contains(&self, key: &str) -> bool {
        self.first.as_str() <= key && key <= self.last.as_str()
    }

    fn load(&self, root: &Path, layer: Layer, files: &mut Files) -> Result<RecordBatch> {
        let batch = files.batch(root, self.slot, layer)?;
        if batch.schema_ref() != &schema() || !(1..=MAX_CHUNK_ROWS).contains(&batch.num_rows()) {
            return Err("invalid snapshot range shape".into());
        }
        let keys = batch.column(0).as_string::<i32>();
        if !self.contains(keys.value(0)) || !self.contains(keys.value(keys.len() - 1)) {
            return Err("bundle belongs to a different key range".into());
        }
        Ok(batch)
    }

    fn newest_first(&self) -> impl Iterator<Item = Layer> + '_ {
        self.overlays
            .iter()
            .rev()
            .copied()
            .chain(std::iter::once(Layer::Separate(self.generation)))
    }

    fn point(&self, root: &Path, key: &str, files: &mut Files) -> Result<RecordBatch> {
        for layer in self.newest_first() {
            let batch = self.load(root, layer, files)?;
            if let Some(i) = row(batch.column(0).as_string::<i32>(), key) {
                return Ok(batch.slice(i, 1));
            }
        }
        Ok(RecordBatch::new_empty(schema()))
    }

    fn materialize(&self, root: &Path, files: &mut Files) -> Result<RecordBatch> {
        let base = self.load(root, Layer::Separate(self.generation), files)?;
        if self.overlays.is_empty() {
            return Ok(base);
        }
        let names = base.column(0).as_string::<i32>();
        let mut counts = base.column(1).as_primitive::<Int64Type>().values().to_vec();
        for &layer in &self.overlays {
            let layer = self.load(root, layer, files)?;
            let keys = layer.column(0).as_string::<i32>();
            let values = layer.column(1).as_primitive::<Int64Type>();
            for i in 0..layer.num_rows() {
                let pos = row(names, keys.value(i)).ok_or("overlay key missing from base")?;
                counts[pos] = values.value(i);
            }
        }
        Ok(RecordBatch::try_new(
            schema(),
            vec![base.column(0).clone(), Arc::new(Int64Array::from(counts))],
        )?)
    }

    fn sparse_update(
        &self,
        root: &Path,
        updates: &[(&str, i64)],
        files: &mut Files,
    ) -> Result<RecordBatch> {
        let mut values = vec![None; updates.len()];
        let mut missing = values.len();
        // Check a previous cumulative value once per key, opening each layer
        // at most once for the entire range's batch of updates.
        for layer in self.newest_first() {
            let layer = self.load(root, layer, files)?;
            let keys = layer.column(0).as_string::<i32>();
            let old = layer.column(1).as_primitive::<Int64Type>();
            for (&(key, delta), value) in updates.iter().zip(&mut values) {
                if value.is_none()
                    && let Some(i) = row(keys, key)
                {
                    *value = Some(old.value(i).checked_add(delta).ok_or("counter overflow")?);
                    missing -= 1;
                }
            }
            if missing == 0 {
                return Ok(RecordBatch::try_new(
                    schema(),
                    vec![
                        Arc::new(StringArray::from_iter_values(
                            updates.iter().map(|(key, _)| *key),
                        )),
                        Arc::new(Int64Array::from(values)),
                    ],
                )?);
            }
        }
        Err("missing series".into())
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
        let manifest: Manifest =
            serde_json::from_reader(File::open(root.path().join("head.json"))?)?;
        for r in &manifest.ranges {
            let mut last = r.generation;
            if last > manifest.sequence || r.overlays.len() > MAX_OVERLAYS {
                return Err("invalid snapshot range history".into());
            }
            for &layer in &r.overlays {
                if let Layer::Packed {
                    first_slot, bundle, ..
                } = layer
                    && !r
                        .slot
                        .checked_sub(first_slot)
                        .is_some_and(|offset| offset < MAX_PACK_WIDTH && bundle <= offset)
                {
                    return Err("invalid packed overlay location".into());
                }
                let next = layer.generation();
                if next <= last || next > manifest.sequence {
                    return Err("invalid overlay generation".into());
                }
                last = next;
            }
        }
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

    pub(super) fn max_depth(&self) -> usize {
        self.ranges()
            .iter()
            .map(|r| r.overlays.len())
            .max()
            .unwrap_or_default()
    }

    fn find(&self, key: &str) -> Option<usize> {
        let ranges = self.ranges();
        let i = ranges.partition_point(|r| r.last.as_str() < key);
        ranges.get(i).filter(|r| r.contains(key)).map(|_| i)
    }

    pub(super) fn scan(
        &self,
        key: Option<&str>,
    ) -> impl Stream<Item = Result<(RecordBatch, Reads)>> + Send + 'static + use<> {
        let selected = match key {
            None => 0..self.ranges().len(),
            Some(key) => self.find(key).map_or(0..0, |i| i..i + 1),
        };
        let pinned = self.clone();
        let key = key.map(str::to_owned);
        stream::try_unfold(
            (selected, Files::default()),
            move |(mut selected, mut files)| {
                let pinned = pinned.clone();
                let key = key.clone();
                async move {
                    let Some(i) = selected.next() else {
                        return Ok(None);
                    };
                    let (item, files) = tokio::task::spawn_blocking(move || -> Result<_> {
                        let range = &pinned.ranges()[i];
                        let batch = match key {
                            Some(k) => range.point(pinned.root.path(), &k, &mut files)?,
                            None => range.materialize(pinned.root.path(), &mut files)?,
                        };
                        Ok(((batch, std::mem::take(&mut files.reads)), files))
                    })
                    .await??;
                    Ok(Some((item, (selected, files))))
                }
            },
        )
    }
}

#[derive(Default)]
pub(super) struct Written {
    pub(super) data: u64,
    pub(super) head: u64,
    pub(super) reads: Reads,
    pub(super) bases: usize,
    pub(super) patches: usize,
    pub(super) patch_files: usize,
}

struct StagedFile {
    name: String,
    file: TempPath,
    bytes: u64,
}

impl StagedFile {
    fn install(self, root: &Path) -> Result<u64> {
        self.file.persist_noclobber(root.join(self.name))?;
        Ok(self.bytes)
    }
}

async fn stage_file(
    root: &Path,
    generation: u64,
    name: String,
    batches: impl IntoIterator<Item = RecordBatch>,
) -> Result<StagedFile> {
    let mut segment = OpenSegment::new();
    for batch in batches {
        let _ = segment.append(&Rows(batch))?;
    }
    let staging = NamedTempFile::new_in(root)?.into_temp_path();
    let (bytes, _) = SegmentWriter::new(SegmentSeq::new(generation), cfg!(unix))
        .write_segment(&staging, segment)
        .await?;
    Ok(StagedFile {
        name,
        file: staging,
        bytes,
    })
}

async fn stage_range(
    root: &Path,
    generation: u64,
    slot: usize,
    batch: RecordBatch,
) -> Result<(Range, StagedFile)> {
    let names = batch.column(0).as_string::<i32>();
    let range = Range {
        first: names.value(0).into(),
        last: names.value(names.len() - 1).into(),
        generation,
        slot,
        overlays: Vec::new(),
    };
    let file = stage_file(
        root,
        generation,
        Layer::Separate(generation).filename(slot),
        [batch],
    )
    .await?;
    Ok((range, file))
}

fn publish(root: &Path, manifest: &Manifest, mut written: Written) -> Result<Written> {
    let mut stage = NamedTempFile::new_in(root)?;
    serde_json::to_writer(stage.as_file_mut(), manifest)?;
    stage.as_file().sync_all()?;
    #[cfg(unix)]
    File::open(root)?.sync_all()?;
    written.head = stage.persist(root.join("head.json"))?.metadata()?.len();
    #[cfg(unix)]
    File::open(root)?.sync_all()?;
    Ok(written)
}

pub(super) async fn seed(root: &Path, chunk_rows: usize) -> Result<Written> {
    if !(1..=MAX_CHUNK_ROWS).contains(&chunk_rows) {
        return Err("unsupported snapshot range size".into());
    }
    let mut ranges = Vec::new();
    let mut written = Written::default();
    for (slot, first) in (0..SERIES).step_by(chunk_rows).enumerate() {
        let rows = first..SERIES.min(first + chunk_rows);
        let names = StringArray::from_iter_values(rows.clone().map(service));
        let counts = Int64Array::from_iter_values(rows.map(|i| i as i64 + 1));
        let batch = RecordBatch::try_new(schema(), vec![Arc::new(names), Arc::new(counts)])?;
        let (range, file) = stage_range(root, 1, slot, batch).await?;
        ranges.push(range);
        written.data += file.install(root)?;
        written.bases += 1;
    }
    publish(
        root,
        &Manifest {
            sequence: 1,
            epoch_start_unix_nano: EPOCH_NS,
            sealed_through_unix_nano: EPOCH_NS + MINUTE_NS,
            ranges,
        },
        written,
    )
}

fn apply_increments(batch: RecordBatch, changes: &[(&str, i64)]) -> Result<RecordBatch> {
    let names = batch.column(0).as_string::<i32>();
    let mut rows = names.iter().enumerate();
    let counts = batch.column(1).as_primitive::<Int64Type>();
    let mut counts = counts.values().to_vec();
    // Both the range and its changes are sorted by service; visit each row at most once.
    for &(key, delta) in changes {
        let (pos, _) = rows
            .find(|(_, v)| *v == Some(key))
            .ok_or("missing series")?;
        counts[pos] = counts[pos].checked_add(delta).ok_or("counter overflow")?;
    }
    Ok(RecordBatch::try_new(
        schema(),
        vec![batch.column(0).clone(), Arc::new(Int64Array::from(counts))],
    )?)
}

pub(super) async fn increment(old: &Cut, changes: &BTreeMap<String, i64>) -> Result<Written> {
    increment_with_depth(old, changes, 0).await
}

pub(super) async fn increment_with_depth(
    old: &Cut,
    changes: &BTreeMap<String, i64>,
    depth: usize,
) -> Result<Written> {
    increment_packed(old, changes, depth, 1).await
}

pub(super) async fn increment_packed(
    old: &Cut,
    changes: &BTreeMap<String, i64>,
    depth: usize,
    pack_width: usize,
) -> Result<Written> {
    if depth > MAX_OVERLAYS {
        return Err("unsupported snapshot overlay depth".into());
    }
    if !(1..=MAX_PACK_WIDTH).contains(&pack_width) {
        return Err("unsupported snapshot pack width".into());
    }
    let mut by_slot = BTreeMap::<usize, Vec<(&str, i64)>>::new();
    for (key, &delta) in changes {
        let slot = old.find(key).ok_or("no range for key")?;
        by_slot.entry(slot).or_default().push((key, delta));
    }
    let sequence = old.manifest.sequence + 1;
    let root = old.root.path();
    let mut written = Written::default();
    let mut ranges = old.ranges().to_vec();
    let mut staged = Vec::new();
    let mut files = Files::default();
    let slots: Vec<_> = by_slot.into_iter().collect();
    for stripe in slots.chunk_by(|a, b| a.0 / pack_width == b.0 / pack_width) {
        let mut patches = Vec::new();
        for (slot, updates) in stripe {
            let range = &old.ranges()[*slot];
            if range.overlays.len() < depth {
                patches.push((*slot, range.sparse_update(root, updates, &mut files)?));
            } else {
                let batch = apply_increments(range.materialize(root, &mut files)?, updates)?;
                let (replacement, file) = stage_range(root, sequence, *slot, batch).await?;
                ranges[*slot] = replacement;
                staged.push(file);
                written.bases += 1;
            }
        }
        if patches.is_empty() {
            continue;
        }
        let first_slot = patches[0].0;
        let packed = patches.len() > 1;
        let location = |bundle| {
            if packed {
                Layer::Packed {
                    generation: sequence,
                    first_slot,
                    bundle,
                }
            } else {
                Layer::Separate(sequence)
            }
        };
        for (bundle, (slot, _)) in patches.iter().enumerate() {
            ranges[*slot].overlays.push(location(bundle));
        }
        written.patches += patches.len();
        staged.push(
            stage_file(
                root,
                sequence,
                location(0).filename(first_slot),
                patches.into_iter().map(|(_, b)| b),
            )
            .await?,
        );
        written.patch_files += 1;
    }
    written.reads = files.reads;
    // Install immutable names only after every range has staged successfully.
    for file in staged {
        written.data += file.install(root)?;
    }
    publish(
        root,
        &Manifest {
            sequence,
            epoch_start_unix_nano: old.manifest.epoch_start_unix_nano,
            sealed_through_unix_nano: old.manifest.sealed_through_unix_nano + MINUTE_NS,
            ranges,
        },
        written,
    )
}

/// Scenario: The last key in a multi-range commit overflows after the first range has already staged.
/// Guarantees: The head remains at the old cut and a corrected retry can publish both increments at the next sequence.
#[cfg(test)]
#[tokio::test]
async fn rejected_batch_leaves_next_generation_available() -> Result<()> {
    use super::{INCREMENT, private_root, verify};
    use futures::TryStreamExt;
    let root = private_root()?;
    let _ = seed(root.path(), MAX_CHUNK_ROWS).await?;
    let old = Cut::open(&root)?;
    let last = SERIES - 1;
    let mut changes = BTreeMap::from([(service(0), INCREMENT), (service(last), i64::MAX)]);
    let Err(error) = increment(&old, &changes).await else {
        panic!("overflowing batch was published")
    };
    assert_eq!(error.to_string(), "counter overflow");
    let unchanged = Cut::open(&root)?;
    assert_eq!(unchanged.manifest.sequence, old.manifest.sequence);
    assert_eq!(unchanged.ranges(), old.ranges());

    let _ = changes.insert(service(last), INCREMENT);
    let _ = increment(&unchanged, &changes).await?;
    let new = Cut::open(&root)?;
    assert_eq!(new.manifest.sequence, old.manifest.sequence + 1);
    verify(
        new.scan(None).map_ok(|(batch, _)| batch),
        0..SERIES,
        &[0, last],
    )
    .await?;
    verify(old.scan(None).map_ok(|(batch, _)| batch), 0..SERIES, &[]).await
}

/// Scenario: Two sparse publications revise overlapping keys, then a third update compacts that range.
/// Guarantees: Hot, earlier-only and untouched keys resolve at their respective layers; compaction preserves a pinned historical cut and an overflowing append cannot replace the head.
#[cfg(test)]
#[tokio::test]
async fn overlay_revisions_remain_independent_of_compaction() -> Result<()> {
    let root = super::private_root()?;
    let _ = seed(root.path(), MAX_CHUNK_ROWS).await?;
    let initial = Cut::open(&root)?;
    let changes = |pairs: &[(usize, i64)]| pairs.iter().map(|&(i, n)| (service(i), n)).collect();
    let _ = increment_with_depth(&initial, &changes(&[(0, 7), (1, 7)]), 2).await?;
    let first = Cut::open(&root)?;
    let bad = increment_with_depth(&first, &changes(&[(0, i64::MAX)]), 2).await;
    assert!(matches!(bad, Err(e) if e.to_string() == "counter overflow"));
    assert_eq!(Cut::open(&root)?.ranges(), first.ranges());
    let _ = increment_with_depth(&first, &changes(&[(1, 1), (2, 4)]), 2).await?;
    let pinned = Cut::open(&root)?;
    let compact = increment_with_depth(&pinned, &changes(&[(3, 10)]), 2).await?;
    assert_eq!((compact.bases, compact.patches), (1, 0));
    let latest = Cut::open(&root)?;
    for (i, value, files) in [(0, 8, 2), (1, 10, 1), (2, 7, 1), (3, 4, 3)] {
        let mut files_read = Files::default();
        let batch = pinned.ranges()[0].point(root.path(), &service(i), &mut files_read)?;
        assert_eq!(batch.column(1).as_primitive::<Int64Type>().value(0), value);
        assert_eq!(files_read.reads.files, files);
    }
    let values = |cut: &Cut| -> Result<Vec<i64>> {
        let batch = cut.ranges()[0].materialize(root.path(), &mut Files::default())?;
        Ok(batch.column(1).as_primitive::<Int64Type>().values()[..4].to_vec())
    };
    assert_eq!(values(&pinned)?, [8, 10, 7, 4]);
    assert_eq!(values(&latest)?, [8, 10, 7, 14]);
    Ok(())
}

/// Scenario: Nonadjacent ranges share one patch file, then only one of them compacts while a third range gets its first update.
/// Guarantees: Bundle positions address the correct keys, one scan opens the pack only once, and both the retained range and a previously pinned cut can still read it.
#[cfg(test)]
#[tokio::test]
async fn packed_ranges_survive_independent_compaction() -> Result<()> {
    use futures::TryStreamExt;
    let root = super::private_root()?;
    let _ = seed(root.path(), MAX_CHUNK_ROWS).await?;
    let cut = Cut::open(&root)?;
    let changes = |pairs: &[(usize, i64)]| pairs.iter().map(|&(i, n)| (service(i), n)).collect();
    let (a, b, c) = (2, MAX_CHUNK_ROWS + 3, 2 * MAX_CHUNK_ROWS + 5);
    let w = increment_packed(&cut, &changes(&[(a, 7), (c, 11)]), 1, 4).await?;
    assert_eq!((w.bases, w.patches, w.patch_files), (0, 2, 1));
    let pinned = Cut::open(&root)?;
    let w = increment_packed(&pinned, &changes(&[(a, 1), (b, 3)]), 1, 4).await?;
    assert_eq!((w.bases, w.patches, w.patch_files), (1, 1, 1));
    let latest = Cut::open(&root)?;
    for (cut, files, newer) in [
        (&pinned, pinned.ranges().len() + 1, false),
        (&latest, latest.ranges().len() + 2, true),
    ] {
        let mut reads = Reads::default();
        let stream = cut.scan(None).map_ok(|(batch, r)| {
            reads += r;
            batch
        });
        super::verify_values(stream, 0..SERIES, |i| {
            i as i64
                + 1
                + if i == a {
                    7 + i64::from(newer)
                } else if i == c {
                    11
                } else if i == b && newer {
                    3
                } else {
                    0
                }
        })
        .await?;
        assert_eq!(reads.files, files);
    }
    Ok(())
}
