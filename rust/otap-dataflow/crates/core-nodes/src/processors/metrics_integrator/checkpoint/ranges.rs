// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use arrow::array::{FixedSizeBinaryBuilder, UInt8Array};
use arrow::datatypes::UInt8Type;
use std::num::NonZeroU8;

const ROWS: usize = 64;
const MAX_RANGES: usize = MAX_SERVICES.div_ceil(ROWS);
// Two retained cuts and a completely different successor must fit together.
const SLOTS: NonZeroU8 = {
    let slots = (RETAINED + 1) * MAX_RANGES;
    assert!(slots <= u8::MAX as usize && ROWS <= u8::MAX as usize);
    NonZeroU8::new(slots as u8).expect("positive arena")
};
const MAX_OBJECT: NonZeroU64 = NonZeroU64::new(32 << 10).expect("positive range limit");
pub(super) const UNSTAMPED_INDEX: &str = "metrics_integrator.requests_minute.v3";
pub(super) const INDEX: &str = "metrics_integrator.requests_minute.v4";
const DOMAIN: &[u8] = b"metrics_integrator.requests.service-range.v1";
pub(super) type Catalog = BTreeMap<[u8; 32], u8>;
pub(super) type ReadObject<'a> =
    dyn Fn(u8) -> Result<SegmentReader, otel_arrow_dfe_quiver::SegmentError> + 'a;

pub(super) struct Store {
    pub files: ReplayCheckpoint,
    pub live: Catalog,
    pub push: Option<Box<PushCursor>>,
}

impl Store {
    pub fn arena(files: ReplayCheckpoint) -> Result<ReplayCheckpoint, JournalError> {
        Ok(files.with_object_slots(SLOTS, MAX_OBJECT)?)
    }

    pub fn prune(mut self) -> std::io::Result<Self> {
        self.files
            .retain_objects(&self.live.values().copied().collect::<Vec<_>>())?;
        Ok(self)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct ServiceRange {
    pub batch: RecordBatch,
    digest: [u8; 32],
}

// The validated schema contains only strings and integers.
impl Eq for ServiceRange {}

impl ServiceRange {
    fn checked(batch: RecordBatch) -> Result<Self, JournalError> {
        if batch.schema_ref().fields() != &*FIELDS
            || !batch.schema_ref().metadata().is_empty()
            || !(1..=ROWS).contains(&batch.num_rows())
        {
            return Err(JournalError::Invalid(
                "invalid service range schema or size",
            ));
        }
        let keys = batch.column(0).as_string::<i32>();
        let deltas = batch.column(1).as_primitive::<Int64Type>();
        let totals = batch.column(2).as_primitive::<Int64Type>();
        let mut hash = blake3::Hasher::new();
        let _ = hash.update(DOMAIN);
        for i in 0..keys.len() {
            let key = keys.value(i);
            let total = totals.value(i);
            if keys.is_null(i)
                || key.is_empty()
                || key.len() > MAX_LABEL
                || (i > 0 && keys.value(i - 1) >= key)
                || totals.is_null(i)
                || total < 0
            {
                return Err(JournalError::Invalid("invalid service range row"));
            }
            // -1 is outside the nonnegative delta domain; zero is an observed point.
            let delta = if deltas.is_null(i) {
                -1
            } else {
                let d = deltas.value(i);
                if !(0..=total).contains(&d) {
                    return Err(JournalError::Invalid("invalid service range delta"));
                }
                d
            };
            let _ = hash
                .update(&(key.len() as u32).to_le_bytes())
                .update(key.as_bytes())
                .update(&delta.to_le_bytes())
                .update(&total.to_le_bytes());
        }
        Ok(Self {
            digest: *hash.finalize().as_bytes(),
            batch,
        })
    }

    fn key(&self, i: usize) -> &str {
        self.batch.column(0).as_string::<i32>().value(i)
    }
    fn first(&self) -> &str {
        self.key(0)
    }
    pub fn last(&self) -> &str {
        self.key(self.batch.num_rows() - 1)
    }

    fn column(&self, t: CounterTemporality) -> &Int64Array {
        let index = match t {
            CounterTemporality::Delta => 1,
            CounterTemporality::Cumulative => 2,
        };
        self.batch.column(index).as_primitive::<Int64Type>()
    }

    pub fn point(&self, key: &str, t: CounterTemporality) -> Option<i64> {
        let (mut lo, mut hi) = (0, self.batch.num_rows());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.key(mid).cmp(key) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => {
                    let values = self.column(t);
                    return values.is_valid(mid).then(|| values.value(mid));
                }
            }
        }
        None
    }

    pub fn values(&self, t: CounterTemporality) -> impl Iterator<Item = (&str, i64)> {
        self.column(t)
            .iter()
            .enumerate()
            .filter_map(move |(i, v)| Some((self.key(i), v?)))
    }
}

pub(super) fn build(
    totals: &BTreeMap<String, i64>,
    deltas: &BTreeMap<String, i64>,
    previous: &[ServiceRange],
) -> Result<Vec<ServiceRange>, JournalError> {
    let rows: Vec<_> = totals.iter().collect();
    let schema = Arc::new(Schema::new(FIELDS.clone()));
    rows.chunks(ROWS)
        .enumerate()
        .map(|(index, part)| {
            if let Some(old) = previous.get(index)
                && old.batch.num_rows() == part.len()
                && old
                    .values(CounterTemporality::Cumulative)
                    .eq(part.iter().map(|(k, n)| (k.as_str(), **n)))
                && old
                    .column(CounterTemporality::Delta)
                    .iter()
                    .eq(part.iter().map(|(k, _)| deltas.get(*k).copied()))
            {
                return Ok(old.clone());
            }
            ServiceRange::checked(
                RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(StringArray::from_iter_values(
                            part.iter().map(|(key, _)| key.as_str()),
                        )),
                        Arc::new(Int64Array::from_iter(
                            part.iter().map(|(key, _)| deltas.get(*key).copied()),
                        )),
                        Arc::new(Int64Array::from_iter_values(part.iter().map(|(_, n)| **n))),
                    ],
                )
                .expect("range columns share a length and schema"),
            )
        })
        .collect()
}

static INDEX_FIELDS: LazyLock<Fields> = LazyLock::new(|| {
    vec![
        Field::new("slot", DataType::UInt8, false),
        Field::new("rows", DataType::UInt8, false),
        Field::new("first", DataType::Utf8, false),
        Field::new("last", DataType::Utf8, false),
        Field::new("digest", DataType::FixedSizeBinary(32), false),
    ]
    .into()
});

pub(super) fn index_bundle(
    profile: &str,
    manifest: String,
    ranges: &[ServiceRange],
    store: &mut Store,
    retained: &mut Catalog,
) -> Result<HeadBundle, JournalError> {
    let mut slots = Vec::with_capacity(ranges.len());
    let mut digests = FixedSizeBinaryBuilder::with_capacity(ranges.len(), 32);
    for r in ranges {
        let slot = match store.live.entry(r.digest) {
            std::collections::btree_map::Entry::Occupied(e) => *e.get(),
            std::collections::btree_map::Entry::Vacant(e) => {
                let mut segment = OpenSegment::new();
                let _ = segment.append(&HeadBundle(
                    r.batch.clone(),
                    *blake3::hash(DOMAIN).as_bytes(),
                ))?;
                *e.insert(store.files.write_object(segment)?)
            }
        };
        let _ = retained.insert(r.digest, slot);
        slots.push(slot);
        digests.append_value(r.digest).expect("fixed digest width");
    }
    let fingerprint = *blake3::hash(manifest.as_bytes()).as_bytes();
    let schema = Schema::new_with_metadata(
        INDEX_FIELDS.clone(),
        HashMap::from([(profile.into(), manifest)]),
    );
    let batch = RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(UInt8Array::from(slots)),
            Arc::new(UInt8Array::from_iter_values(
                ranges.iter().map(|r| r.batch.num_rows() as u8),
            )),
            Arc::new(StringArray::from_iter_values(
                ranges.iter().map(ServiceRange::first),
            )),
            Arc::new(StringArray::from_iter_values(
                ranges.iter().map(ServiceRange::last),
            )),
            Arc::new(digests.finish()),
        ],
    )
    .expect("fixed index columns");
    Ok(HeadBundle(batch, fingerprint))
}

pub(super) fn resolve(
    index: &RecordBatch,
    read: &ReadObject<'_>,
    cache: &mut BTreeMap<u8, ServiceRange>,
) -> Result<Vec<ServiceRange>, JournalError> {
    if index.schema_ref().fields() != &*INDEX_FIELDS
        || index.num_rows() > MAX_RANGES
        || index.columns().iter().any(|a| a.null_count() != 0)
    {
        return Err(JournalError::Invalid("invalid service range index"));
    }
    let slots = index.column(0).as_primitive::<UInt8Type>();
    let counts = index.column(1).as_primitive::<UInt8Type>();
    let first = index.column(2).as_string::<i32>();
    let last = index.column(3).as_string::<i32>();
    let digests = index.column(4).as_fixed_size_binary();
    let mut ranges = Vec::with_capacity(slots.len());
    for i in 0..slots.len() {
        let slot = slots.value(i);
        let r = match cache.entry(slot) {
            std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::btree_map::Entry::Vacant(e) => {
                let segment = read(slot)?;
                let [entry] = segment.manifest() else {
                    return Err(JournalError::Invalid("expected one service range bundle"));
                };
                let bundle = segment.read_bundle(entry)?;
                let batch = bundle
                    .payload(RESULT)
                    .filter(|_| bundle.slot_count() == 1)
                    .ok_or(JournalError::Invalid("expected one service range table"))?;
                e.insert(ServiceRange::checked(batch.clone())?)
            }
        };
        if r.digest != digests.value(i)
            || usize::from(counts.value(i)) != r.batch.num_rows()
            || first.value(i) != r.first()
            || last.value(i) != r.last()
            || (i > 0 && last.value(i - 1) >= r.first())
        {
            return Err(JournalError::Invalid(
                "service range does not match checkpoint index",
            ));
        }
        ranges.push(r.clone());
    }
    Ok(ranges)
}

pub(super) fn catalog(cache: BTreeMap<u8, ServiceRange>) -> Result<Catalog, JournalError> {
    let slots = cache.len();
    let catalog: Catalog = cache
        .into_iter()
        .map(|(slot, r)| (r.digest, slot))
        .collect();
    if slots != catalog.len() {
        return Err(JournalError::Invalid(
            "service range stored under multiple slots",
        ));
    }
    Ok(catalog)
}
