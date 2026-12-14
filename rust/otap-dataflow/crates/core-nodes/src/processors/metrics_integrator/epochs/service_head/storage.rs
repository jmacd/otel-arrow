// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::processors::metrics_integrator::{
    ServiceCounterTotal,
    checkpoint::{HeadBundle, RESULT},
};
use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    UInt32Array,
};
use arrow::datatypes::{DataType, Field, Fields, Float64Type, Int64Type, Schema, UInt32Type};
use otel_arrow_dfe_pdata_views::views::metrics::Value;
use otel_arrow_dfe_quiver::segment::{OpenSegment, SegmentReader};
use std::{
    collections::{BTreeMap, HashMap},
    sync::LazyLock,
};

const FORMAT: &str = "metrics_integrator.strict_service_asof.v1";
static FIELDS: LazyLock<Fields> = LazyLock::new(|| {
    vec![
        Field::new("service", DataType::Utf8, false),
        Field::new("int_value", DataType::Int64, true),
        Field::new("double_value", DataType::Float64, true),
        Field::new("uncertain", DataType::Boolean, false),
        Field::new("unallocated_intervals", DataType::UInt32, false),
    ]
    .into()
});

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    profile: Profile,
    cut: Position,
}

#[derive(Serialize, Deserialize)]
enum Position {
    Genesis,
    Evaluated(Cut),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cut {
    sequence: NonZeroU64,
    closing: NonZeroU64,
    end: u64,
}

fn bundle(
    profile: &Profile,
    snapshot: Option<&PublishedServiceCounters>,
) -> Result<HeadBundle, JournalError> {
    let manifest = serde_json::to_string(&Manifest {
        profile: profile.clone(),
        cut: snapshot.map_or(Position::Genesis, |s| {
            Position::Evaluated(Cut {
                sequence: s.commit.sequence,
                closing: s.window.closing_cut.0,
                end: s.window.end_unix_nano,
            })
        }),
    })?;
    // Schema metadata distinguishes two versions of the same services in one segment.
    let fingerprint = *blake3::hash(manifest.as_bytes()).as_bytes();
    let schema = Arc::new(Schema::new_with_metadata(
        FIELDS.clone(),
        HashMap::from([(FORMAT.into(), manifest)]),
    ));
    let batch = match snapshot {
        None => RecordBatch::new_empty(schema),
        Some(s) => RecordBatch::try_new(schema, s.service_rows().columns().to_vec())
            .expect("checkpoint and public service fields match"),
    };
    Ok(HeadBundle(batch, fingerprint))
}

fn public_cut(
    commit: CounterCommit,
    window: ServiceCounterWindow,
    columns: Vec<ArrayRef>,
) -> PublishedServiceCounters {
    let metadata = HashMap::from([
        ("metrics_integrator.service_rows.version".into(), "1".into()),
        ("incarnation".into(), commit.incarnation.to_string()),
        ("commit_sequence".into(), commit.sequence.to_string()),
        ("metric_name".into(), window.name.clone()),
        ("unit".into(), window.unit.clone()),
        (
            "start_time_unix_nano".into(),
            window.start_unix_nano.to_string(),
        ),
        ("time_unix_nano".into(), window.end_unix_nano.to_string()),
    ]);
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(FIELDS.clone(), metadata)),
        columns,
    )
    .expect("typed service columns have the same row count");
    PublishedServiceCounters {
        commit,
        window,
        rows: batch,
    }
}

pub(super) fn materialize(
    commit: CounterCommit,
    window: ServiceCounterWindow,
) -> PublishedServiceCounters {
    let rows = &window.services;
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(rows.keys())),
        Arc::new(Int64Array::from_iter(
            rows.values().map(|s| s.value.and_then(|v| v.as_integer())),
        )),
        Arc::new(Float64Array::from_iter(
            rows.values().map(|s| s.value.and_then(|v| v.as_double())),
        )),
        Arc::new(BooleanArray::from_iter(
            rows.values().map(|s| Some(s.uncertain)),
        )),
        Arc::new(UInt32Array::from_iter_values(rows.values().map(|s| {
            u32::try_from(s.unallocated_intervals).expect("bounded observation count")
        }))),
    ];
    public_cut(commit, window, columns)
}

pub(super) fn publish(
    files: ReplayCheckpoint,
    profile: &Profile,
    history: &[Arc<PublishedServiceCounters>],
) -> Result<ReplayCheckpoint, JournalError> {
    let mut segment = OpenSegment::new();
    if history.is_empty() {
        let _ = segment.append(&bundle(profile, None)?)?;
    } else {
        for s in history {
            let _ = segment.append(&bundle(profile, Some(s))?)?;
        }
    }
    files.publish(segment, |reader| {
        let (actual, cuts) = read(reader)?;
        if actual != *profile || cuts != history {
            return Err(JournalError::Invalid(
                "service checkpoint readback mismatch",
            ));
        }
        Ok(())
    })
}

fn services(batch: &RecordBatch) -> Result<BTreeMap<String, ServiceCounterTotal>, JournalError> {
    let keys = batch.column(0).as_string::<i32>();
    let ints = batch.column(1).as_primitive::<Int64Type>();
    let floats = batch.column(2).as_primitive::<Float64Type>();
    let uncertain = batch.column(3).as_boolean();
    let skipped = batch.column(4).as_primitive::<UInt32Type>();
    let mut remaining = MAX_SOURCE_CELLS;
    let mut rows = BTreeMap::new();
    for i in 0..keys.len() {
        let key = keys.value(i);
        if keys.is_null(i)
            || key.is_empty()
            || key.len() > MAX_LABEL
            || (i != 0 && keys.value(i - 1) >= key)
            || uncertain.is_null(i)
            || skipped.is_null(i)
        {
            return Err(JournalError::Invalid(
                "invalid service checkpoint key or coverage",
            ));
        }
        let uncertain = uncertain.value(i);
        let n = skipped.value(i) as usize;
        remaining = remaining.checked_sub(n).ok_or(JournalError::Invalid(
            "invalid service checkpoint interval count",
        ))?;
        if n != 0 && !uncertain {
            return Err(JournalError::Invalid(
                "unallocated interval without uncertainty",
            ));
        }
        let value = match (ints.is_valid(i), floats.is_valid(i)) {
            (true, false) if ints.value(i) >= 0 => Some(Value::Integer(ints.value(i))),
            (false, true) if floats.value(i).is_finite() && floats.value(i) >= 0.0 => {
                Some(Value::Double(floats.value(i)))
            }
            (false, false) if uncertain => None,
            _ => return Err(JournalError::Invalid("invalid service checkpoint subtotal")),
        };
        let _ = rows.insert(
            key.to_owned(),
            ServiceCounterTotal {
                value,
                uncertain,
                unallocated_intervals: n,
            },
        );
    }
    Ok(rows)
}

pub(super) fn read(reader: SegmentReader) -> Result<(Profile, History), JournalError> {
    if !(1..=RETAINED).contains(&reader.bundle_count()) {
        return Err(JournalError::Invalid(
            "invalid service checkpoint history length",
        ));
    }
    let mut profile = None;
    let mut history: History = Vec::new();
    for entry in reader.manifest() {
        if entry.slot_count() != 1 || entry.get_slot(RESULT).is_none() {
            return Err(JournalError::Invalid("invalid service checkpoint slots"));
        }
        let record = reader.read_bundle(entry)?;
        let batch = record
            .payload(RESULT)
            .filter(|b| b.num_rows() <= MAX_SERVICES)
            .ok_or(JournalError::Invalid("invalid service checkpoint tables"))?;
        let schema = batch.schema_ref();
        let json = schema
            .metadata()
            .get(FORMAT)
            .filter(|_| schema.metadata().len() == 1 && schema.fields() == &*FIELDS)
            .ok_or(JournalError::Invalid(
                "incompatible service checkpoint profile",
            ))?;
        let Manifest { profile: p, cut } = serde_json::from_str(json)?;
        if p.name.is_empty()
            || p.name.len() > MAX_LABEL
            || p.unit.len() > MAX_LABEL
            || p.start == 0
            || p.start > i64::MAX as u64
            || p.opening.get() >= MAX_INPUT_RECORDS
            || profile.as_ref().is_some_and(|first| first != &p)
        {
            return Err(JournalError::Invalid("invalid service checkpoint metadata"));
        }
        let p = profile.insert(p);
        let Position::Evaluated(cut) = cut else {
            if reader.bundle_count() != 1 || batch.num_rows() != 0 {
                return Err(JournalError::Invalid("service genesis mixed with results"));
            }
            continue;
        };
        if cut.closing <= p.opening
            || cut.closing.get() > MAX_INPUT_RECORDS
            || cut.end <= p.start
            || cut.end > i64::MAX as u64
            || cut.sequence.get() > cut.closing.get() - p.opening.get()
            || history.last().is_some_and(|prev| {
                prev.commit.sequence.get() + 1 != cut.sequence.get()
                    || prev.window.closing_cut.0 >= cut.closing
                    || prev.window.end_unix_nano >= cut.end
            })
            || reader.bundle_count() == 1 && cut.sequence != NonZeroU64::MIN
        {
            return Err(JournalError::Invalid(
                "discontinuous service checkpoint cuts",
            ));
        }
        history.push(Arc::new(public_cut(
            CounterCommit {
                incarnation: p.incarnation,
                sequence: cut.sequence,
            },
            ServiceCounterWindow {
                name: p.name.clone(),
                unit: p.unit.clone(),
                opening_cut: InputOrdinal(p.opening),
                closing_cut: InputOrdinal(cut.closing),
                start_unix_nano: p.start,
                end_unix_nano: cut.end,
                services: services(batch)?,
            },
            batch.columns().to_vec(),
        )));
    }
    Ok((profile.expect("nonempty head"), history))
}
