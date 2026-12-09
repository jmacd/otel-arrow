// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use arrow::array::{
    Array, AsArray, Int64Builder, ListBuilder, RecordBatch, StringBuilder, UInt8Builder,
};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, UInt8Type};
use std::sync::LazyLock;

// One private row per active writer/service. Aligned list columns avoid
// repeating label bytes for every revision. A null delta is explicit absence.
static SCHEMA: LazyLock<Arc<Schema>> = LazyLock::new(|| {
    Arc::new(Schema::new(vec![
        Field::new("writer", DataType::Utf8, false),
        Field::new("service", DataType::Utf8, false),
        Field::new("expected_from", DataType::UInt8, false),
        Field::new("minutes", DataType::new_list(DataType::UInt8, true), false),
        Field::new(
            "revisions",
            DataType::new_list(DataType::Int64, true),
            false,
        ),
        Field::new("deltas", DataType::new_list(DataType::Int64, true), false),
    ]))
});

impl RegionalState {
    pub fn to_batch(&self) -> RecordBatch {
        let (mut writers, mut services) = (StringBuilder::new(), StringBuilder::new());
        let mut first = UInt8Builder::new();
        let mut slots = ListBuilder::new(UInt8Builder::new());
        let mut revs = ListBuilder::new(Int64Builder::new());
        let mut deltas = ListBuilder::new(Int64Builder::new());
        for ((writer, service), s) in &self.series {
            writers.append_value(writer);
            services.append_value(service);
            first.append_value(s.first);
            for (&(slot, rev), &delta) in &s.changes {
                slots.values().append_value(slot);
                revs.values().append_value(rev);
                deltas.values().append_option(delta);
            }
            slots.append(true);
            revs.append(true);
            deltas.append(true);
        }
        RecordBatch::try_new(
            SCHEMA.clone(),
            vec![
                Arc::new(writers.finish()),
                Arc::new(services.finish()),
                Arc::new(first.finish()),
                Arc::new(slots.finish()),
                Arc::new(revs.finish()),
                Arc::new(deltas.finish()),
            ],
        )
        .expect("regional ledger columns follow the fixed schema")
    }

    pub fn from_batch(b: &RecordBatch) -> Result<Self, JournalError> {
        if b.schema_ref() != &*SCHEMA
            || b.num_rows() > MAX_SERIES
            || b.columns().iter().any(|c| c.null_count() != 0)
        {
            return Err(JournalError::Invalid(
                "invalid regional ledger schema or size",
            ));
        }
        let writers = b.column(0).as_string::<i32>();
        let services = b.column(1).as_string::<i32>();
        let first = b.column(2).as_primitive::<UInt8Type>();
        let slots = b.column(3).as_list::<i32>();
        let revs = b.column(4).as_list::<i32>();
        let deltas = b.column(5).as_list::<i32>();
        let mut ledger = Self::default();
        for i in 0..b.num_rows() {
            let writer = writers.value(i);
            super::super::checkpoint::check_spatial_id(writer)?;
            let key = (
                writer.to_owned(),
                text(services.value(i).as_bytes(), MAX_LABEL)?,
            );
            let f = first.value(i);
            let (slots, revs, deltas) = (slots.value(i), revs.value(i), deltas.value(i));
            if f >= SLOTS
                || slots.len() != revs.len()
                || slots.len() != deltas.len()
                || slots.null_count() != 0
                || revs.null_count() != 0
                || slots.len() > MAX_SOURCE_CELLS - ledger.revisions
                || ledger
                    .series
                    .last_key_value()
                    .is_some_and(|(k, _)| *k >= key)
            {
                return Err(JournalError::Invalid("invalid regional series row"));
            }
            let mut s = Series {
                first: f,
                changes: BTreeMap::new(),
            };
            for ((slot, rev), delta) in slots
                .as_primitive::<UInt8Type>()
                .values()
                .iter()
                .zip(revs.as_primitive::<Int64Type>().values())
                .zip(deltas.as_primitive::<Int64Type>().iter())
            {
                let id = (*slot, *rev);
                if !(f..SLOTS).contains(slot)
                    || *rev < 0
                    || delta.is_some_and(|n| n < 0)
                    || s.changes
                        .last_key_value()
                        .is_some_and(|(last, _)| *last >= id)
                {
                    return Err(JournalError::Invalid("invalid regional revision evidence"));
                }
                let _ = s.changes.insert(id, delta);
            }
            if f != 0 && s.changes.first_key_value().map(|(k, _)| k.0) != Some(f) {
                return Err(JournalError::Invalid("invalid first expected minute"));
            }
            ledger.revisions += s.changes.len();
            let _ = ledger.series.insert(key, s);
        }
        Ok(ledger)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Scenario: A persisted series with two corrections has a truncated or repeated revision ID in its private list column.
    /// Guarantees: Loading rejects unmatched list lengths and ambiguous identities instead of silently zipping or collapsing the observations.
    #[test]
    fn refuses_inconsistent_revision_lists() {
        let mut state = RegionalState::default();
        for (r, n) in [(7, 3), (10, 4)] {
            state
                .add(("west".into(), "api".into()), 0, r, Some(n))
                .unwrap();
        }
        let b = state.to_batch();
        for revisions in [vec![7], vec![7, 7]] {
            let mut list = ListBuilder::new(Int64Builder::new());
            list.values().append_slice(&revisions);
            list.append(true);
            let mut columns = b.columns().to_vec();
            columns[4] = Arc::new(list.finish());
            let damaged = RecordBatch::try_new(b.schema(), columns).unwrap();
            assert!(RegionalState::from_batch(&damaged).is_err());
        }
    }
}
