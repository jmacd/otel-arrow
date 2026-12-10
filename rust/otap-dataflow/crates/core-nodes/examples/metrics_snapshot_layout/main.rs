// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Fixed-rule snapshot layout experiment. No production store is opened.

mod overlays;
mod query;
mod scrape;
mod store;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
use futures::{Stream, TryStreamExt};
use std::collections::BTreeSet;
use std::io::{self, Write};
use std::ops::Range;
use std::sync::{Arc, LazyLock, atomic::Ordering};

type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;
const SERIES: usize = 100_000;
const MAX_CHUNK_ROWS: usize = 16_384;
const CHANGED: usize = 65_536;
const BATCH_KEYS: usize = 64;
const INCREMENT: i64 = 7;
const MINUTE_NS: u64 = 60_000_000_000;
const EPOCH_NS: u64 = MINUTE_NS;

fn schema() -> SchemaRef {
    static SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
        Arc::new(Schema::new(vec![
            Field::new("service", DataType::Utf8, false),
            Field::new("cumulative_requests", DataType::Int64, false),
        ]))
    });
    SCHEMA.clone()
}

fn service(index: usize) -> String {
    format!("svc-{index:06}")
}

#[derive(Debug, Clone, Copy)]
enum Workload {
    Single,
    Clustered,
    Dispersed,
}

impl Workload {
    fn indices(self) -> Vec<usize> {
        match self {
            Self::Single => vec![CHANGED],
            Self::Clustered => (CHANGED..CHANGED + BATCH_KEYS).collect(),
            Self::Dispersed => (0..BATCH_KEYS)
                .map(|i| i * (SERIES - 1) / (BATCH_KEYS - 1))
                .collect(),
        }
    }
}

fn expected_value(index: usize, changed: &[usize]) -> i64 {
    index as i64
        + 1
        + if changed.binary_search(&index).is_ok() {
            INCREMENT
        } else {
            0
        }
}

async fn verify(
    rows: impl Stream<Item = Result<RecordBatch>>,
    expected: Range<usize>,
    changed: &[usize],
) -> Result<()> {
    verify_values(rows, expected, |i| expected_value(i, changed)).await
}

async fn verify_values(
    rows: impl Stream<Item = Result<RecordBatch>>,
    mut expected: Range<usize>,
    value_at: impl Fn(usize) -> i64,
) -> Result<()> {
    let mut rows = Box::pin(rows);
    while let Some(batch) = rows.try_next().await? {
        let names = batch.column(0).as_string::<i32>();
        let values = batch.column(1).as_primitive::<Int64Type>();
        for (name, value) in names.iter().zip(values.iter()) {
            let i = expected.next().ok_or("duplicate or extra series")?;
            if name != Some(service(i).as_str()) || value != Some(value_at(i)) {
                return Err(
                    format!("wrong service or value at position {i}: {name:?} {value:?}").into(),
                );
            }
        }
    }
    if !expected.is_empty() {
        return Err("missing series".into());
    }
    Ok(())
}

struct Report {
    initial: store::Written,
    update: store::Written,
    ranges: usize,
    updated_ranges: usize,
    updated_series: usize,
    selected_reads: usize,
    scrape_bytes: usize,
    peak_segment: usize,
    peak_text: usize,
}

fn private_root() -> Result<Arc<tempfile::TempDir>> {
    let root = Arc::new(tempfile::tempdir()?);
    #[cfg(unix)]
    {
        use std::{fs, os::unix::fs::PermissionsExt};
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700))?;
    }
    Ok(root)
}

async fn experiment(chunk_rows: usize, workload: Workload) -> Result<Report> {
    let root = private_root()?;
    let initial = store::seed(root.path(), chunk_rows).await?;
    let pinned = store::Cut::open(&root)?;
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let old = Arc::new(query::Table::new(pinned.clone()));
    let _ = ctx.register_table("before", old.clone())?;
    let indices = workload.indices();
    let changes = indices.iter().map(|&i| (service(i), INCREMENT)).collect();
    let update = store::increment(&pinned, &changes).await?;
    let latest = store::Cut::open(&root)?;
    let new = Arc::new(query::Table::new(latest.clone()));
    let _ = ctx.register_table("after", new.clone())?;
    let ranges = latest.ranges().len();
    let replaced: BTreeSet<_> = pinned
        .ranges()
        .iter()
        .zip(latest.ranges())
        .enumerate()
        .filter_map(|(slot, (old, new))| (old != new).then_some(slot))
        .collect();
    if ranges != SERIES.div_ceil(chunk_rows)
        || pinned.ranges().len() != ranges
        || replaced != indices.iter().map(|i| i / chunk_rows).collect()
    {
        return Err("the new manifest should replace exactly the ranges containing changes".into());
    }
    let probe = indices[indices.len() / 2];
    let mut selected_reads = 0;
    for (name, cut, table, changed) in [
        ("before", &pinned, old, &[][..]),
        ("after", &latest, new, indices.as_slice()),
    ] {
        verify(
            cut.scan(None).map_ok(|(batch, _)| batch),
            0..SERIES,
            changed,
        )
        .await?;
        let frame = ctx.table(name).await?;
        verify(
            frame.clone().execute_stream().await?.map_err(Error::from),
            0..SERIES,
            changed,
        )
        .await?;
        let before = table.reads();
        let selected = frame.filter(col("service").eq(lit(service(probe))))?;
        verify(
            selected.execute_stream().await?.map_err(Error::from),
            probe..probe + 1,
            changed,
        )
        .await?;
        selected_reads = table.reads().files - before.files;
        if selected_reads != 1 {
            return Err(format!("point lookup opened {selected_reads} ranges").into());
        }
    }
    let (actual, scrape_bytes, usage) = scrape::get(&root).await?;
    let expected = scrape_hash(
        (EPOCH_NS + 2 * MINUTE_NS) / 1_000_000,
        (0..SERIES).map(|i| expected_value(i, &indices)),
    )?;
    if actual != expected {
        return Err("HTTP body differs from the 100,000 expected samples".into());
    }
    let peak_segment = usage.reads.lock().largest;
    Ok(Report {
        initial,
        update,
        ranges,
        updated_ranges: replaced.len(),
        updated_series: indices.len(),
        selected_reads,
        scrape_bytes,
        peak_segment,
        peak_text: usage.peak_text.load(Ordering::Relaxed),
    })
}

fn scrape_hash(boundary_ms: u64, values: impl Iterator<Item = i64>) -> Result<blake3::Hash> {
    let mut expected = blake3::Hasher::new();
    let _ = expected.update(b"# TYPE requests_total counter\n");
    for (i, value) in values.enumerate() {
        writeln!(
            expected,
            "requests_total{{service=\"svc-{i:06}\"}} {value} {boundary_ms}"
        )?;
    }
    Ok(expected.finalize())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    if let Some(mode) = args.next() {
        if args.next().is_none() {
            match mode.as_str() {
                "--overlays" => return overlays::run(false).await,
                "--packing" => return overlays::run(true).await,
                "--retention" => return store::retention::run().await,
                _ => {}
            }
        }
        return Err("expected no arguments, --overlays, --packing, or --retention".into());
    }
    for chunk_rows in [1024, 4096, MAX_CHUNK_ROWS] {
        for workload in [Workload::Single, Workload::Clustered, Workload::Dispersed] {
            let r = experiment(chunk_rows, workload).await?;
            writeln!(
                io::stdout().lock(),
                "series={SERIES} chunk_rows={chunk_rows} workload={workload:?} updated_series={} updated_ranges={} ranges={} lookup_ranges={}\ninitial_segment_bytes={} initial_head_bytes={}\nupdate_segment_bytes={} update_head_bytes={}\nscrape_bytes={} largest_scrape_mapping_bytes={} peak_live_text_capacity_bytes={}",
                r.updated_series,
                r.updated_ranges,
                r.ranges,
                r.selected_reads,
                r.initial.data,
                r.initial.head,
                r.update.data,
                r.update.head,
                r.scrape_bytes,
                r.peak_segment,
                r.peak_text
            )?;
        }
    }
    Ok(())
}

/// Scenario: Two equal-size commits to independent 100,000-series snapshots change adjacent or evenly spaced services.
/// Guarantees: Both pinned cuts match the row and scrape oracles; adjacent changes reuse all but one range, whereas dispersed changes rewrite every range at this layout.
#[cfg(test)]
#[tokio::test]
async fn large_snapshot_preserves_both_cuts() -> Result<()> {
    let cluster = experiment(4096, Workload::Clustered).await?;
    let dispersed = experiment(4096, Workload::Dispersed).await?;
    assert_eq!(cluster.updated_ranges, 1);
    assert_eq!(dispersed.updated_ranges, dispersed.ranges);
    assert!(cluster.update.data + cluster.update.head < dispersed.update.data);
    assert!(cluster.peak_text > 0 && cluster.peak_text < cluster.scrape_bytes);
    Ok(())
}
