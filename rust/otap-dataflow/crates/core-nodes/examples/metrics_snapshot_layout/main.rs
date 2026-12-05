// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Fixed-rule snapshot layout experiment. No production store is opened.

mod query;
mod scrape;
mod store;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
use futures::{Stream, TryStreamExt};
use std::io::{self, Write};
use std::ops::Range;
use std::sync::{Arc, LazyLock, atomic::Ordering};

type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;
const SERIES: usize = 100_000;
const MAX_CHUNK_ROWS: usize = 16_384;
const CHANGED: usize = 65_536;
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

fn expected_value(index: usize, updated: bool) -> i64 {
    index as i64
        + 1
        + if updated && index == CHANGED {
            INCREMENT
        } else {
            0
        }
}

async fn verify(
    rows: impl Stream<Item = Result<RecordBatch>>,
    mut expected: Range<usize>,
    updated: bool,
) -> Result<()> {
    let mut rows = Box::pin(rows);
    while let Some(batch) = rows.try_next().await? {
        let names = batch.column(0).as_string::<i32>();
        let values = batch.column(1).as_primitive::<Int64Type>();
        for (name, value) in names.iter().zip(values.iter()) {
            let i = expected.next().ok_or("duplicate or extra series")?;
            if name != Some(service(i).as_str()) || value != Some(expected_value(i, updated)) {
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
    selected_reads: usize,
    scrape_bytes: usize,
    peak_segment: usize,
    peak_text: usize,
}

async fn experiment(chunk_rows: usize) -> Result<Report> {
    let root = Arc::new(tempfile::tempdir()?);
    #[cfg(unix)]
    {
        use std::{fs, os::unix::fs::PermissionsExt};
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700))?;
    }
    let initial = store::seed(root.path(), chunk_rows).await?;
    let pinned = store::Cut::open(&root)?;
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let old = Arc::new(query::Table::new(pinned.clone()));
    let _ = ctx.register_table("before", old.clone())?;
    let update = store::increment(&pinned, &service(CHANGED), INCREMENT).await?;
    let latest = store::Cut::open(&root)?;
    let new = Arc::new(query::Table::new(latest.clone()));
    let _ = ctx.register_table("after", new.clone())?;
    let ranges = latest.ranges().len();
    if ranges != SERIES.div_ceil(chunk_rows)
        || pinned.ranges().len() != ranges
        || pinned
            .ranges()
            .iter()
            .zip(latest.ranges())
            .filter(|(l, r)| l != r)
            .count()
            != 1
    {
        return Err("a single update should replace exactly one manifest range".into());
    }
    let mut selected_reads = 0;
    for (name, cut, table, updated) in [
        ("before", &pinned, old, false),
        ("after", &latest, new, true),
    ] {
        verify(
            cut.scan(None).map_ok(|(batch, _)| batch),
            0..SERIES,
            updated,
        )
        .await?;
        let frame = ctx.table(name).await?;
        verify(
            frame.clone().execute_stream().await?.map_err(Error::from),
            0..SERIES,
            updated,
        )
        .await?;
        let before = table.reads();
        let selected = frame.filter(col("service").eq(lit(service(CHANGED))))?;
        verify(
            selected.execute_stream().await?.map_err(Error::from),
            CHANGED..CHANGED + 1,
            updated,
        )
        .await?;
        selected_reads = table.reads() - before;
        if selected_reads != 1 {
            return Err(format!("point lookup opened {selected_reads} ranges").into());
        }
    }
    let (actual, scrape_bytes, usage) = scrape::get(&root).await?;
    let mut expected = blake3::Hasher::new();
    let _ = expected.update(b"# TYPE requests_total counter\n");
    for i in 0..SERIES {
        writeln!(
            expected,
            "requests_total{{service=\"svc-{i:06}\"}} {} {}",
            expected_value(i, true),
            (EPOCH_NS + 2 * MINUTE_NS) / 1_000_000
        )?;
    }
    if actual != expected.finalize() {
        return Err("HTTP body differs from the 100,000 expected samples".into());
    }
    Ok(Report {
        initial,
        update,
        ranges,
        selected_reads,
        scrape_bytes,
        peak_segment: usage.peak_segment.load(Ordering::Relaxed),
        peak_text: usage.peak_text.load(Ordering::Relaxed),
    })
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    for chunk_rows in [1024, 4096, MAX_CHUNK_ROWS] {
        let r = experiment(chunk_rows).await?;
        writeln!(
            io::stdout().lock(),
            "series={SERIES} chunk_rows={chunk_rows} ranges={} lookup_ranges={}\ninitial_segment_bytes={} initial_head_bytes={}\nupdate_segment_bytes={} update_head_bytes={}\nscrape_bytes={} largest_scrape_mapping_bytes={} peak_live_text_capacity_bytes={}",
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
    Ok(())
}

/// Scenario: A 100,000-series snapshot is pinned before updating series 65,536, queried by two readers, and scraped over HTTP.
/// Guarantees: Both cuts match the independent row oracle; one rewrite is smaller than the full dataset and serving needs less text storage than the complete response.
#[cfg(test)]
#[tokio::test]
async fn large_snapshot_preserves_both_cuts() -> Result<()> {
    let r = experiment(4096).await?;
    assert!(r.update.data + r.update.head < r.initial.data);
    assert!(r.peak_text > 0 && r.peak_text < r.scrape_bytes);
    Ok(())
}
