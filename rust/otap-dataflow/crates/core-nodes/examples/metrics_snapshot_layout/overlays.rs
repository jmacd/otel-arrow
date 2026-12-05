// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{
    BATCH_KEYS, EPOCH_NS, INCREMENT, MINUTE_NS, Result, SERIES, Workload, private_root,
    query::Table,
    scrape, scrape_hash, service,
    store::{self, Cut, Reads},
    verify_values,
};
use datafusion::prelude::{SessionConfig, SessionContext, col, lit};
use futures::TryStreamExt;
use std::{
    collections::BTreeMap,
    io::{self, Write},
    sync::Arc,
};

const ROUNDS: usize = 8;
const ROWS_PER_RANGE: usize = 4096;

#[derive(Default)]
struct Costs {
    written: u64,
    max_write: u64,
    bases: usize,
    patches: usize,
    writer: Reads,
    hot: Reads,
    cold: Reads,
    scrape: Reads,
}

async fn probe(ctx: &SessionContext, cut: &Cut, key: usize, oracle: &[i64]) -> Result<Reads> {
    let table = Arc::new(Table::new(cut.clone()));
    let frame = ctx
        .read_table(table.clone())?
        .filter(col("service").eq(lit(service(key))))?;
    verify_values(
        frame.execute_stream().await?.map_err(super::Error::from),
        key..key + 1,
        |i| oracle[i],
    )
    .await?;
    Ok(table.reads())
}

async fn compare(depth: usize, workload: Workload) -> Result<Costs> {
    let root = private_root()?;
    let _ = store::seed(root.path(), ROWS_PER_RANGE).await?;
    let mut cut = Cut::open(&root)?;
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let keys = workload.indices();
    let hot = keys[keys.len() / 2];
    let cold = hot ^ 256;
    let mut oracle: Vec<_> = (1..=SERIES as i64).collect();
    let mut pinned = None;
    let mut cost = Costs::default();
    for round in 1..=ROUNDS {
        let mut changes = BTreeMap::new();
        for &i in &keys {
            // Alternate neighboring sets inside the same ranges. Keep one
            // series hot and use a never-updated neighbor for the cold probe.
            let alternate = i ^ 64;
            let key = if round % 2 == 0 && i != hot && alternate < SERIES {
                alternate
            } else {
                i
            };
            if key == cold || changes.insert(service(key), INCREMENT).is_some() {
                return Err("invalid overlay study workload".into());
            }
            oracle[key] += INCREMENT;
        }
        let written = store::increment_with_depth(&cut, &changes, depth).await?;
        cost.writer += written.reads;
        cost.bases += written.bases;
        cost.patches += written.patches;
        let bytes = written.data + written.head;
        cost.written += bytes;
        cost.max_write = cost.max_write.max(bytes);
        cut = Cut::open(&root)?;
        if cut.max_depth() != round % (depth + 1) {
            return Err("published overlay depth disagrees with compaction policy".into());
        }
        if round == 1 {
            pinned = Some((cut.clone(), oracle.clone()));
        }

        cost.hot += probe(&ctx, &cut, hot, &oracle).await?;
        cost.cold += probe(&ctx, &cut, cold, &oracle).await?;
        let (body, _, usage) = scrape::get(&root).await?;
        let boundary = (EPOCH_NS + (1 + round as u64) * MINUTE_NS) / 1_000_000;
        if body != scrape_hash(boundary, oracle.iter().copied())? {
            return Err(
                format!("wrong scrape for {workload:?}, depth {depth}, round {round}").into(),
            );
        }
        cost.scrape += *usage.reads.lock();
    }

    // At the last publication every tested policy has completed a full cycle.
    // An old reader must still see its original base and replacements.
    let (first, original) = pinned.ok_or("no pinned snapshot")?;
    verify_values(first.scan(None).map_ok(|(b, _)| b), 0..SERIES, |i| {
        original[i]
    })
    .await?;
    let frame = ctx.read_table(Arc::new(Table::new(first)))?;
    verify_values(
        frame.execute_stream().await?.map_err(super::Error::from),
        0..SERIES,
        |i| original[i],
    )
    .await?;
    Ok(cost)
}

pub(super) async fn run() -> Result<()> {
    for workload in [Workload::Clustered, Workload::Dispersed] {
        for depth in [0, 1, 3, store::MAX_OVERLAYS] {
            let c = compare(depth, workload).await?;
            writeln!(
                io::stdout().lock(),
                "workload={workload:?} rounds={ROUNDS} chunk_rows={ROWS_PER_RANGE} updates_per_round={BATCH_KEYS} max_overlays={depth} bases={} patches={} write_bytes={} max_commit_bytes={}\nwriter_reads={}/{} hot_lookup_reads={}/{} cold_lookup_reads={}/{} scrape_reads={}/{} (files/bytes, totals)",
                c.bases,
                c.patches,
                c.written,
                c.max_write,
                c.writer.files,
                c.writer.bytes,
                c.hot.files,
                c.hot.bytes,
                c.cold.files,
                c.cold.bytes,
                c.scrape.files,
                c.scrape.bytes
            )?;
        }
    }
    Ok(())
}
