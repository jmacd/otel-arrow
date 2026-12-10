// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Reachability study for file-backed cuts in the private layout fixture.

use super::{Cut, Layer, MAX_PACK_WIDTH, Result, SLOT, increment_packed, seed, stage_file};
use crate::{INCREMENT, SERIES, private_root, service, verify_values};
use futures::TryStreamExt;
use otel_arrow_dfe_quiver::segment::SegmentReader;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};
use tempfile::TempDir;

const ROWS: usize = 4096;
type References = BTreeMap<String, BTreeSet<usize>>;

fn references<const N: usize>(cuts: [&Cut; N]) -> References {
    let mut refs = References::new();
    for cut in cuts {
        for r in cut.ranges() {
            for layer in r.newest_first() {
                let bundle = match layer {
                    Layer::Separate(_) => 0,
                    Layer::Packed { bundle, .. } => bundle,
                };
                let _ = refs
                    .entry(layer.filename(r.slot))
                    .or_default()
                    .insert(bundle);
            }
        }
    }
    refs
}

#[derive(Default)]
struct Footprint {
    file_bytes: u64,
    live_bundles: usize,
    dead_bundles: usize,
    partial_files: usize,
    live_only_bytes: u64,
}

async fn footprint(root: &TempDir, refs: &References) -> Result<Footprint> {
    let mut f = Footprint::default();
    for (name, indices) in refs {
        let reader = SegmentReader::open_mmap(root.path().join(name))?;
        let n = reader.bundle_count();
        if indices.last().is_none_or(|&i| i >= n) {
            return Err(format!("invalid retained bundle in {name}").into());
        }
        let bytes = reader.file_size() as u64;
        f.file_bytes += bytes;
        f.live_bundles += indices.len();
        f.dead_bundles += n - indices.len();
        if indices.len() == n {
            f.live_only_bytes += bytes;
            continue;
        }
        // A pack has shared IPC metadata. Measure a like-for-like replacement
        // instead of attributing an equal fraction of the file to each bundle.
        let mut batches = Vec::with_capacity(indices.len());
        for &i in indices {
            let batch = reader
                .read_bundle(&reader.manifest()[i])?
                .into_payloads()
                .remove(&SLOT)
                .ok_or("missing requests table")?;
            batches.push(batch);
        }
        let scratch = stage_file(root.path(), 0, name.clone(), batches).await?;
        f.live_only_bytes += scratch.bytes;
        f.partial_files += 1;
        // The temporary replacement is never installed or referenced by a cut.
    }
    Ok(f)
}

fn check_inventory(root: &TempDir, files: usize, bytes: u64) -> Result<()> {
    let mut actual = (0, 0);
    for entry in std::fs::read_dir(root.path())? {
        let entry = entry?;
        if entry.path().extension().is_some_and(|ext| ext == "qseg") {
            actual.0 += 1;
            actual.1 += entry.metadata()?.len();
        }
    }
    if actual != (files, bytes) {
        return Err(format!(
            "directory contains {actual:?} (files, bytes), expected ({files}, {bytes})"
        )
        .into());
    }
    Ok(())
}

async fn update(cut: &Cut, width: usize, select: impl Fn(usize) -> bool) -> Result<Cut> {
    let changes = (0..cut.ranges().len())
        .filter(|&slot| select(slot))
        .map(|slot| (service(slot * ROWS), INCREMENT))
        .collect();
    let _ = increment_packed(cut, &changes, 1, width).await?;
    Cut::open(&cut.root)
}

async fn verify_cut(cut: &Cut, seq: u64) -> Result<()> {
    if cut.manifest.sequence != seq {
        return Err("wrong cut in retention fixture".into());
    }
    verify_values(cut.scan(None).map_ok(|(b, _)| b), 0..SERIES, |i| {
        let increments = if !i.is_multiple_of(ROWS) {
            0
        } else if (i / ROWS).is_multiple_of(4) {
            1 + seq.saturating_sub(4)
        } else {
            1 + (seq - 2).min(2)
        };
        i as i64 + 1 + increments as i64 * INCREMENT
    })
    .await
}

struct Comparison {
    recent: Footprint,
    pinned: Footprint,
}

async fn compare(previous: &Cut, head: &Cut, pin: &Cut) -> Result<Comparison> {
    let recent = footprint(&head.root, &references([previous, head])).await?;
    let refs = references([previous, head, pin]);
    let pinned = footprint(&head.root, &refs).await?;
    // This schedule leaves every installed file reachable until the pin drops.
    check_inventory(&head.root, refs.len(), pinned.file_bytes)?;
    Ok(Comparison { recent, pinned })
}

async fn experiment(width: usize) -> Result<[Comparison; 2]> {
    let root = private_root()?;
    let _ = seed(root.path(), ROWS).await?;
    let pin = update(&Cut::open(&root)?, width, |_| true).await?;
    let hot = |slot: usize| !slot.is_multiple_of(4);
    let third = update(&pin, width, hot).await?;
    let fourth = update(&third, width, hot).await?;
    let partial = compare(&third, &fourth, &pin).await?;
    drop(third);
    let fifth = update(&fourth, width, |s| !hot(s)).await?;
    drop(fourth);
    let sixth = update(&fifth, width, |s| !hot(s)).await?;
    let compacted = compare(&fifth, &sixth, &pin).await?;
    verify_cut(&pin, 2).await?;

    let protected = references([&fifth, &sixth]);
    let old = references([&pin]);
    drop(pin);
    for file in old.keys().filter(|f| !protected.contains_key(*f)) {
        std::fs::remove_file(root.path().join(file))?;
    }
    check_inventory(&root, protected.len(), compacted.recent.file_bytes)?;
    verify_cut(&fifth, 5).await?;
    verify_cut(&Cut::open(&root)?, 6).await?;
    Ok([partial, compacted])
}

pub(in super::super) async fn run() -> Result<()> {
    for width in [1, 4, 8, MAX_PACK_WIDTH] {
        for (head, c) in [4, 6].into_iter().zip(experiment(width).await?) {
            let extra = c.pinned.file_bytes - c.recent.file_bytes;
            for (roots, f) in [("history", c.recent), ("history+pin", c.pinned)] {
                writeln!(
                    io::stdout().lock(),
                    "width={width} head={head} roots={roots} retained_file_bytes={} live_only_bytes={} live_bundles={} stranded_bundles={} partial_files={} pin_only_file_bytes={extra}",
                    f.file_bytes,
                    f.live_only_bytes,
                    f.live_bundles,
                    f.dead_bundles,
                    f.partial_files
                )?;
            }
        }
    }
    Ok(())
}

/// Scenario: A reader pins the first patches while eighteen ranges compact before their seven neighbors in four-range stripes.
/// Guarantees: Recent history strands eighteen bundles in six packs, overlapping pins count a file only once, and releasing the pin after compaction preserves both retained cuts.
#[cfg(test)]
#[tokio::test]
async fn staggered_compaction_separates_stranding_from_pin_cost() -> Result<()> {
    let [partial, compacted] = experiment(4).await?;
    assert_eq!(
        (
            partial.recent.live_bundles,
            partial.recent.dead_bundles,
            partial.recent.partial_files
        ),
        (50, 18, 6)
    );
    assert!(partial.recent.live_only_bytes < partial.recent.file_bytes);
    assert_eq!(
        (partial.pinned.live_bundles, partial.pinned.dead_bundles),
        (86, 0)
    );
    assert_eq!(
        (compacted.recent.live_bundles, compacted.pinned.live_bundles),
        (50, 100)
    );
    assert_eq!(
        compacted.recent.file_bytes,
        compacted.recent.live_only_bytes
    );
    assert!(compacted.pinned.file_bytes > compacted.recent.file_bytes);
    Ok(())
}
