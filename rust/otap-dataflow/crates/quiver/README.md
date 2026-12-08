# Quiver (Experimental) - Arrow-Based Persistence for OTAP Dataflow

This crate is currently pre-1.0. Its public API may evolve between minor
releases.

Quiver is a standalone, embeddable Arrow-based segment store packaged as a
reusable Rust crate. It provides durable buffering with crash recovery for
telemetry pipelines. See `ARCHITECTURE.md` for design details.

## Features

- **Write-Ahead Log (WAL)**: Crash recovery with configurable flush policies
- **Segment Storage**: Immutable Arrow IPC files with optional memory-mapped reads
- **Multi-Subscriber**: Independent consumers with at-least-once delivery
- **Progress Tracking**: Persistent progress files for subscriber state
- **Replay Bookmark**: Optional single-owner retention of finalized segments
- **Automatic Cleanup**: Delete segments after all subscribers complete

## Status

**Experimental** - This crate is under active development and the API may change.
Not yet suitable for production use.

## Quick Start

```bash
cd rust/otap-dataflow
cargo test -p otel-arrow-dfe-quiver      # unit tests + doc tests
cargo bench -p otel-arrow-dfe-quiver     # Criterion benchmarks
```

## Usage

```rust,no_run
use otel_arrow_dfe_quiver::{QuiverEngine, QuiverConfig, DiskBudget, RetentionPolicy, SubscriberId, CancellationToken};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Use a durable filesystem path, not /tmp (which may be tmpfs)
    let data_dir = PathBuf::from("/var/lib/quiver/data");
    let config = QuiverConfig::default().with_data_dir(&data_dir);

    // Configure disk budget (10 GB cap with backpressure).
    // for_config() reads segment/WAL sizes from the config and validates
    // that hard_cap >= wal_max + 2 * segment_target.
    let budget = Arc::new(DiskBudget::for_config(
        10 * 1024 * 1024 * 1024,  // 10 GB hard cap
        &config,
        RetentionPolicy::Backpressure,
    )?);
    let engine = QuiverEngine::open(config, budget).await?;

    // Register a subscriber
    let sub_id = SubscriberId::new("my-exporter")?;
    engine.register_subscriber(sub_id.clone())?;
    engine.activate_subscriber(&sub_id)?;

    // Create a cancellation token for graceful shutdown
    let shutdown = CancellationToken::new();

    // Ingest data (bundles from upstream)
    // engine.ingest(&bundle).await?;

    // Consume bundles with timeout and cancellation support
    loop {
        match engine.next_bundle(&sub_id, Some(Duration::from_secs(5)), Some(&shutdown)).await {
            Ok(Some(handle)) => {
                // Process the bundle...
                handle.ack();  // Acknowledge successful processing
            }
            Ok(None) => continue,  // Timeout, check shutdown condition
            Err(e) if e.is_cancelled() => break,  // Graceful shutdown
            Err(e) => return Err(e.into()),
        }
    }

    // Periodic maintenance
    engine.maintain().await?;

    Ok(())
}
```

### Handling Backpressure

When the disk budget is exhausted, `ingest()` returns `QuiverError::StorageAtCapacity`.
The embedding layer should handle this by slowing ingestion:

```rust,no_run
use otel_arrow_dfe_quiver::QuiverError;

match engine.ingest(&bundle).await {
    Ok(()) => { /* success */ }
    Err(e) if e.is_at_capacity() => {
        // Backpressure: wait for subscribers to catch up and segments to be cleaned
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        engine.maintain().await?;  // Try to clean up completed segments
        // Retry ingestion...
    }
    Err(e) => return Err(e),  // Other errors are fatal
}
```

### Retain finalized segments for replay

On Unix, an embedder can create a **new store** with one named replay
bookmark in `Wal` or `SegmentOnly` mode. Use a trusted local filesystem with
directory locks, atomic rename, and file and directory fsync.
The parent of the data directory
must already exist. Persist the owner's name and a unique store incarnation
outside Quiver. Create once; on restart use `resume_replay_bookmark` with the
same identity and durability mode. Creation refuses to replace an existing
directory. Ordinary open cannot silently opt a bookmarked store out of
protection.

The Unix writer locks the `quiver.replay` directory and uses that same
descriptor to read `bookmark`, create `bookmark.tmp` exclusively, rename
it over the head and sync the directory. Both files must be regular files
with a single hard link. A stale regular temporary from an interrupted
write is left in place during recovery. The next publication removes that
specific file and creates a fresh one; it never truncates or promotes the
old temporary. A replaced store, registry or head detected during an update
requires reopen. Raw segments are also discovered and created relative to a
held `segments` directory. Standard reads and memory maps use the verified
file, not a second lookup. Only singly linked regular segment files qualify;
an aliased required segment or speculative tail stops recovery before WAL
repair. The raw store still starts from a trusted path. Existing segment,
bookmark and WAL formats are unchanged.

A replay store keeps one open descriptor per loaded segment or pending
unlink; provision the process file-descriptor limit for the retained
segment count plus headroom for WAL, staging and recovery. Cleanup checks
the inode it selected and syncs the directory
before crediting reclaimed bytes. If a released file is renamed away or
replaced, a retry leaves the replacement alone and keeps the original
charge. Ordinary stores retain their existing path-based cleanup behavior.

For an owner-only journal, select create or resume, then call
`with_owner_directory(parent_fd, child)`. The parent must already be a
provisioned, effective-UID-owned 0700 directory. The store is exactly one
child beneath that descriptor, even if the parent's pathname changes.
The child and its subdirectories must also be private. Opening this profile
rejects unexpected root entries (including delivery progress), linked
artifacts, and group- or world-writable files. It does not enroll delivery
subscribers or probe a diagnostic pathname. The ordinary path-based API
continues to support subscribers.

In bookmarked WAL mode the writer pins the `wal` directory, its active
`quiver.wal` file, and the canonical `quiver.wal.N` rotations. The WAL files
must be singly linked regular files. Allow an extra read descriptor per
rotation and active file during recovery. Recovery verifies the required
frames before repairing a missing active header or trimming speculative
bytes. Rotation checks that its destination is absent, and purge checks
the original inode and syncs the directory before releasing its bytes.
If the store retains more rotations than `max_rotated_files`, reopen with
a sufficient limit so normal reclamation can run. A segment-only bookmark
does not create, recover or clean up any WAL, including an unused one from
an older run.

```rust,ignore
let config = QuiverConfig::builder()
    .data_dir(data_dir)
    .durability(DurabilityMode::Wal)
    .build()?;
let engine = QuiverEngine::builder(config.clone())
    .create_replay_bookmark("integrator", store_incarnation)
    .build().await?;
// After shutdown, drop all handles to this store before resuming.
drop(engine);
let engine = QuiverEngine::builder(config)
    .resume_replay_bookmark("integrator", store_incarnation)
    .build().await?;
```

`replay_keep_from()` reports the first protected segment (initially zero).
Use `SegmentProvider::read_bundle` on `engine.segment_store()` to read or
reread by `BundleRef`; dropping the returned batch does not release the pin.
Only after checkpointing recovery elsewhere should the owner call
`advance_replay_bookmark(first_still_needed).await`. It can advance up to the
exclusive finalized end, including when every earlier segment has been ACKed.
Age expiry and `DropOldest` can reclaim below the floor; when only protected
data remains, intake applies backpressure. Treat any failed durable update
as a reason to reopen before writing again.

For an owner with a separate durable checkpoint, use `build_with_replay_check`
on the resume builder. Its blocking callback runs under the namespace lock,
before WAL repair or expiry, and receives the protected segment range. Reject
a bookmark ahead of the checkpoint's required floor or a checkpoint beyond
the finalized end. On success the builder returns the engine and the state
from the callback. `replay_finalized_end()` remains an absolute position even
when cleanup has removed every segment. A deferred unlink in a bookmarked
store continues to count against its budget until the file is gone.

For a checkpoint stored as one Quiver segment, use `create_replay_checkpoint`
when provisioning and `build_with_replay_owner` when reopening. The latter's
callback can open the same `<name>_checkpoints/head.qseg` before WAL repair.
Read and validate the head, check its raw dependencies, then call
`finish_recovery` to discard only the staging file observed at open. Run
these file operations on a blocking worker. `publish` verifies the synced
staging file with the owner's callback, enforces the byte limit on both write
and readback, and returns the publishing handle only after the atomic rename
and directory sync. The handle keeps the raw store locked until dropped.

A head can instead name immutable companion segments. Set the same
`with_object_slots` count and per-file byte limit on create and resume.
`write_object` returns a slot only after file and directory sync. Store the
slot **and a content identity** in the head: a slot number alone can be
reused. Use `publish_with_objects` to verify every reference during head
readback. Only after publication, or after validating the whole recovered
head and its raw dependencies, call `retain_objects` with the union of
slots needed by all retained cuts. Readers holding the buffers returned by
`read_object` do not need to keep an obsolete file or the writer lock.

In `SegmentOnly` mode only successfully finalized segments are durable. In a
bookmarked `Wal` store, `ingest` synchronizes one bundle and durably records
its accepted byte end before returning success. If several bundles are ready,
call `engine.ingest_group(&bundles).await` to share **one WAL data sync and
one atomic acceptance update**. Each bundle keeps its own sequence, checksum,
and replay order; neither the WAL nor the bookmark format changes. The
receipt is the group's absolute `[start, end)` byte range in this store
incarnation. Admission is atomic; the receipt does not specify how replay
will divide bundles into segments.

Groups are caller-supplied (1 to 256 bundles), with no queue or timer.
For a multi-bundle group, its framed WAL size must fit the smaller of the
segment target and 256 MiB, and its accounted Arrow buffers must fit the
segment target. The store checks capacity for the entire group, including
any rotation, before admission. Oversize groups must be split by the caller.
These barriers apply irrespective of `wal.flush_interval`.

An embedder that owns the disk budget can enable
`with_control_reserve(max_frame_bytes)` on both creation and resume. Ordinary
`ingest` and `ingest_group` then leave space for one framed control record and
a possible rotation header in the WAL. In the disk soft cap they also leave
one segment target for an intervening finalization. Before advancing the WAL
receipt, Quiver checks that the proposed segment's complete IPC encoding
fits that target, including optional count columns used in recovery. If it
doesn't fit alongside earlier input, Quiver finalizes the earlier segment
and retries. A group that cannot fit alone is rejected without consuming a
WAL position. This also applies to singletons, including control records.
Without the reserve, existing ingest limits and segment sizing are unchanged.

`ingest_control(&bundle)` admits one bounded frame using the full admission
watermarks. The embedder decides which record kinds qualify. A control
record can still be backpressured when the reserved space has already been
spent. The WAL configuration must fit a full active file, one maximum group,
the reserved frame and three headers (active and two possible rotations).
Quiver sizes the candidate on the blocking pool and may close a large
segment early rather than re-encode a large prefix for a small append.
On restart it sizes the admitted, unfinalized tail as one segment rather
than introducing extra files between frames. If a tail admitted under an
older policy needs more than a segment target, recovery requires spare
budget for its actual encoding. Increase capacity and resume if necessary;
do not discard the accepted WAL. The budget does not preallocate disk space.

Embedders writing segments directly can use
`SegmentWriter::certify_size(&mut segment, max_bytes)` before publication.
It runs the IPC encoder against a counting sink, including stream alignment,
the directory, manifest and checksum. A successful check caps subsequent
output for that unchanged segment. Appending another bundle requires a new
check. Run the sizing operation off the pipeline thread.

On restart, either the whole group is accepted or none of it is. A sole
writer that gets an error can compare `replay_wal_accepted_end()` before
submission and after the call returns. If both reads succeed and are equal,
the group was rejected. If the waiting future was cancelled, reopen to learn
the outcome: the storage worker can outlive that future. Use application-level
IDs to deduplicate source retries.

Publishing a segment atomically records the WAL byte end it covers along
with its segment sequence. On resume, Quiver verifies and replays only the
accepted bytes **after** that end, even if they are older than `max_age`.
Bytes written beyond the accepted end are speculative. They are trimmed
after validation; missing or corrupt accepted bytes stop recovery. The
ordinary WAL cursor sidecar is not authoritative for a bookmarked store.

Existing segment-only bookmarks retain their original format. There is one
permanent owner per incarnation; in-place mode changes, multi-owner
registration and individual retirement are unsupported. Do not mix
independent writers or mutate files using another `SegmentStore`.

## Cargo Features

- `mmap` (default): Memory-mapped segment reads for zero-copy access
- `serde`: Serialization support for configuration types
- `otap-dataflow-integrations`: Integration with otap-dataflow types
