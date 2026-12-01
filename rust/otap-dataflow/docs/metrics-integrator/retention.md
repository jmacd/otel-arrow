# Retaining a replayable input suffix

[Worklist](../metrics-integrator-worklist.md) | Work items: B1-B3

A Quiver bookmark pins **every finalized segment from `K` inclusive**, now
and in the future. It answers "what must still exist after a restart?", not
"what should I deliver next?" It holds neither Arrow arrays nor file handles.
The metrics integrator owns one raw bookmark per instance: `K` is the minimum
segment still needed by **any** rule group or to resume unprocessed input.
Quiver itself only knows named owners and segment positions.

**Implemented slice:** [Quiver's replay bookmark][api] supports one named
owner of a fresh `SegmentOnly` or `Wal` store on Unix. It restores the checksummed
`(owner, incarnation, K, finalized end)` before retention. Subscribers may
ACK ahead; the owner may still read those bundles by reference. Reopening
verifies every segment in the required suffix, including the last one.
In WAL mode the same record carries the accepted WAL end and the end
already covered by finalized segments. A successful `ingest` is a durable
bundle admission. `ingest_group` makes one such decision for a slice of
bundles. Restart rebuilds the accepted tail without duplicating finalized
data or accepting just the first frames of a speculative group. The fixed
counter [checkpoint](commits.md#local-minute-checkpoints) links these records
to logical input ordinals and releases the processed prefix. Source-level
deduplication and retirement of multiple owners are separate work.

## One atomic registry primitive

Use the same small-file update for bookmarks, segment inventory, ordinal
high-water marks, the [checkpoint head](commits.md) and [reader
cursors](readers.md). Each record has a store identity, magic, version,
bounded length and checksum. Under the store writer, write a checked temporary
file, fsync it, rename over the old file on the same filesystem and fsync the
parent directory. Only then report success or act on weaker protection. An
ambiguous barrier stops reclamation until recovery. This makes **one record**
atomic, not several files: the order of updates still matters.
Quiver's [subscriber progress file][progress] is a format precedent, not a
bookmark or cursor implementation.

- **Create/reattach.** Serialize registration with finalization and cleanup.
  Bound registry size and the number of owners. Bind each name and registration
  generation to this store; require an intact retained suffix or the next
  segment position. `K=0` can protect the first segment before it exists.
  Persist the pin before admission or GC.
  Reopen by name and generation; never initialize a missing pin at the head.
- **Scan.** Seek by `(segment sequence, bundle index)` using [bundle
  references][refs] and the [segment provider][provider]. Scan ahead, release
  the data and seek back to `K`. Resolving a [delivery handle][handle] affects
  that subscriber alone.
- **Advance/retire.** Only the owner may advance, monotonically, at most to
  the next segment; repeating an advance is a no-op. First make recovery
  without the released prefix durable. Retirement requires explicit, durable
  relinquishment of the need. Disconnect, config omission or lease expiry is
  not retirement. Reject stale updates after retirement/name reuse.

## Before any deletion

1. [Engine open][engine] now separates segment discovery from startup
   reclamation: load the segment inventory and restore subscriber progress
   before deleting expired files. For finalized segments, the persisted
   exclusive end prevents sequence reuse even after the whole suffix is
   released. WAL-mode recovery uses the contiguous segment prefix's recorded
   WAL coverage; the integrator must still associate its own input ordinals
   with those bundles. Validate required names, ranges and files before
   admission, subscriber reconciliation, startup expiry or WAL cleanup. A listing
   cannot distinguish a missing last file from a legitimately empty tail.
2. A policy must permit deletion **and** no bookmark or active scan lease
   may protect the segment. A bounded read lease ends on completion,
   cancellation or timeout; it cannot replace a durable recovery bookmark.
   Apply these checks at selection and at removal under the writer, including
   completed-prefix cleanup (honor outstanding subscriber needs), expiry,
   `drop_oldest`, direct [store unregister/delete][store] and deferred unlink
   retries. Check before hiding data, force-completing a delivery or counting
   a loss. Below the bookmark floor the ordinary policy, including any
   declared losses, still applies. Prove a partial file was never published
   before removing it; charge bytes until physical reclamation.
3. A bookmark pins the segment, not the WAL forever. Quiver's ordinary WAL
   now restores absolute byte ranges after older rotations have been purged;
   this preserves the coordinate needed to identify an unfinalized tail.
   A bookmarked WAL store synchronizes the segment and its directory entry,
   then publishes the segment end and covered WAL position together. Only
   then may rotation cleanup reclaim covered files. Admission records the
   accepted end after syncing all frames in a group and before rotation. An
   interrupted admission can leave speculative bytes only in the active file.
   Validate the entire required tail before trimming, deleting an unpublished
   segment or running expiry. Do not infer the accepted cut from file size
   or replay the finalized prefix when cleanup lags publication.

At capacity with no eligible reclaim, backpressure; never busy-retry, force
an ACK or advance a pin. Reject storage/configurations that cannot honor the
barriers. A missing required file, range or registry stops admission and
destructive maintenance with the store, position and reason; preserve evidence.

## Acceptance

- Finalize segments 0 through 90 with known ordinals and Arrow values, pin
  42 and 60, ACK ordinary deliveries through 90, drop all claims and reopen.
  Exercise startup/live expiry, completed cleanup, disk pressure and deferred
  deletion. Compare **every payload** from 42 through 90 to an external
  oracle. Expired 41 may go; even bundle zero of 42 must remain readable.
  With only protected files left the next append returns capacity, not loss.
- Advance 42 to 75: 42 through 59 can now go, 60 still reads and a small
  blocked append can proceed. A pending subscriber still blocks ordinary
  completed cleanup after both pins pass it. Crash with a WAL-only accepted
  tail; reopen beyond its age limit and read it exactly once.
- Interrupt create, advance (42 to 61) and retire around file sync, rename
  and directory sync, without a shutdown flush. Before the final barrier
  either whole record may survive a rename; after success the change cannot
  revert. Neither outcome may lose input required by a durable checkpoint.
  Remove segment 42, corrupt the registry checksum or damage an accepted WAL
  frame in separate runs: require the specific error, not a shortened scan.
  Use the [WAL fault hooks][wal] and controlled barriers, not sleeps.

[progress]: ../../crates/quiver/src/subscriber/progress.rs
[refs]: ../../crates/quiver/src/subscriber/types.rs
[provider]: ../../crates/quiver/src/subscriber/registry.rs
[handle]: ../../crates/quiver/src/subscriber/handle.rs
[engine]: ../../crates/quiver/src/engine.rs
[store]: ../../crates/quiver/src/segment_store.rs
[wal]: ../../crates/quiver/src/wal/writer.rs
[api]: ../../crates/quiver/README.md#retain-finalized-segments-for-replay
