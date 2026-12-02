# Committing and recovering an instance

[Worklist](../metrics-integrator-worklist.md) | Work items: D2-D3

One durable head publishes the entire metrics integrator instance. `P` is
its contiguous commit sequence, scoped to `(WriterId, Incarnation)`. Normal
restart and rule-generation changes continue `P`; only a new, fenced
incarnation after state loss can restart it. The same `P` names a read view,
follower position and public publication, **not** an event-time boundary.

## What the manifest identifies

- **Identity and cut.** Include instance and both store IDs, writer,
  incarnation, `P`, predecessor and inclusive processed-through ordinal `C`
  (or before-first), where `C <= A` ([admission](runtime.md)). Store only
  changed rule-group sections; unchanged sections remain reachable by
  validated references. The full view identifies each group's generation,
  effective plan/schema, boundary, sealed-through `S`, source progress and
  recorded seal decision with its data cut, required and missing coverage.
  Evaluation need not move `S`; an idle seal need not have any data rows.
- **Input still needed.** Record exact replay/control ranges and the single
  inclusive segment `K`, the minimum need across *all* groups, including
  inherited sections, and the first unprocessed input. The next segment
  position suffices if no older one is needed. It is not necessarily the
  segment after `C`.
- **Public projection.** Index the ordered, possibly empty public changes at
  `P`, with stable cell keys, OTAP bundles and every dependent table, epoch
  starts, closures, completeness and seal progress. Retain the bases needed
  by [readers](readers.md), including the originally sealed values for an
  ordinary cumulative projection when refinement is enabled. Public merge
  partials and optional [series](series-attribution.md) or [trace](trace-links.md)
  sampling tables are negotiated. These tables
  (or their unavailable statuses) belong to the same cut as the exact
  values. They are distinct from, and never an export of, private state.
- **Private recovery.** The [contributor ledger](resolution.md) records
  identities, epochs, baselines, in-horizon observations/edges, gauge levels,
  grouping values, closures and accepted child contributions; retain output
  epoch state, deterministic sampling/rebuild inputs where enabled, and
  per-child accepted positions/digests. Reconstruct open-pane aggregates
  from this ledger. Store a materialized value **or** a bounded recipe naming
  retained input and control records; never count both. Sealed cells are
  committed, not regenerated from a scrape. An accumulator's mutable groups
  need not be drained to checkpoint an open pane; a negotiated public partial
  such as `(sum, count)` cannot replace private per-writer baselines.

Use [Quiver bundles][bundle] and its immutable [segment writer][segment],
**not** a second `QuiverEngine`: size-triggered finalization, WAL re-ingest and
subscriber prefix GC do not define evaluation commits. Use versioned, checked
manifests (magic, length, checksum) and store-relative immutable object IDs,
lengths, schema versions and digests. Validate identities, counts, sizes and
references before decoding Arrow. Bound reference-chain length/recovery work
as well as live bytes ([limits](limits.md)); the private schema, compaction
layout and checkpoint cadence are implementation choices. Reader ACKs are not
evaluator state.

## Publication order

1. Journal the [evaluation decision](windows.md) through the input admission
   barrier, including idle cutoff, data frontier and coverage. Its marker
   ends `C`; later input belongs to a later cut.
2. Apply unapplied input through `C`. Stage `P+1`'s public and private
   objects, then its immutable manifest, under distinct IDs. Sync files and
   directory entries and verify coverage/references while the old head, its
   dependencies and its raw bookmark still hold. Use the reserved working
   space, not anticipated GC.
3. Publish the checked head via [atomic registry replacement](retention.md).
   Expose `P+1` to readers **only after** the parent directory sync. On an
   ambiguous rename/sync error stop publication and GC; recover under lock.
   A listing of staged objects is never a reader catalog.
4. Durably advance the raw bookmark to the manifest's `K`. A failed advance
   retains excess input; retry idempotently without re-emitting anything.
   GC only objects outside current recovery, retained public history, active
   read leases and follower needs. Old public views do not pin superseded
   private baselines merely because they share a `P`.

## Reopen before admitting input

Restore registries with destructive work disabled. Select the published head,
not the largest manifest number. Verify the whole instance, including every
required group and inherited dependency; a corrupt section fails recovery of
**all** groups. Do not fall back past released input, initialize a new
baseline, or serve a subset as healthy. An older raw pin is safe; a pin ahead
of required `K` is an error. Reclaim proved staging orphans only after validation.

Restore private state at `C`, rebuilding only explicitly referenced ranges at
or before it. Verify logical ordinal coverage across finalized segments and
rotated/active WAL to `A`; skip overlap only for identical records. An
incomplete tail strictly beyond `A` is unaccepted; never skip or discard a
required record. Apply `(C,A]` once in order, honoring recorded seal/cutoff
decisions, not today's clock. Rebuild the [child acceptance index](publication.md)
through `A` before new admission. Preserve publication identities on resume.

## Local minute checkpoints

The embedded [minute evaluator][minute-evaluator] starts at genesis and
publishes one commit per recorded cutoff for the fixed edge counter. It takes
a positive, UTC minute-aligned output epoch; each cutoff in the [raw
journal](runtime.md) must advance the sealed boundary by exactly one minute.
Its input profile is the unversioned
`statsd` scope, `requests` monotonic integer delta Sum, unit `1`, in aligned
10-second cells. The resource identifies the sender by `network.peer.address`;
the point carries one string `service`. Two senders can contribute to the
same service. A repeated sender/service cell fails the evaluation. A cell
from a later pane, even if admitted early, stays in raw storage.

`evaluate_next` publishes at most one minute, returning no result until its
cutoff is durable. The head records the earliest raw bundle containing a
future cell. The next evaluation starts there (or just after the previous
cutoff if there were none). It counts a newly arrived, already sealed cell
as late and excludes it from both projections. This also handles a single
bundle with cells on both sides of the boundary. An original first-minute
head can resume: the evaluator scans its pinned prefix once to find early
cells, then writes the indexed format on the next commit.

`checkpoint` reads the latest commit; `checkpoint_at` reads a retained commit
by sequence in the instance incarnation. Both return immutable per-service
values. Delta covers only that minute; cumulative starts at the output epoch.
For deltas 7 and 2, the second cumulative read returns 9 and the first still
returns 7. A service absent this minute has no delta but keeps its cumulative
value; an observed zero has a delta of zero. Reading never advances a cutoff.

In this slice the two most recent commits, with their cutoff references and
complete reader projections, fit in one checksummed Quiver segment. Older
as-of requests report a history gap; a future sequence is not yet available.
The writer opens `metrics_checkpoints` relative to the journal's locked
store. It creates `head.tmp` exclusively, streams at most 1 MiB, syncs
that file, and reads back the same open file to verify the proposed cut.
It replaces `head.qseg` relative to the held directory and syncs the
directory before exposing the new commit. The publishing worker retains
the raw writer lock through that barrier even if its caller is cancelled.

Creation publishes an explicit empty head. Resume requires the original
layout and a singly linked regular head; staging is never a substitute.
Only after validating the head and its raw dependencies does recovery
remove the staging inode it found on open. A changed directory, head or
staging name during publication requires recovery before further writes.

The latest head also records the first raw segment still needed (`K`).
An early cell keeps its source segment. Otherwise, a cutoff partway through
a segment keeps the segment for the following bundles; a cutoff at the end
releases it. The older public snapshot remains readable from the head alone.
Only after publishing does the writer advance the Quiver bookmark and reclaim
eligible files. If the bookmark update fails, the new commit remains readable;
resume before admitting more input. Restart verifies the head under the raw
writer lock before storage recovery can discard files. A lagging bookmark
catches up without another commit; a bookmark ahead of `K` stops recovery.
Heads written before `K` was recorded retain the prefix from zero until the
next publication.

Labels are limited to
128 bytes, an input bundle to 65,536 table rows for evaluation, the pane to
4,096 source cells, the epoch to 256 services, and the head to 1 MiB. Allow
2 MiB outside the raw budget for the head and its replacement. Configurable
history, cumulative input baselines and OTAP export remain separate increments.

[minute-evaluator]: ../../crates/core-nodes/src/processors/metrics_integrator/checkpoint.rs

## Acceptance

- Checkpoint the [resolver fixture](fixtures.md#resolver) after establishing
  both unknown-start baselines. After restart the next commit must contain
  the expected service delta; the earlier commit has neither that update nor
  the private baselines in its public view. Rebuilding an open pane after a
  late insert matches an uninterrupted fold.
- Start at `P=11`, total 5; admit 7 and its seal. Interrupt around every
  sync, head replacement and pin advance. Old head: 5, then recover 12 once.
  New head: 12, exactly one delta of 7. A crash between rename and directory
  sync may leave either whole head; after successful sync it must leave 12
  even with the old pin. No response mixes tables from both.
- Change only one of two groups: its generation can change, `P` continues,
  the other group's `S` and raw needs survive. Corrupt either required section
  or a referenced accepted record: preserve evidence and fail the whole open.

[bundle]: ../../crates/quiver/src/record_bundle.rs
[segment]: ../../crates/quiver/src/segment/writer.rs
