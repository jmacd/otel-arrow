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

## First local checkpoint

The embedded [first-minute evaluator][first-minute] implements genesis and
`P=1` for the fixed edge counter. It takes a positive, UTC minute-aligned
output epoch and reads the [raw journal](runtime.md) up to the first recorded
cutoff, which must end that minute. Its input profile is the unversioned
`statsd` scope, `requests` monotonic integer delta Sum, unit `1`, in aligned
10-second cells. The resource identifies the sender by `network.peer.address`;
the point carries one string `service`. Two senders can contribute to the
same service. A repeated sender/service cell fails the evaluation. A cell
from a later pane, even if admitted early, stays in raw storage.

The head contains the rule profile, incarnation, epoch, cutoff ordinal and
its raw location, and one row per observed service. The first delta and
cumulative counts coincide. An empty minute has a cutoff and no rows.
`evaluate_first` returns no result before the cutoff; `checkpoint` only
reads the published result. Resume validates the head and its referenced
cutoff. Neither a read nor a restart generates another commit.

In this slice the manifest and result fit in one checksummed Quiver segment.
The writer stages and verifies it, replaces `metrics_checkpoints/head.qseg`
inside the locked journal namespace, and synchronizes the directory before
exposing it. Creation publishes an explicit empty head; a missing head on
resume is an error. The raw bookmark stays at zero. Labels are limited to
128 bytes, an input bundle to 65,536 table rows for evaluation, the pane to
4,096 source cells and 256 services, and the head to 1 MiB. Allow 2 MiB
outside the raw budget for the head and its replacement. Subsequent commits,
cumulative input baselines, OTAP export, and releasing the raw prefix remain
separate increments.

[first-minute]: ../../crates/core-nodes/src/processors/metrics_integrator/checkpoint.rs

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
