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
  recorded seal decision with its data cut and observed series gaps.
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
  per-child positions/digests only for optional whole-publication feeds.
  Reconstruct open-pane aggregates from this ledger. Store a materialized
  value **or** a bounded recipe naming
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
decisions, not today's clock. Restore each series' revision and epoch-end
state so a retry stays a retry after restart. A [whole-publication
follower](publication.md) also rebuilds its child acceptance index through `A`.

## Embedded service-counter publication

Start with a standalone receipt-clocked `InputJournal`. After admitting
the opening cutoff, call `into_service_publisher(name, unit)` while that
cutoff is still the latest input. This provisions a checked genesis head
for one selector, opening boundary, receipt timeout and incarnation.
It uses the same exclusive `metrics_checkpoints` namespace as the fixed
rules; it cannot attach a second head to an existing publisher.

`admit(inputs, receipt_unix_nano)` confirms raw admission. `publish_next()`
materializes the [strict service subtotal][strict-services] through the
oldest pending cutoff. Each publication gets one commit sequence, even if
it has no service rows. For example, commit one can contain an uncertain
`123` and commit two a recovered `127`. `snapshot(Some(token))` still
returns the original `123` and its uncertainty; `snapshot(None)` returns
the latest commit. Neither read scans the journal or advances the writer.

The atomic Quiver head holds the last two full evaluations. Each Arrow
row stores a service key, nullable integer and double columns, uncertainty
and the count of unallocated intervals. A measured zero and a missing
number survive recovery distinctly. The writer validates staged readback,
then replaces and syncs the head before exposing the new token. An
unresolved replacement fences reads, publication and admission until
reopen. `ServiceCounterPublisher::resume` checks the selector, opening
and retained commit coordinates against the pinned raw journal, rebuilds
pending cutoff order, then cleans stale staging.

The embedded profile initially retains its genesis input for future evaluations.
It checks the 256-contributor and 4,096-observation limits before admitting
a group, including identities that have timed out. The 4,096-record
replay limit reserves the last position for a cutoff. Full as-of results
preserve the input known at each commit: a later cut can include later
evidence. They are not additive deltas or an ordinary sealed-only OTLP
feed. The [configured pipeline](examples.md#run-the-strict-service-pipeline)
resumes the same profile relative to `engine.state_dir` and exports a
typed reader only after recovery.

### Durable service output-epoch handoff

By default all service cuts use the provisioned opening. With
`strict_service.max_output_epoch_age`, the first recorded cutoff at or
beyond that event-time age closes the current epoch. The WAL marks the
decision in the cutoff itself, at its own ordinal. Several cutoffs can be
admitted together: each uses the last admitted handoff when deciding
whether it rolls. Publication advances independently, in cutoff order.

The closing commit still describes `(old_start, B]` and carries its
original value and uncertainty. The same atomic head declares `B` as the
next opening. The next commit uses `(B, end]`, with genuine input
predecessors recovered from the pinned journal. If `103` was accounted
at `B`, a continuing reading of `105` contributes `2`. An interval
straddling `B` still follows the strict allocation policy. No synthetic
zero, writer reset or change of commit sequence is needed.

Recovery verifies the marked cutoffs, their ordinals and the openings
of retained commits against the provisioned policy. After interrupted
staging, replay uses the recorded decision, not today's clock or YAML.
An unmarked required handoff, an unexpected mark, or a head naming a
different opening stops recovery. Unconfigured stores keep their existing
formats. Rolling stores use a distinct head profile and rollover cutoff
format; older binaries cannot resume them.

The handoff changes output accounting. The writer can advance the replay
bookmark once the old [retention obligations][retire] have passed.

### Automatic release at the acceptance cutoff

The strict service processor uses `lateness` for both publication and
reclamation. With a noon rollover and five minutes of allowed lateness,
the timer can close noon at 12:05. It does **not** wait until 12:10.
The actual recorded cutoff orders concurrent arrivals. Once it closes
`B`, the writer refuses a batch containing a selected point ending at
or before `B`. This includes retries. An older *start* on a point ending
after `B` remains valid. Inactivity determines which contributors went
quiet; it does not determine when input acceptance closes.

The timer records a final rollover in the WAL. The closing evaluation
and private recovery data come from the same contributor histories and
are published in one atomic head. The service profile has no raw-dependent
push cursor or post-close corrections. Pull readers use materialized cuts,
so their leases can outlive reclamation. A renewed writer finishes a
pending final rollover before accepting more data, even if its clock
moved back. Previously recorded manual rollovers retain their original
semantics.

A reading at 12:02 can already be present at the noon cutoff. The writer
keeps it with the predecessor and gap evidence needed to resolve the next
epoch, even if that writer timed out before 12:05. The old cut keeps its
original uncertainty. The new cut counts only whole supported changes.
If the private state exceeds 512 KiB, the writer still publishes and closes
acceptance, warns, and keeps the previous replay pin and admission charges.
It attempts compaction again at the next timer rollover.

### Reclaiming a rollover prefix

For manually submitted rollovers, `ServiceCounterPublisher::reclaim_through(token)`
is the owner's explicit
confirmation that the old epoch is final for correction, replay and retry.
It requires the latest published rollover to be the last accepted input,
with all selected observations at or before its boundary `B`. It refuses
to discard an early future reading or an unpublished tail. See the
[offline procedure](operations.md#reclaim-a-closed-service-epoch).

The writer saves the rollover's physical location, ordinal, boundary,
receipt clock and commit sequence in the same atomic head as the existing
public results. For each continuing writer it keeps the identity, last
valued reading, any needed epoch anchor, inferred reset evidence and actual
last receipt. The private data is limited to 512 KiB of the 1 MiB head.
An oversized manual replacement fails before staging. Public tokens, values and
coverage stay unchanged; the public IPC schema excludes this private state.

Only after staged readback and directory sync does the writer move the
Quiver bookmark to the segment containing the marked cutoff. Resume
checks the exact marker and receipt policy, restores continuing writers,
then replays the suffix in ordinal order. An interrupted bookmark advance
leaves extra input pinned; recovery reconciles it before allowing writes.
The 4,096-record limit now counts from the retained marker, while carried
observations count against the 4,096-point limit. Absolute input ordinals
and public commit numbers continue across releases.

[retire]: limits.md#retire-by-event-time-not-by-scrape-activity

[strict-services]: accumulators.md#embedded-service-counter-totals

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

One checksummed head indexes the two most recent commits. For each cut it
names sorted, immutable Quiver range files with up to 64 service rows each:
`service`, nullable minute `delta`, and `cumulative`. Each reference records
the slot, first and last key, row count and a digest over the typed contents.
Identical ranges can be shared across cuts; inserting new services can shift
range boundaries. Older as-of requests report a history gap; a future
sequence is not yet available.
The writer opens `metrics_checkpoints` relative to the journal's locked
store. It creates new range files exclusively and syncs each file and its
directory entry before staging the index. It creates `head.tmp` exclusively,
streams at most 1 MiB, syncs it, then checks the proposed cut and every
referenced range before replacing the head.
It replaces `head.qseg` relative to the held directory and syncs the
directory before exposing the new commit. The publishing worker retains
the raw writer lock through that barrier even if its caller is cancelled.

Creation publishes an explicit empty head. Resume requires the original
layout and a singly linked regular head; staging is never a substitute.
Only after validating the head, its ranges and raw dependencies does
recovery remove stale staging and unreferenced range inodes. An interrupted
publication can leave speculative files; their existence never selects a
cut. A missing, corrupt or substituted referenced range fails recovery.
The v4 index also records the writer name and publication revision of each
new cut. The sealed-only rule produces one revision per point per minute,
so points at the same cut can share a stamp. The writer assigns
`max(publication_ms * 1000000, previous_revision + 1)` before publishing;
an unchanged or backward clock cannot reuse a revision. The measurement
timestamps remain those of the selected interval.

Older inline v1/v2 and indexed v3 cuts remain readable by final readers.
New cuts get stamps on publication; intermediate reads of older cuts
report that they predate point identities. No read fabricates a stamp.
Older binaries cannot reopen a head containing a v4 cut.

The regional profile also stores a private Arrow table in each cut. A row
identifies an active `(writer, service)`, the first expected minute, and
the minute, revision and nullable delta of each accepted observation.
Idle windows carry the known series forward; gaps do not erase counts.
Recovery checks this evidence against the service totals, then rebuilds
the admission index from deferred input and the accepted WAL tail before
intake. Embedded readers can iterate `lease.regional_gaps()` at the pinned
cut. A read lease holds shared public ranges and gap masks, not the
private revision table. Ordinary OTLP outputs contain the numeric
observations; this profile does not assign a wire bit to inferred uncertainty.

The latest head also records the first raw segment still needed (`K`).
An early cell keeps its source segment. Otherwise, a cutoff partway through
a segment keeps the segment for the following bundles; a cutoff at the end
releases it. The older public snapshot uses its indexed ranges, not raw input.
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
2 MiB outside the raw budget for the head and its replacement, plus 384 KiB
for up to twelve 32 KiB range slots (two retained cuts and a successor).
Readers own verified in-memory Arrow buffers, so an outstanding read does
not prevent recycling an unreferenced disk slot. Configurable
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
