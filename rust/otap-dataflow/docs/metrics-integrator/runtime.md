# Running one durable metrics integrator

[Worklist](../metrics-integrator-worklist.md) | Work item: D1

`processor:metrics_integrator` is a metrics-only node with one
evaluator and one ordered writer on a local pipeline core. Input admits
observations; a timer drives evaluation even with no next packet. Each
instance owns two stores: `quiver_ingest` (the accepted input log) and
`metrics_checkpoints` ([published results and recovery state](commits.md)).
Neither a pull nor a push reader opens another writer or evaluates a rule.

## Instance ownership

Configure a stable instance ID, not a PID, core index or deployment order.
Bind it, `(WriterId, Incarnation)` and both store IDs in a durable namespace
under the [engine state directory][root]. Edge A and region B have distinct
namespaces and writer identities. Hold an exclusive OS lock through recovery,
operation and shutdown. On Linux, use the [validated directory descriptor][cap]
with constrained, no-follow descendant opens. The replay bookmark, WAL, raw
segments and [integrator checkpoint head](commits.md#local-minute-checkpoints)
use held directories under one writer lock. `FirstCounter::create_in` and
`resume_in` take the Linux `StateDirectory`, instance ID, incarnation, raw
capacity and epoch. The child name is `metrics_integrator.<instance>`;
the bookmark records that same instance ID and incarnation. IDs are 1-64
ASCII letters, digits, hyphens or underscores. The directory descriptor
remains authoritative after a rename. Changing the child name does not
relabel its stored owner.

Creation requires an absent child. Resume requires the original private
namespace and never provisions a replacement. This owner-only journal
rejects Quiver subscriber progress and registrations, including before
recovery can trim a WAL or clean up stale staging. It requires working
POSIX permissions rather than probing the filesystem by pathname.
The standalone example retains its separate path-based open contract.

## Input admission and acknowledgement

1. Serialize metric bundles, child [publications](publication.md) and ordered
   control records into a single sequence of store-scoped `InputOrdinal`s.
   Reuse the [durable buffer's OTAP bundle adapter][adapter], not its forwarding
   queue or a third buffer node. Preserve the original point timestamps,
   writer attributes, dependent tables and any negotiated publication header
   through WAL replay and segment finalization. [StatsD](statsd.md) arrives
   as **native OTAP**: the receiver already formed per-sender UTC cells with
   ingress-time semantics and `network.peer.address`. There is no raw StatsD
   datagram envelope to replay. Validate the rule grid against the receiver
   grid at bind time.
2. Give control metadata a versioned, reserved bundle slot, outside ordinary
   metric payloads. The [WAL reader][wal-reader] accepts record bundles, not
   arbitrary entry types; reserve/validate the slot against the adapter's
   64-slot map. Persist the ordinal, record kind and provenance with the
   payload. A seal decision is a record even when it carries no metric rows.
3. Expose a bounded group-sync receipt. Sync the group's complete WAL frames
   and new directory entries, then durably record `A`, the inclusive highest
   **contiguous accepted** ordinal, using the [registry primitive](retention.md).
   Only then ACK covered inputs or make them eligible for finalization and
   evaluation. A buffered `ingest` or queued sync is not the [WAL writer's
   durability barrier][wal]. An ambiguous receipt requires recovery, not an
   optimistic ACK. A retry of unkeyed input has no deduplication guarantee.

Quiver's bookmarked WAL supplies the storage barrier. Submit a ready group
via [`ingest_group`][group]; acknowledge it only when the call returns its
byte-range receipt. One WAL data sync and one acceptance update cover the
whole group. Rotation happens afterward. Each bundle is still a separate
input, and assigning integrator ordinals remains the integrator's job.
`ingest` supplies the same guarantee for one bundle.

[group]: ../../crates/quiver/README.md#retain-finalized-segments-for-replay

The [local input journal][journal] implements the raw record format for the
fixed local rule. Each record has a one-row, versioned Arrow header in
reserved Quiver slot 63 and a one-based ordinal in this store incarnation.
A metric record carries its original native tables under their existing slot
IDs. A local cutoff instead records the chosen Unix-nanosecond boundary and
covers the input prefix immediately before its ordinal, even if the prefix
is empty. It makes no claim about remote writers. Replay requires the next
expected ordinal and rejects a gap, a repeat, or an unsupported header.

`InputJournal::create` starts at ordinal one in a fresh incarnation.
`resume` reopens the same bookmarked WAL, finalizes any recovered tail, and
checks each record in segment and bundle order before assigning another
ordinal. A standalone journal requires the entire prefix and a finite raw
budget. The fixed counter can instead resume from its [published head](commits.md#local-minute-checkpoints).
It takes the ordinal preceding `K` from the checked cutoff or deferred input
reference, then verifies each successive header. If the entire processed
prefix was reclaimed and no tail exists, the next ordinal follows the
published cutoff; it does not restart at one. Recovery work is linear in
the required suffix and decodes one bundle at a time.

`admit` returns the inclusive range of logical ordinals only after the whole
group is durable. A confirmed rejection (including backpressure) leaves the
next ordinal available. If a submission is cancelled or the outcome is
uncertain, drop the writer and resume; do not ACK or infer the outcome from
the number of records submitted. A recorded cutoff becomes visible to
readers only through an evaluation commit.

Ordinary journal admissions leave room for a **standalone cutoff**. This
includes a single metric, a mixed metric/cutoff group and a group of several
cutoffs. Submit one `LocalInput::Cutoff` by itself to use the reserve. Its
complete WAL frame must fit 4 KiB; it uses the same sync, acceptance record
and ordinal sequence as metric data. A rejected mixed group stays atomic:
resolve the backpressure or submit a separate cutoff for the already
accepted prefix. The failed group's metrics are outside that cut.

The ordinary disk watermark leaves a segment target for finalizing buffered
input, plus the control frame and a possible new WAL header. The WAL byte
cap independently protects the frame and header. If rotation slots are
occupied, Quiver can finalize accepted bundles and retire covered rotations
before retrying. Cutoffs still check their actual framed growth against the
full WAL cap and raw soft cap. Evaluating a durable cutoff can then release
space for ordinary intake. Before opening the journal, the integrator checks
that even a standalone cutoff fits the encoded segment target. On admission,
Quiver checks the actual IPC layout before acknowledging a group; shared
schemas, file metadata or dictionary expansion cannot silently spend the
cutoff allowance. A group that cannot fit by itself must be split, or the
target increased. Existing data still counts against the raw budget; this
is not filesystem preallocation, and write or sync failures remain errors.

[journal]: ../../crates/core-nodes/src/processors/metrics_integrator.rs

At the region, this operation journals the received OTAP points, including
writer and revision attributes, timestamps and flags. The ACK confirms local
admission; evaluation reconciles retries and late data by point identity.
The edge's checkpoint position is not part of this input. See
[publication](publication.md) for the separate whole-publication proposal.

## Space and progress on a full disk

One hard instance ledger covers both stores, with **separate reservations**:
raw admission; WAL rotation/segment finalization; a worst-case bounded next
checkpoint alongside the current one; and control, head, cursor, inventory
and directory updates. Charge retained history, leases, replay references,
in-flight and temporary files, and files awaiting unlink. Reserve against the
**next** operation before accepting it. Enforce the configured quota against
provisioned capacity/free space; never count a future bookmark advance as
space available now. Quiver's [DiskBudget][budget] is a soft watermark, not a
filesystem reservation: applying one shared soft gate to every write would
also block the checkpoint that can release input. Require at least Quiver's
`wal_max + 2 * segment_target_size` for its raw store plus the other admitted
working sets and reserves. Reject an infeasible configuration at bind/open.

Limit bytes, rows, pending I/O and sync delay; offload blocking filesystem
work and yield between chunks without reordering writes ([runtime guidance][async]).
At the raw ceiling pause intake, not ACK processing, catch-up or a reserved
checkpoint. Stop intake on shutdown, finish bounded sync/commit work, and
release the lock only after no I/O can still mutate either store. At deadline
leave the durable head and accepted WAL for recovery; do not report pending ACKs.

## Sealing an idle minute

The embedded counter's owner supplies a **cutoff horizon** in UTC nanoseconds:
its current clock less any allowance for late arrivals. Arm one local timer
on creation or resume using `wakeup_delay(horizon)` and refresh it after
admission or publication. Waiting on the timer need not borrow the writer.
When it fires, sample the horizon again and await `on_wakeup(horizon)` on
the writer. An early wakeup returns without writing. At or past the next
boundary the writer admits a standalone cutoff and publishes that minute,
even if no more metrics arrive. An idle cutoff asserts no upstream
completeness and creates no observation.

A durable, unpublished cutoff requests an **immediate** wakeup, even if the
clock has moved back. The writer publishes the earliest such cutoff before
making another clock decision. The journal tracks the latest accepted cutoff
ordinal and rebuilds it while verifying the retained suffix; the input log
remains the only authority for pending decisions. A late timer or a restart
processes at most one minute per successful call. Re-arm for another turn
if more work is due, and handle backpressure or recovery errors before
retrying. Snapshot reads perform none of this work.

## Local processor adapter

An embedder can open the counter, bind read handles, then call
`counter.into_processor(lateness)` to transfer the writer to a local engine
processor. Its one scheduler slot is initially due without pdata, then
re-arms after each turn using a fresh UTC horizon. It publishes at most one
minute per turn and ignores stale revisions.

The default adapter consumes metrics without forwarding inputs. It uses the
pipeline codec for encoded input and validates up to 4096 selected counter
cells per batch, including future cells, before admission. Rules spanning
multiple batches are still checked at evaluation. Malformed batches receive
a permanent NACK. A successful ACK confirms durable raw admission only.
A confirmed capacity refusal receives a retryable NACK and pauses pdata
until a cutoff publishes; a failure with uncertain acceptance stops the
processor without sending an ACK or claiming rejection.

The [registered processor][node] uses the same adapter. Its YAML declaration
names a provisioned instance under `engine.state_dir`. Recovery has a
configurable timeout and completes before any receiver starts. Static config
validation checks the declaration and its connections without opening the
store. With an [edge push reader](readers.md#edge-push-delivery), only the
named output may be connected; otherwise outgoing edges are rejected.
A running writer holds the exclusive lock; stop it before
starting its replacement. The [example](examples.md#run-the-registered-writer)
includes an offline read after shutdown.

[node]: ../../crates/core-nodes/src/processors/metrics_integrator/README.md

## Acceptance

ACK the delta of 7 in the [edge-count fixture](fixtures.md#edge-count),
interrupt before segment finalization and reopen A. A second writer cannot
open A. With no further input, a controlled timer cut seals the recovered 7
once.
Fill the raw reservation: the next raw batch is backpressured but the bounded
checkpoint, registry updates and catch-up can still complete. Crash on either
side of the acceptance barrier: no ACKed input disappears and an unaccepted
suffix cannot leak into published output.

[root]: ../state-directory.md
[cap]: ../../crates/engine/src/state_dir.rs
[adapter]: ../../crates/core-nodes/src/processors/durable_buffer_processor/bundle_adapter.rs
[wal-reader]: ../../crates/quiver/src/wal/reader.rs
[wal]: ../../crates/quiver/src/wal/writer.rs
[budget]: ../../crates/quiver/src/budget.rs
[async]: ../async-best-practices.md
