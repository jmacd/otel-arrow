# Shard placement for push-based `up`

Use the [sharded ingest RFC][rfc] to place **inputs**, not subjects. Roster,
uptime and errors for `(verified tenant, cluster, pod UID, slot)` can belong
to three owners. The [rule](recording-rules.md) joins them at one cut.
Changing the preferred [Parquet publisher](parquet-publication.md) transfers
no input state or authority. Start with fixed core assignments; enable moves
only for inputs that can satisfy the handoff below.

## Route a point

Keep a versioned assignment history. Each entry binds a logical shard and
range of window ends to an ownership generation, peer, core slot, journal
and [integrator](metrics-integrator.md) writer/incarnation. Separate that
writer from the SDK process or roster authority in the point. Physical
replicas are not additional contributors.

1. Hash the verified tenant and exact metric name with the configured shard
   map. On the shared `(start, end]` grid, use the window containing the
   point's event end, or the original window end for an aligned revision.
   Route scope progress with the input it certifies, including empty scopes.
2. Resolve `(shard, window end)` in one committed map. Split mixed requests
   even within a metric row when owners differ. Preserve OTAP parents,
   point children, original intervals and revision coordinates. Send a raw
   straddling interval intact; the router never apportions counts.
3. The journal owner checks tenant, shard, grid, period and grant generation.
   Refuse stale routes for refresh and retry. Acknowledge the parent only
   after every owner has durably admitted its fragment. On partial failure,
   retry with unchanged identities, never a substitute empty journal.

A move **after 12:05** leaves `(12:04, 12:05]` with A and assigns
`(12:05, 12:06]` to B. A correction for 12:05 arriving at 12:08 still goes
to A under the old window's correction policy. Neither a newer revision nor
expiry sends it to B. A move does not seal a window.

A roster batch can correct A's window and report progress in B's. Preserve
its `(scope, authority epoch, sequence)` and expected parts across the split.
Keep the batch pending at the reader until all parts are in the selected
prefixes. Do not let B's progress certify a missing correction at A.

## Fence and transfer

For a scheduled move after boundary `T`, use the following proposed protocol.

1. **Limit the old grant.** Choose `T` beyond any window already admitted
   for A's ownership. Serialize the cutoff with admission and commit at A:
   drain in-flight work, durably cap the grant at `T` and confirm the fence.
   Conditionally install the successor against that map revision. Grant B
   only ends greater than `T`. Enforce both ranges at journal append and
   state advancement, including replay. A can still repair its old windows.
2. **Seed B.** At A's committed cut through `T`, export a shard handoff
   keyed by generation, `T` and source cut. Include plan and epoch identities,
   active selections with original start and descriptions, roster sequence,
   coverage gaps, last real liveness observations, counter predecessors,
   closures and retry evidence. B must persist this state before evaluating
   queued input. A carried `1` is not a new selection. A heartbeat keeps
   its age. Rule schedules stay with the evaluator.
3. **Repair the boundary.** If A revises the seed, persist a replacement
   with the new source cut and deliver it in order until acknowledged. B
   recomputes dependent windows, records the applied version in the same
   commit as the replacements and forwards any changed seed to its successor.
   Matching retries have no second effect. Reject conflicting versions.
   While versions disagree, withhold complete coverage across the dependency.
4. **Reconcile intervals.** If B resolves an interval spanning `T`, it must
   send A the old-window allocation keyed by contributor, epoch, source
   interval and revision. A applies replacements or retractions to its own
   windows. Require matching allocation versions on both sides before
   declaring coverage. Disable such moves without this exchange or enough
   shared repair history; never place the entire change in B's first window.

Taking over an existing period is different. A missing heartbeat or changed
map does not stop a partitioned writer. Require an enforceable storage fence
or confirmed revocation that prevents old admissions, acknowledgements and
commits. Recover the private checkpoint, admitted journal tail, pending
transfers and publication obligations before resuming. Recover a shared
journal as a unit unless the shard can be isolated. A normal recovery keeps
the writer incarnation and sequence. If recovery cannot be proved, stop and
report the affected range; a new incarnation cannot fill lost history.

## Tell readers what to expect

Given tenant, selected names and range, expand the range for rule lookback
and required predecessors. Enumerate every intersecting owner period from
the pinned map, not the rows returned or today's endpoints. Include the
roster scope and configured reporting inputs even when no SDK has started.

For each period supply its grant, writer and incarnation, committed position
`P`, seals, scoped gaps and applied handoff versions. The [snapshot reader]
pins one immutable cut per writer across all selectors and steps. Compare
`P` only within its writer/incarnation. Check that each required window has
one authorized owner. Compare the seed version produced by A with the one
applied by B, not B's commit number with A's. A later correction yields a
new vector, not a rewrite of the old one.

An explicit covered empty seal qualifies; silence, missing history,
overlapping grants or an unserved prefix do not. Return incomplete coverage
for the affected scope and windows. A later seal requires a new token. An
unreachable peer need not block a cut already recoverable from the archive.
Input progress alone cannot certify a healthy discovery watch.

Retain assignment history and transfer versions through correction, retry
and supported read horizons, including pinned cuts. Limit in-flight bytes
and waits per peer, queued input per shard, handoff bytes and unresolved
moves. Pause new moves or backpressure admission before limits are exceeded.
Expose stale-grant refusals, oldest pending transfer and lagging coverage
separately. Expired history is an explicit error, not a routing fallback.

## Acceptance fixtures

Use a scripted assignment log, two journals and a reader. Compare each
covered result to a fixed-owner run at the same input decisions.

- Move only presence after 12:05. Open at 12:00, keep uptime stationary
  and advance into 12:06 without roster rows. Expect one selection with its
  original start. Deliver a 12:05 close to A at 12:08 twice. B must stop
  carrying it once; the old cut still shows the selection. Pause the seed
  update halfway: the mixed cut cannot certify the count.
- Move a counter with closing reading `107`. B reads `112`; correcting A
  to `109` revises B's change from `5` to `3`, including after replay.
- Hold a stale grant across takeover. Neither a late append nor a commit
  under it succeeds. Withhold a required owner and its archive: the result
  is incomplete. Restore an explicit empty seal and verify covered absence,
  not a fabricated SDK point.

[snapshot reader]: snapshot-reader.md
[rfc]: https://github.com/open-telemetry/otel-arrow/pull/5088
