# Proposed peer-operated Assigner

[Placement RFC] | [Worklist], D2

The Assigner answers two different questions: **which journal must admit
this input name?** and **which publisher should write this output shard?**
The first answer is fixed in the [multi-core pipeline]. The second can change
to improve file fill or relieve backlog. This is a proposed control plane,
not a shipped service, a WAL coordinator, or a second consensus cluster.

## One Assigner per peer, not per core

Run one logical Assigner in each StatefulSet peer. It aggregates local
reports, reads shared control state, proposes changes and gives all of the
pod's routers read-only snapshots. A core may keep an immutable snapshot
for one dispatch. It must not choose an owner independently, run its own
membership loop, or wait for a storage read on each batch. No Arrow batches
cross cores through the Assigner.

| Input or state | Required contents and use |
| --- | --- |
| Configuration | Cluster/target identity, permitted destinations and peers, fixed input name-shard to `(peer, core slot)` mapping, output grid/generation and placement policy. One-pod bootstrap needs only the configured core map. |
| Peer registration | Stable peer name (e.g., StatefulSet ordinal), current process incarnation, authenticated endpoint and eligibility to serve this target. Pod name or address alone is not a process identity. |
| Peer report | Registration and increasing report sequence, readiness or draining, heartbeat even when idle, load by slice, queued bytes and oldest pending age, bytes/rows per file relative to target. Distinguish zero measured load from no fresh report. |
| Committed map | Target, revision, predecessor, immutable period history or reference to it, and preferred publisher by slice with its effective grid boundary. Bind routes to the registered resource identity, not just a reusable endpoint. |
| Outputs | A fixed input-owner lookup; a committed output preference and revision for routers/watches; locally inspectable report ages, move reason, conflicts and last successful refresh. Neither lookup issues a publication receipt. |

Use an authenticated, serialized registration change per peer name; for
example, issue a new registration generation on each admitted start. Accept
reports only for the current incarnation and advancing sequence. A delayed
heartbeat cannot register a process or supersede its replacement. Retain the
registration watermark across restart. Measure freshness from an observed
advance or trusted store time, not the timestamp of a sender with an
unbounded clock error. Re-reading unchanged bytes must not renew readiness.

## Conditional map publication

Use a small control namespace separate from telemetry. Any eligible peer
may act; none needs to be a permanent leader. The proposed storage contract
is a **single conditional replacement of the head for a target**:

1. Read the committed head and its storage version token. On first start,
   distinguish a confirmed absent head from an unavailable store. Race to
   create an initial map with `create_if_absent`; never manufacture revision
   zero after a timeout. Register the peer and report endpoint and publisher
   readiness independently of receiving an assignment; otherwise all peers
   can wait for one another at bootstrap. With no eligible publisher, expose
   that condition instead of choosing an unready peer.
2. Read recent reports. Keep healthy preferences unless backlog, poor fill
   or a drain justifies a move. Bound moves per decision and use hysteresis;
   intervals and thresholds are measurement choices, not correctness clocks.
   Bound report size and refresh work independently of telemetry volume.
   An idle, ready peer remains eligible. Do not generate a map revision just
   to record a heartbeat.
3. Validate a candidate against its predecessor: target, authorized resource
   set, slice coverage, grid-aligned cutovers and preservation of historical
   destinations. A policy cannot edit input ownership as a side effect.
   Make the complete candidate and its history durable before exposing it
   (for example, immutable records referenced by a head).
4. `replace_if_version(target, expected_token, candidate_ref)` must either
   install the whole successor or leave the head unchanged. Record the base
   revision and a proposal ID so an unknown result can be checked in
   committed history. On conflict, discard the candidate, reread and
   recompute; never attach a losing proposal to a newer base unchanged.
5. Serve only validated **committed** generations. Swap local snapshots as
   units; ignore duplicate or regressing updates. On reconnect, a peer that
   missed revisions must obtain a complete snapshot and retained history.

For example, A and B both read revision 41. A proposes B for shard 17; B
proposes A. If A's conditional replace wins, every observer of 42 sees A's
proposal. B's otherwise valid choice has no routing effect. If A loses its
reply, it looks for its proposal in the committed chain, not in the set of
staged records. Demonstrate this on each supported control backend before
enabling dynamic placement. Two successful blind Delta appends, a
read-then-unconditional write, or winner selection in each router do not
implement this contract. No separate Raft service or transaction across
the control head and telemetry manifest is proposed.

## Authority during startup, drain and outage

- Start with a static map to exercise routing. In dynamic mode, a cold peer
  must load a valid head before advertising assignments. A warm peer can
  serve its last committed view marked stale; it cannot invent a missing
  period. Keep history for accepted lateness, pending retries and promised
  read-token retention. The [routing contract] defines when a stale
  preference is harmless and when the destination is unknown.
- A draining peer reports itself ineligible for new preferences and keeps
  reporting progress on admitted work. Schedule successors at a window
  boundary. If the heartbeat stops, stop preferring the peer; neither expiry
  nor the new revision proves that the previous process has stopped.
- Publisher preference is **advisory**: two authorized peers may publish
  distinct output to the same destination. It grants no storage permission.
  An exclusive writer would need a fence enforced on the data operation
  itself. In particular, do not reassign an input journal because its peer
  is stale; [input affinity] and the [routing contract] require recovery of
  the old owner's accepted state.

## Dicer integration boundary

The RFC pins the upstream [Clerk] and [Slicelet] sources. They consume live
assignments; neither is an API to pass a Delta table to a client. A proposed
adapter must translate the winning map to Dicer targets, slice ranges,
resource addresses and ordered assignment generations. Serve the assignment
watch expected by the Slicelet, accept its readiness/heartbeat and load
feedback, and let the Clerk watch the Slicelet. Demonstrate initial sync,
updates and full resync after disconnect with the pinned clients. Don't
broadcast uncommitted policy output.

Use one Clerk per target per process where possible. After resolving the
logical output destination, the router uses its tenant-qualified shard key
with `get_stub_for_key`. The stub factory maps a resource address to an
authenticated publisher client; an absent stub or factory error is not an
empty shard. The Clerk returns a **current** routing hint, not the catalog
for a window at 12:05. On the serving side, react to
`assignment_update_signals` by reading `assigned_slices`; notifications may
coalesce. Create a per-request key handle and use `increment_load_by` for
work offered, including shed requests. Its `is_assigned_continuously` check
is local advice, not a distributed fence. Until the watch and report paths
work end to end, use the static-map fixture, not a claim of Dicer support.

## Policy hosting is a feasibility decision

Evaluate the pinned Scala [assignment algorithm], not the whole JVM
Assigner. Isolate one decision: previous assignment, eligible resources,
slice load, policy configuration and supplied instant in; candidate slices
or an error out. The host owns validation, conditional publish and watches.
Compare two unimplemented options against the same JVM decision:

| Candidate | What the prototype must establish |
| --- | --- |
| Scala.js bare WasmGC | Link the policy and dependencies such as `java.time.Instant`, logging and configuration without a JavaScript host. The experimental Wasmtime processor host takes pdata components, not this placement interface. Identify core-module/ABI work, required GC/collector features (not requested by the current workspace), and enforce limits for the GC heap as well as linear memory and execution. |
| Scala Native with a C ABI | Link the same dependencies into a native library for each supported target, not portable generated C. Specify initialization, runtime/GC lifetime, versioned buffers, ownership/freeing, and error or crash containment at the Rust boundary. |

Replay one recorded hot-slice move with identical inputs and clock on the
JVM and both candidates. Compare assignments and explain differences;
record dependency blockers, policy/host changes, artifact size, peak memory
and time per decision. Keep the last good map on failure. Select neither
backend without that evidence; neither is needed for [Parquet publication].

## Observable acceptance

- Start two cores with different arrival orders: both report the same input
  owner and consult the same committed publisher revision. Disconnect a
  watch during a move; reconnection converges to the winner without replaying
  superseded preferences as new ones.
- Race the two revision-41 proposals on the actual backend, including a
  lost success reply. A fresh reader sees one successor of 41; the loser
  starts from 42. A failed candidate is never visible to a Clerk.
- Restart B under the same name and deliver its old heartbeat after the new
  registration. The new incarnation remains current. Pause reporting, then
  storage refresh: [operations] must distinguish stale membership from a
  stale map without declaring an exclusive owner dead. Drain B and account
  for its pending work independently of the successor assignment.

[Placement RFC]: ../../rfcs/0000-delta-ingest-placement.md
[Worklist]: ../delta-ingest-placement-worklist.md
[multi-core pipeline]: multi-core-pipeline.md
[input affinity]: ingress-affinity.md
[routing contract]: routing-and-handoff.md
[operations]: operations.md
[Parquet publication]: parquet-publication.md
[Clerk]: https://github.com/databricks/dicer/blob/5cb85c92745111d7355f39d5fc2f0e3ee3b3fe2f/dicer/rust/external/clerk/src/clerk.rs
[Slicelet]: https://github.com/databricks/dicer/blob/5cb85c92745111d7355f39d5fc2f0e3ee3b3fe2f/dicer/rust/external/slicelet/src/slicelet.rs
[assignment algorithm]: https://github.com/databricks/dicer/blob/5cb85c92745111d7355f39d5fc2f0e3ee3b3fe2f/dicer/assigner/algorithm/src/Algorithm.scala
