# Distributed mode: one ingest queue across nodes

[Worklist I1] | [Input affinity] | [Multi-core pipeline] | [Peer Assigner]

**Proposed contract:** a sender can submit a mixed metrics batch to any
ingestor and receive the same durable admission guarantee as on one node.
The unit of placement remains `(verified tenant, exact metric name)`.
With fixed assignments a shard selects a core slot. With scheduled moves,
`(shard, window end)` selects the owner peer and core slot. The owner runs
the same journal and integrator as in the CPU-only pipeline. This is one
logical queue with several journals; delivery is at least once, with no
global ordering.

## Admission through any peer

Suppose tenant `acme` sends `requests` and `errors` to A. The cluster assigns
`requests` to A/0 and `errors` to B/1. Both names can arrive in one request:

```text
                       requests -> A's topic -> A/0 journal
sender -> A -> split <
                       errors   -> OTAP to B -> B's topic -> B/1 journal
sender <- A <- join the two durable journal acknowledgments
```

1. **Split once, at ingress.** Authenticate the tenant, partition by root
   metric name, and preserve each metric's scope, resource, points and child
   rows. Use the same versioned key encoding on every peer. Resolve all
   fragments against one committed view of assignment history. If points
   under one metric name fall on opposite sides of a scheduled move, group
   them by owning period, preserving each point and its children intact.
2. **Dispatch locally or make one hop.** For a local owner, use the existing
   core-slot topic. For a remote owner, forward the fragment over authenticated
   OTAP with the verified tenant, intended shard, grid, window end and
   ownership generation. Use standard context transfer on topics and explicit
   propagation on the peer connection. Authorize the sending
   peer for the tenant; a client header cannot assert that identity.
3. **Validate at the journal owner.** The receiving peer checks the name,
   tenant, grant for that event-time period and local journal binding.
   It admits the fragment locally or refuses it. A stale route gets a
   retryable response so the origin can refresh and retry; the receiving
   peer never forwards the fragment to a third ingestor.
4. **Join admission outcomes.** A replies successfully only when both
   journals confirm that their fragments are recoverable. If B is full
   after A/0 accepts `requests`, A returns a retryable failure. The accepted
   fragment stays in A/0; a client retry through B uses the same owners.
   A lost reply can repeat an admission. Preserve point coordinates so the
   integrator can resolve repeats under its metric contract. Topic enqueue,
   transport success alone and a later Delta commit are separate events.

## Ownership and recovery

Start with stable assignments. Peers operate the Assigner together and give
their routers a committed view; no per-request control-store lookup is
required. A new node registers its endpoint and incarnation and verifies its
slot-to-journal bindings before accepting traffic. Adding a peer adds
capacity; it must not rehash existing shards by the number of healthy nodes.
Repeated observations from one contributor need the same baseline even if
they arrive through different peers.

| Event | Required behavior |
| --- | --- |
| Owner restarts on its original volume | Verify the shard assignment, journal and checkpoint identities, recover accepted input, then reopen admission. A reused pod ordinal alone is insufficient. |
| Owner is unreachable or its journal is full | Limit outstanding bytes, requests and wait time per peer; apply backpressure or refuse. An available peer cannot substitute its empty journal. Unaffected shards can continue. |
| Peers disagree during a network partition | A cached route is a dispatch hint. A peer may admit only under an enforceable current ownership grant. If exclusivity cannot be established, pause the affected shard. Heartbeat expiry or a new map alone cannot fence a writer. |
| Only durable volume is permanently lost | Report the affected shard and loss of recoverability. Surviving volume loss would require a second recoverable copy before the original ACK. |

### Scheduled moves use event time

All routers use a versioned, aligned routing grid. For raw input, use the
window containing the observation's **end timestamp**; for aligned integrator
output, use its original window end directly. The router delivers a raw
interval that straddles the cut intact; allocating its contribution across
windows is the integrator's job. Enable moves for that input only when the
integrator can reconcile the affected windows. Neither an epoch start nor
a newer `__temporal` selects a different period.

Suppose the Assigner decides at 12:03 to move a name shard from A to B
**after 12:05** on the minute grid. Commit that boundary before granting B
any windows, and never rewrite a window already admitted under A's grant.

| Observation | Input owner |
| --- | --- |
| End timestamp exactly 12:05 | A: the window `(12:04, 12:05]` includes its right endpoint. |
| End timestamp 12:05:10 | B: the window `(12:05, 12:06]` ends at 12:06. |
| Correction or retry for 12:05 arriving at 12:08 | A, subject to the original window's lateness/replay policy. Expiry does not turn it into new input for B. |

A and B can own the same name concurrently for **disjoint periods**.
Enforce their grants at both journal admission and state advancement: A
may still revise its old window but cannot admit B's window. Keep assignment
history through the lateness and retry horizons, including across restarts.
If a router cannot resolve a period, it must refresh or refuse that fragment.

The boundary is not proof of a final counter baseline. Suppose B observes
`112` using A's closing reading of `107`; its provisional change is `5`.
A late correction revises the closing reading to `109`. B's change for the
same interval is now `3`. Before enabling a move, the integrator must either
wait for a final baseline before publishing B's final result, or durably
propagate the baseline revision so B corrects its result. Retrying the
correction must leave the change at `3`.

Taking over an **existing** period after a crash needs a stronger fence:
settle in-flight admissions, prevent the former owner from advancing that
period, and recover its private checkpoint, required replay ranges, accepted
journal tail and pending output obligations. An offset on an inaccessible
PVC is insufficient. If a journal serves several shards, isolate the state
being moved or recover the journal as a unit. Until ownership and recovery
are proven, pause the affected period. These mechanisms remain design gates;
changing only a Parquet publisher uses the independent [output handoff].

## Acceptance criteria

- **Same result through either node.** Run the [Multi-core pipeline] fixture
  across A and B. Alternate the ingress node and reorder mixed
  batches. Verify each fragment reaches its assigned journal, including its
  point attributes. The `requests` minute still reads 7, then 9 after a
  correction, then 9 after retry.
- **Partial admission is visible.** Delay B/1's durable write after A/0
  accepts. The parent request remains pending. Refuse the write and retry
  through B; verify one hop per remote attempt, no false success, and no
  change of input owner.
- **Event-time cutover survives replay.** Send points ending at 12:05 and
  12:06 for the same name in one batch. Verify admission on A and B
  respectively. Restart the router, send A's 12:05 correction at 12:08,
  and verify the final `112 - 109 = 3` on B, unchanged by a retry.
- **Stale identity and recovery.** Send a fragment for a different tenant,
  and separately send one to an obsolete owner. Neither may write it.
  Restart the actual owner on its volume and continue a cumulative series.
  For a checkpoint at 100 and a journaled reading of 107, recovery followed
  by a reading of 109 must account for changes of 7 and 2 once each. Before
  enabling migration, repeat at a successor with the old owner isolated;
  the old owner must be unable to acknowledge a post-fence write.
- **Operator evidence.** Using [local inspection], identify the logical
  shard, expected owner peer/slot, assignment generation and last confirmed
  journal admission. Distinguish a refused peer hop from an unavailable
  journal and from a delayed output publication while the backend is down.

[Worklist I1]: ../delta-ingest-placement-worklist.md#i-distributed-mode-future
[Input affinity]: ingress-affinity.md
[Multi-core pipeline]: multi-core-pipeline.md
[Peer Assigner]: peer-assigner.md
[output handoff]: routing-and-handoff.md
[local inspection]: operations.md
