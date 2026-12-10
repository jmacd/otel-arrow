# Distributed mode: one ingest queue across nodes

[Worklist I1] | [Input affinity] | [Multi-core pipeline] | [Peer Assigner]

**Proposed contract:** a sender can submit a mixed metrics batch to any
ingestor and receive the same durable admission guarantee as on one node.
The unit of placement remains `(verified tenant, exact metric name)`.
Scaling out changes the assignment from `shard -> core slot` to
`shard -> (owner peer, core slot)`. The owner runs the same journal and
integrator as in the CPU-only pipeline. This is one logical queue with
several journals; delivery is at least once, with no global ordering.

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
   rows. Use the same versioned key encoding on every peer. Resolve the
   expected owners from one assignment revision for this request.
2. **Dispatch locally or make one hop.** For a local owner, use the existing
   core-slot topic. For a remote owner, forward the fragment over authenticated
   OTAP with the verified tenant, intended logical shard and ownership
   generation. Use standard context transfer on topics and explicitly
   configured propagation on the peer connection. Authorize the sending
   peer for the tenant; a client header cannot assert that identity.
3. **Validate at the journal owner.** The receiving peer checks the name,
   tenant, assignment and local journal binding before dispatch to its slot.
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

**Moving a live input shard is a separate readiness gate.** For a planned
move, stop admissions for that shard at the old owner and settle in-flight
writes. Record the final accepted cut and fence the old owner at both
journal admission and integrator state advancement. Before activation the
successor must be able to restore the integrator's private checkpoint, its
required replay ranges and accepted tail, and account for pending output
and its receipts. A journal offset on an inaccessible PVC is insufficient.
If a core's journal serves several shards, the recovery plan must isolate
the moving shard or move the whole journal as a unit.

Only activate a successor grant after these conditions hold. If the old
owner crashes mid-move, reconcile the last durable transition; until the
fence and recovery cut can both be proven, leave the shard unavailable.
The choice of fencing and state-transfer mechanisms remains open. Stable
multi-node routing can ship before online migration. Moving a *publisher*
at a window boundary uses the existing [output handoff] and requires none
of this input-state movement.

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
