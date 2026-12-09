# Proposed routing and window-boundary handoff

[Placement RFC] | [Worklist], D1 and E1-E2

An input router selects the one journal that can continue an integrator's
baseline. An output router places work that the integrator has **already
evaluated**. Moving that work from publisher B to A does not move the metric
writer, its checkpoint or a byte of its WAL. Start with a static two-peer
publisher map; the [peer Assigner] replaces map distribution, not the routing
or acknowledgement contract.

## Two dispatch contracts

| Stage | Before journal admission | After aligned snapshot output |
| --- | --- | --- |
| Input | Verified tenant, exact input metric name, intact OTAP metric subtree | Verified tenant, output metric name, rule grid/generation, aligned window end, source snapshot and its points or seal |
| Resolve | Name shard to fixed owner core slot; a cluster adds an owner peer lookup before that slot | Name to logical shard under its policy generation. `(tenant, shard, grid/generation, window end)` identifies the logical destination. Consult retained period history, then a preference for a physical publisher. |
| Dispatch | Only to that slot's journal/integrator. Missing owner: block within bounds or retry; no substitute baseline. | Select a local publisher or one authenticated peer. A different authorized publisher may write only to the same logical destination. |
| Complete | Durable-mode ingress success requires admission at **every** selected owner journal. Topic enqueue is not admission. | Output-reader success requires confirmed manifest coverage of **every** fragment. Input admission and the integrator's private recovery bookmark do not wait for, or prove, publication. |

Both routers split before dispatch and preserve OTAP joins. For tenant
`acme`, a mixed input of `requests` and `errors` goes to slots 0 and 1.
All attribute sets of `requests` stay together. For mixed **output**, split
points even within one metric when their destination windows differ. Keep
resource, scope, descriptor, points, attributes and child rows with valid
references in each fragment. Preserve both timestamps, flags, values,
`__spatial` and `__temporal`; never relabel the actual publisher as the
metric writer. Routing neither aggregates nor resolves revisions. On an
input topic, transfer the verified `tenant`, partition header
`part.metric_name` and internally selected `ingest_slot`. See
[input affinity] and the [multi-core pipeline] for input dispatch details.

## One-hop output request and reply

1. **Resolve before choosing a peer.** Use the integrator's grid and aligned
   event-time end, not arrival time, cumulative start, revision or map refresh
   time. Resolve the shard and its effective period using retained catalog
   history. A preference is just an endpoint hint; losing it does not change
   the destination. An authorized publisher derives storage bindings from
   its own configuration/catalog, never a URL supplied on the request.
2. **Record what is owed before sending.** The sender retains replayable
   output, stable delivery/fragment IDs, and each fragment's destination
   and source coverage across reconnect, restart and fallback. The publisher
   groups fragments for one destination and persists the publication ID and
   its fixed membership before any external write. A retry must be able to
   resolve the original publication via those fragment IDs if its reply was
   lost. Coalescing must not merge the senders' completion obligations;
   see [receipts and replay].
3. **Dispatch once per attempt.** Dispatch by `write_slot` to the local
   publisher or the one-hop OTAP path to the chosen peer. Carry the tenant
   binding, logical destination and effective period/revision, source
   writer/incarnation and commit, delivery/fragment IDs and coverage, and
   OTAP payload (or explicit seal). Include the publication ID on replay
   when known. Keep this routing metadata out of metric labels. Topic
   `context.transfer` does not traverse a network hop: authenticate both
   endpoints and authorize the sending identity for the asserted tenant
   and the receiver for the resolved destination.
4. **Publish here or refuse.** The peer validates scope, payload coordinates,
   history and identity. Reject cross-tenant batches, caller-supplied storage
   URLs and reuse of an ID for different contents. On drain, capacity limits
   or temporarily unavailable history, return a retryable refusal; **never
   forward** to a third peer. If only the preference is absent or stale, or
   the preferred peer is unreachable, the origin may publish locally if
   authorized or retry another authorized peer directly. Do not bypass an
   authorization failure. Resolve an ambiguous prior commit before a new
   append. Absence of the ID in one snapshot does not establish noncommit
   while the first attempt could still succeed. Use a proven idempotent
   retry for that ID or keep the intent pending.
5. **Return a durable result on the same hop.** Propose a structured reply:
   publication ID, confirmed manifest identity/version and covered fragments,
   or an explicit refusal/failure. This is a proposed peer protocol, not an
   existing OTAP receipt field. A stream-local batch number can match a
   live reply but cannot recover one after restart. A queue ACK, file close,
   or payload-table commit alone must not release output. Release the parent
   delivery only after all matching receipts arrive; keep other fragments
   pending on partial success. This is not end-to-end exactly-once delivery
   of fresh input requests. [Parquet publication] defines visibility.

## One move, three deliveries

Consider tenant `blue`, output name `requests`, shard 17 and minute grid
generation `g1`. Schedule the publisher move **after 12:05**. Keep the old
period inclusive of the window ending at 12:05; the first new window ends
at 12:06. All times below are on that grid, except the stated arrival time.

| Delivery | Resolved period and preferred peer | Observable result |
| --- | --- | --- |
| `(12:04, 12:05]` in one batch | Old period, initially B | Its fragment is published for `(blue, 17, g1, 12:05)`. |
| `(12:05, 12:06]` in the same batch | New period, A | Its fragment is published for `(blue, 17, g1, 12:06)`. Either may commit first; one receipt cannot acknowledge both. |
| At 12:08, A receives the next revision of `(12:04, 12:05]` | Old period, even if the current preference is A and B is gone | A may publish at the old destination. The source writer is unchanged; the correction is a new revision, not a replay of the first publication ID. |

A new router must resolve all three from retained coordinates and history.
An old peer with a stale **preference** may finish a validated publication
for the same destination. A stale catalog must not extrapolate an old layout
past a cutover: if layout depends on the period, cache only the interval
known to be immutable. Outside that coverage, refresh or retain and refuse;
never write into today's shard for want of history. Retain the mapping for
accepted lateness and retries, and keep history referenced by retained query
tokens. A [snapshot reader] at an older token sees the original cut; a newer
token can discover the correction in the old period without contacting B.

## Departure and recovery requirements

| Event | Required action and evidence |
| --- | --- |
| B drains | Stop preferring B for new windows. Let B finish admitted old groups or return a refusal for new requests. A can publish new windows while B drains; B's pending intents remain accounted for until confirmed. |
| B disappears before publication | For output retained at the sender, resolve the intent, then replay to the same destination via an authorized publisher once noncommit is established. If the only replay source is on B's retained volume, mark it waiting for that volume. Do not claim A owns B's WAL. |
| B disappears after commit but before reply | Look up durable evidence for the original ID, destination and coverage. Return the original receipt if confirmed; a timeout alone is not evidence of failure. If unresolved, keep pending rather than assign a fresh ID or acknowledge. |
| B restarts or the store stalls | With the same volume, resume unresolved intents including shards no longer preferred. Bound pending bytes, queues and waiters; backpressure or NACK when full. Report permanently lost replay data or expired history explicitly, never as success. |

**Live input reassignment is out of scope.** A safe successor needs a fence
enforced where input is admitted and owner state advanced, so the former
owner cannot continue as the current writer. It needs an integrator
checkpoint tied to a known journal position and must replay the complete
acknowledged tail beyond that position before opening the new owner. It must
account for in-flight admissions at the fence. A heartbeat expiry, Slicelet
observation, map revision or window boundary establishes none of these.
Until that contract is demonstrated, fail closed on unavailable input owners.
There is no live handoff algorithm here.

## Observable acceptance

- Start with local and remote publication using the same two-window batch.
  Hold one manifest commit: the parent output remains replayable, while the
  earlier durable input ACK stands. Reject a bad tenant or storage URL
  before any write. A refusal reaches the originating output reader; no
  second outgoing hop appears at the refusing peer.
- Run the three deliveries above with a restarted router and a stale map on
  B. Inspect manifest destinations, source identities and receipts; compare
  old/new pinned reads. Removing required history must yield an explicit
  unresolved destination, never a successful write to the new period.
- Drain B, then repeat with abrupt loss before and after the remote commit.
  [Operations] must distinguish replayable output, confirmed publication,
  unknown result and output awaiting B's volume. Stop the input owner as a
  separate case: no other journal accepts that shard or starts a baseline.

[Placement RFC]: ../../rfcs/0000-delta-ingest-placement.md
[Worklist]: ../delta-ingest-placement-worklist.md
[peer Assigner]: peer-assigner.md
[input affinity]: ingress-affinity.md
[multi-core pipeline]: multi-core-pipeline.md
[receipts and replay]: receipts-and-replay.md
[Parquet publication]: parquet-publication.md
[snapshot reader]: snapshot-queries.md
[Operations]: operations.md
