# Delta ingest placement: design and implementation worklist

The [placement RFC] connects a cluster of [metrics integrators] to shared
storage. First demonstrate reliable delivery by metric name to an integrator
on the right CPU. Use the integrator's own snapshots to check the result.
In parallel, the single-publisher Delta work can use recorded OTAP output.
Neither requires a second peer or a new metric calculation in the router.

```text
ingress -> split by name -> owner core -> Quiver journal -> integrator
integrator snapshot -> output router -> local or peer Parquet publisher
output reader <- durable receipt <--------------- Delta publication
query worker  <- published manifest + payloads <- shared storage
peer reports  -> embedded Assigner -> versioned map -> both routers
```

## Contracts and dependencies

Each linked chapter specifies its component's inputs, outputs, failure
behavior and acceptance criteria. The checkboxes below track implementation;
the presence of a design does not mean that component is available.

| Work | Component design and required outcome | Depends on |
| --- | --- | --- |
| A1-A2 | [Ingress affinity]: intact metric families reach the right journal before ACK | Integrator contract |
| B1-B3 | Optional Delta mode in the [Parquet publication plan] | A fixtures; no cluster |
| C1-C2 | [Receipts and replay]: retain output until every required fragment has committed | B publication boundary |
| D1 | [Routing and handoff]: local or one-hop delivery to a logical destination | A destinations; C receipts; a static map suffices |
| D2 | [Peer Assigner]: one winning placement revision from peer proposals | Membership reports and a proven conditional storage operation |
| E1-E2 | [Routing and handoff]: window-aligned moves, failover and restart | C and D |
| F1-F2 | [Operations]: explain delays locally and compare placement with always-local export | Measurements from B-E |
| G1 | [Multi-core pipeline]: CPU sharding before journal admission | A fixtures, integrator and [RFC 0006] topic transfer/dispatch |
| G2 | [Multi-core pipeline]: attach independently routed Parquet publication | G1, C receipts and D output routing |
| G3 | [Multi-core pipeline]: route input across ingestor peers | G1 and recoverable input ownership |
| H1-H2 | [Snapshot queries]: pinned single- and multi-shard reads; one recording-rule fixture | B-C publication, shard history and integrator seal metadata |
| I1 | [Distributed ingest]: one self-managed ingest queue across nodes | G3 peer routing; safe input handoff before live moves |

### A. Specify the metric and its destination

- [ ] **A1. Freeze a reference fixture.** Capture two spatial writers for the
  same resource/scope/metric and minute, with retained attributes, start/end
  timestamps, flags and revisions. Use the integrator example: A reports 4;
  B reports 3, then corrects to 5; resend B's correction in a different
  batch. A revision-aware read yields 7, then 9, then 9. Two distinct spatial
  writers reporting identical values must still both count. Include a parent
  metric, its points and their attributes so a broken join changes the result.
- [ ] **A2. Define the two routing keys.** Map the authenticated tenant and
  exact input metric name to a logical shard. Its assigned core stays stable
  across requests, batches, revisions and restarts. On the separate output
  path, name the rule grid/generation and window end used to select the
  destination. Split mixed windows/shards while
  preserving child rows. A restarted router must compute the same destination
  from a retained point without using the arrival time or the handling pod.
  Keep the publishing peer's identity out of metric labels.

### B. Publish from one node

- [ ] **B1. Prove the Kernel adapter.** Use a pre-provisioned table on a local
  file store, an existing OTAP payload and a pinned `delta_kernel` release.
  Stage a real file, commit it, and read it from a fresh snapshot. Record the
  required schema conversions, Arrow/object-store versions and cloud backend
  prerequisites. Plain `exporter:parquet` keeps its existing dependencies and
  behavior when Delta support is off.
- [ ] **B2. Publish a complete OTAP group.** Implement the file metadata
  handoff and manifest visibility boundary in the [Parquet publication plan].
  Interleave two publishers and fail one after a child table commits. A
  reader pinned to the prior manifest sees neither partial data nor rows
  borrowed from the other group. Verify joins across `_part_id` rollover.
- [ ] **B3. Exercise the storage backend.** Repeat B1-B2 against the chosen
  cloud store with the exporter's credential capability, partitioning and
  file-size targets. Verify atomic log creation under competing writers.
  Reject unsupported schemas, table features and committers at startup;
  never silently fall back to raw Parquet.

### C. Establish the return path

- [ ] **C1. Carry completion across batching.** Track publication groups
  through fan-out and file coalescing. A remote receipt covers only committed
  fragments; keep the output replayable until all fragments are accounted
  for. An integrator's local admission ACK and its private Quiver recovery
  bookmark remain independent. Cap pending bytes, receipts and waiters; a
  full queue returns backpressure.
- [ ] **C2. Recover an ambiguous publication.** Persist intent before the
  first attempt; crash before file close, between table commits, after
  manifest commit, and before returning the receipt. Resume by stable
  publication identity. Read an old and a new snapshot from an independent
  process; neither read may mix cuts. A lost receipt, an actual new point
  revision and a fresh sender retry are three different cases.

### D. Operate the Assigner with peers

- [ ] **D1. Ship the one-hop path.** Start with a static map and two peers.
  The router passes a logical destination and output to a local publisher or
  sends them to an authenticated peer. The receiving peer writes there or
  refuses with a retryable error. A receipt travels back the same hop. Stop
  the preferred peer: a healthy authorized peer can publish to the same
  location. Reject cross-tenant destinations and client-supplied storage URLs.
  Specify whether the router needs a structured receipt on the wire or a
  batch success delayed until commit; a stream-local OTAP batch number is
  sufficient for correlating a reply, not for restart recovery.
- [ ] **D2. Publish the map.** Give each StatefulSet peer a distinct
  incarnation, readiness, idle heartbeat, backlog and file-fill report.
  Any peer may propose a successor to the last committed map. Exercise two
  simultaneous proposals based on the same revision: one wins, the other
  rereads. Prove the compare-and-publish operation on the actual backend;
  successful blind appends to the telemetry table do not prove this.
  A late heartbeat from an old incarnation must not revive it.

### E. Move work on a window boundary

- [ ] **E1. Schedule and replay a move.** Use adjacent minute windows ending
  at 12:05 and 12:06. Move publication after 12:05. Send both windows in one
  batch; deliver the earlier minute's next revision at 12:08 via the new
  peer. It must still be discoverable with the earlier period. Repeat after
  a router restart and with a stale map on the old peer. Retain the history
  needed for accepted lateness and retries; an unresolvable old destination
  is an explicit failure, not a write into today's shard.
- [ ] **E2. Exercise graceful and abrupt departure.** Drain B's old backlog
  while A publishes new windows; then repeat with B unavailable before and
  after a remote commit. Distinguish replayable local output, confirmed remote
  data and output waiting for a retained volume. A placement change transfers
  neither live accumulator state nor responsibility for another pod's WAL.

### F. Make the cluster operable

- [ ] **F1. Expose a local explanation.** Given a shard and window, show the
  known map revision, preferred and actual publisher, pending output age,
  publication ID and last confirmed manifest version. Distinguish a stale
  map, an unreachable peer, a blocked file close and an unknown commit
  outcome even during a storage outage. Keep per-point keys out of metric
  labels. A future CLI or OpAMP action requests the same conditional move.
- [ ] **F2. Compare with always-local export.** On the same input measure
  rows/bytes per file, files and commits per minute, forwarding bytes, receipt
  latency and spool pressure. Include an idle shard and one hot shard. Choose
  minimum file size, maximum wait, move hysteresis and report intervals from
  these results; keep local publishing when forwarding has no benefit.

### G. Ship a runnable multi-core pipeline

- [ ] **G1. Route before the journal on one ingestor.** Deliver an engine
  config alongside the [topic examples], a mixed input, a `df_engine --config`
  invocation and expected snapshot reads. One pod-wide Assigner supplies a
  fixed map to stateless routers on both cores. Pin one topic subscriber,
  integrator identity and Quiver journal to each input slot. No Delta store
  is needed for this example.

  ```text
  one receiver, mixed requests + errors from sources A and B
          -> processor:partition (metric name) -> router consults shared map
                    -> ingest topic, port ingest-0 -> core 0 journal/integrator
                                    port ingest-1 -> core 1 journal/integrator
  ```

  Use `signal_type: Metrics`, `partition_by: {opl_expression: name}` and
  `partition_header_name: part.metric_name`. Map `requests` to `ingest-0`
  and `errors` to `ingest-1`. Points for different attribute sets of
  `requests` travel together with their parents and children. The integrator
  distinguishes their contributors; the router does not aggregate them.

  Use the [RFC 0006] topic `context.transfer` contract for the verified
  `tenant` (`authorized_identity`), `part.metric_name` (`transport_header`)
  and the internally selected `ingest_slot`. Dispatch before merging; each
  `subscription.port` has exactly one owner. Require the tenant and key at
  topic export. A missing tenant must NACK before admission. Use bounded
  queues, `on_full: block`, downstream outcome tracking and
  `ack_propagation.mode: auto`; a balanced subscription across integrators
  would break affinity.

  Send the A1 inputs through the same receiver, then through different ingress
  workers. Verify by journal and snapshot that only core 0 evaluates
  `requests` (7, then 9, still 9 after retry) and only core 1 evaluates
  `errors`. Delay one journal: a mixed request must not get a durable success
  until both fragments are accepted. Restart with the same map and volumes;
  subsequent readings must continue on the original baseline. A failed
  owner must not cause another slot to silently start a new baseline.

- [ ] **G2. Attach output publication.** Route the aligned snapshot outputs
  over a separate topic by `(tenant, output metric name, window)`. Stateless
  routers share the publisher map; `write_slot` dispatches to a local
  publisher or the D1 OTAP path to a peer. Carry required metadata over
  topics and configure the authenticated network hop separately. Move only
  the publisher after 12:05. A late revision still updates the old period
  and the Delta reader agrees with the snapshot. Withhold a commit: the
  output remains replayable while already admitted input stays acknowledged.
  Reject before commit and observe a NACK at the integrator's output reader.

- [ ] **G3. Extend input routing to a cluster of ingestors.** Resolve the
  same name shard first to a peer, then to that peer's CPU-local journal.
  Alternate the receiving pod for successive readings and verify one input
  owner and the same result as G1. Start with stable ownership. Before
  enabling input reassignment, demonstrate recovery of accepted input and
  integrator state at the new owner with the old owner fenced. A publisher
  move from G2 is not evidence that an input shard can move safely.

### H. Read and record across shards

- [ ] **H1. Read a retained cluster snapshot.** Give the DataFusion reader
  one manifest token. Look up a single series, then select two metric names
  across a placement change. Open each referenced payload table at its own
  version; apply exact predicates and reconstruct OTAP joins within `_part_id`.
  Report an expired token or missing referenced file as an error. Verify that
  two points one nanosecond apart remain distinct after the Delta round trip.
- [ ] **H2. Record an error ratio.** Put `requests` and `errors` on separate
  shards for `service=api`. Publish 100 requests for the window ending at
  12:05. Delay the errors seal: the rule must wait or report incomplete
  coverage. Then publish an explicit empty seal. At that token, ordinary
  vector matching yields no ratio; a separate observed zero would yield 0.
  Under a revision-aware policy, publish a late count of 2 errors. The new
  token yields 0.02, and replaying the old token still yields no sample.
  Re-evaluating the same rule generation, boundary and input token must
  not append another logical result. Use recorded publications to exercise
  this contract before depending on a PromQL front end or a live cluster.

### I. Distributed mode (future)

- [ ] **I1. Scale the self-managed ingest queue from cores to nodes.** The
  [distributed ingest] design extends CPU-local admission across peers. A
  sender could use any node. The peers would run the [Peer Assigner] and use
  the same `(tenant, metric name)` key to select the shard. Ownership may
  change only between aligned windows: late points and retries use the
  owner for their event-time window, even after a move.
  Local traffic would use the existing topic dispatch; remote traffic would
  make one authenticated OTAP hop before using that same dispatch. The
  acknowledgment rule would stay the same: every fragment must be durable
  in its owner's journal before the sender receives success.

## Scope decisions

Pass through distinct metric descriptors by default. If operators opt into
manifest validation, key declarations by resource, scope and metric name and
surface conflicts to the writer. That catalog is separate from the Delta
manifest that makes files visible. Name-only input sharding requires no
point-level split. Subdividing a hot name by selected typed point attributes
would require point-level partitioning and a versioned affinity policy.
Live input-state migration and an ordered feed of every integrator commit
(including empty ones) are outside the first CPU-sharding example.

[placement RFC]: ../rfcs/0000-delta-ingest-placement.md
[Ingress affinity]: delta-ingest-placement/ingress-affinity.md
[Parquet publication plan]: delta-ingest-placement/parquet-publication.md
[Receipts and replay]: delta-ingest-placement/receipts-and-replay.md
[Peer Assigner]: delta-ingest-placement/peer-assigner.md
[Routing and handoff]: delta-ingest-placement/routing-and-handoff.md
[Operations]: delta-ingest-placement/operations.md
[Multi-core pipeline]: delta-ingest-placement/multi-core-pipeline.md
[Snapshot queries]: delta-ingest-placement/snapshot-queries.md
[Distributed ingest]: delta-ingest-placement/distributed-ingest.md
[metrics integrators]: https://github.com/jmacd/otel-arrow/blob/527f58dfa2404138c8d2380730fa0be4c37d3312/rust/otap-dataflow/rfcs/0000-metrics-integrator.md
[RFC 0006]: https://github.com/open-telemetry/otel-arrow/pull/4421
[topic examples]: ../configs/engine-conf/topic_multitenant_isolation.yaml
