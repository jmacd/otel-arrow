# Delta ingest placement: design and implementation worklist

The [placement RFC] connects a cluster of [metrics integrators] to shared
storage. This worklist starts at the integrator's **output**. Development can
proceed with recorded OTAP batches while the integrator is under development.
The first useful delivery is a single Parquet publisher and an independent
Delta reader. Routing comes later and must give the same query result.

```text
integrator A -> output reader -> local router ---- local Parquet publisher
                                      \--- OTAP -> peer B's publisher
output reader <- durable receipt <--------------- Delta publication
query worker  <- published manifest + payloads <- shared storage
peer reports  -> embedded Assigner -> versioned map -> both routers
```

## Contracts and dependencies

| Work | Deliverable | Depends on |
| --- | --- | --- |
| A1-A2 | Point identity, window destinations, reference inputs | Integrator output contract |
| B1-B3 | Optional Delta mode in the [Parquet publication plan] | A fixtures; no cluster |
| C1-C2 | Remote receipt, ambiguous commit recovery, reader | B publication boundary |
| D1-D2 | One-hop routing and peer-operated Assigner | A destinations; C receipts |
| E1-E2 | Window-aligned moves, failover and restart | C and D |
| F1-F2 | Operator inspection and adoption criteria | Measurements from B-E |
| G1-G2 | Runnable multi-core ingest example, reused across peers | Integrator output, C receipts, D routing and [RFC 0006] topic transfer/dispatch |

### A. Specify the metric and its destination

- [ ] **A1. Freeze a reference fixture.** Capture two spatial writers for the
  same resource/scope/metric and minute, with retained attributes, start/end
  timestamps, flags and revisions. Use the integrator example: A reports 4;
  B reports 3, then corrects to 5; resend B's correction in a different
  batch. A revision-aware read yields 7, then 9, then 9. Two distinct spatial
  writers reporting identical values must still both count. Include a parent
  metric, its points and their attributes so a broken join changes the result.
- [ ] **A2. Define routing inputs.** Choose a stable hash and canonical typed
  key inside the authenticated tenant. Name the rule grid/generation and the
  window end used to select the destination. Split mixed windows/shards while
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

- [ ] **G1. Run one pod on two cores.** Deliver an engine config alongside
  the [topic examples], a fixed input, a `df_engine --config` invocation and
  a query with expected results. Start with a local Delta store. Use a real
  integrator per core, one pod-wide Assigner and routing workers on both
  cores. The Assigner consumes load reports from both cores and publishes one
  versioned map; routers read that map without sending pdata through the
  Assigner. Core slots are local destinations, not Kubernetes pods in Dicer.

  ```text
  core 0: source A -> integrator A -> partition by metric name -+
  core 1: source B -> integrator B -> partition by metric name -+
                                                               v
                       aligned topic, one balanced group of routers
                               router 0       router 1
                                   \           /
                          consult the same assignment
                                      |
                          publish topic, dispatch by slot
                         /                              \
              port write-0, core 0             port write-1, core 1
                 Parquet publisher                Parquet publisher
                         \                              /
                               Delta manifest
  ```

  Keep each input contributor on its integrator for the run, with distinct
  persistent writer identities and Quiver paths. Load balancing is safe
  between **stateless routers** after evaluation. It does not choose which
  integrator owns a cumulative baseline or which publisher gets a shard.
  Partition aligned output by `name` with `processor:partition`; resolve
  `(verified tenant, metric name, output window)` before choosing a slot.
  Give each write port exactly one receiver pinned to its intended core.

  Use the standard [RFC 0006] topic `context.transfer` contract, proposed in
  upstream PR #4421, rather than an application envelope. In the example:

  | Field | Producer and use across the topic |
  | --- | --- |
  | `tenant` | Use single-tenant integrator output in the fixture. Export the verified `authorized_identity` entry and restore it in that domain. A client header cannot supply this identity. |
  | `part.metric_name` | The partition processor produces this `transport_header` entry. The router consumes it; timestamps, `__spatial` and `__temporal` remain on the OTAP points. |
  | `write_slot` | The router stamps this internal entry after lookup. Topic dispatch matches it to `write-0` or `write-1`; subscribers use `subscription.port`. |

  Let declared consumers drive transfer where possible. Set `required: true`
  for tenant and metric key in the aligned topic exporter's `context.export`.
  Omit the tenant in one fixture: it must get a permanent NACK, not reach
  either writer. Dispatch before a merge can discard the keys; omit a
  catch-all write port. On replay derive the route again from the retained
  tenant, metric and window rather than treating an old slot as authority.
  Topic transfer is local; configure outbound OTAP header propagation and
  peer authentication separately. Use bounded queues with `on_full: block`,
  request downstream outcomes, and enable topic `ack_propagation.mode: auto`
  on both hops. Only the publisher's confirmed commit completes the output;
  neither enqueue nor context transfer is a receipt.

- [ ] **G2. Demonstrate scaling and peer handoff.** Send `requests` from both
  integrators to `write-0` and a second metric to `write-1`. Inspect the two
  publishers to show the assignments, then read the Delta result: the A1
  minute goes from 7 to 9 and stays 9 on retry. Withhold the commit and
  observe an outstanding output at its originating integrator; reject a
  publication before commit and observe a NACK across both hops. Run the same
  input with one and two routing workers: the resolved metric values match.
  Repeat with two peers, using the same local pipelines and the D1 OTAP hop
  for a remote destination. Move `requests` after 12:05 and replay its late
  correction. It must still be readable in the original window without
  moving an integrator's state. The deliverable is the runnable recipe and
  these observations once the proposed components land.

## Scope decisions

Pass through distinct metric descriptors by default. If operators opt into
manifest validation, key declarations by resource, scope and metric name and
surface conflicts to the writer. That catalog is separate from the Delta
manifest that makes files visible. Exclusive processing ownership, movement of
integrator state, and an ordered feed of every integrator commit (including
empty ones) are different contracts. None is needed for the A1 fixture.

[placement RFC]: ../rfcs/0000-delta-ingest-placement.md
[Parquet publication plan]: delta-ingest-placement/parquet-publication.md
[metrics integrators]: https://github.com/jmacd/otel-arrow/blob/527f58dfa2404138c8d2380730fa0be4c37d3312/rust/otap-dataflow/rfcs/0000-metrics-integrator.md
[RFC 0006]: https://github.com/open-telemetry/otel-arrow/pull/4421
[topic examples]: ../configs/engine-conf/topic_multitenant_isolation.yaml
