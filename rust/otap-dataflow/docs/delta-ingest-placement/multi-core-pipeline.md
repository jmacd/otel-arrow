# One mixed ingress, two integrators

[Placement RFC] | [Worklist], G1-G3 | [Input affinity]

**G1 deliverable:** send one mixed request to one endpoint and observe two
different owner journals, followed by two independently readable integrator
snapshots. The [input affinity] contract defines the key and admission rule;
this chapter specifies the engine wiring and the run that must demonstrate
them. This is a **planned example, not a runnable config in this tree**.
One process, two visible cores, separate durable journal paths and a local
fixture identity suffice. No peer, object store or Delta reader is required.

## What goes on each core

```text
one OTLP/gRPC endpoint -> authenticate -> partition by root metric name
                                                      |
pod-wide Assigner ---- same fixed map on both cores -> input router
                                                      |
                                                 ingest topic
                               +----------------------+------------+
                               v                                   v
                         port ingest-0                       port ingest-1
                         core 0 subscriber                   core 1 subscriber
                         journal 0                           journal 1
                         integrator 0                        integrator 1
                         snapshot 0                          snapshot 1
```

Declare one ingress pipeline with a metrics receiver, partitioner, router
and topic exporter. Let that ingress pipeline run on cores 0 and 1 behind
the **same** logical listener. Either worker can receive either name; do not
give the client per-name listeners. Verify one pod-wide Assigner installs
the same map on both workers. Routers hold an immutable view and bounded
in-flight outcomes, not an assignment policy, accumulator, or shared WAL.
Assignment setup and updates are control-plane work, not per-request I/O.

Declare two delivery pipelines. Use explicit `core_set` ranges 0-0 and 1-1,
not two copies of a pipeline balanced over both cores. Bind `ingest-0` to
core 0, writer 0 and journal 0; bind `ingest-1` to core 1, writer 1 and
journal 1. Each port has exactly one subscriber, feeding the
**real durable integrator** on that core. Both integrators use the same
minute rule, but own distinct journals, checkpoints, writer identities and
snapshot readers. Upstream writers A and B are sources, not names for these
two instances. A noop sink, a durable buffer in front of a counter, or one
integrator downstream of a merged queue does not demonstrate G1.

## Configuring the path

1. Use [the OTLP receiver] with a loopback gRPC listener, a verifier that
   supplies the authorized tenant, and `wait_for_result: true`. That option
   waits for the immediate downstream outcome; it works here only if the
   outcome chain reaches the journals. Keep non-metrics off this path and
   convert input to OTAP for the metric-root split. The partition node is
   existing configuration:

   ```yaml
   type: processor:partition
   config:
     signal_type: Metrics
     partition_by: {opl_expression: name}
     partition_header_name: part.metric_name
   ```

2. Resolve `(tenant, part.metric_name)` under the [fixed map][input affinity].
   The router writes a single internal `ingest_slot` for the fragment, never
   a caller-selected port. For tenant `acme`, `requests` selects `ingest-0`
   and `errors` selects `ingest-1`. The input point's attribute set, source
   writer and event time have no part in this choice.
3. Use **proposed** [RFC 0006, upstream PR #4421] for the in-process
   `ingest` topic's `context.transfer`, conditional dispatch and receiver
   `subscription.port`. Transfer `tenant` in the `authorized_identity`
   domain, `part.metric_name` in `transport_header`, and `ingest_slot`
   as a router-written `transport_header` field. Do not capture client headers
   under the internal names. Require all three fields at topic export
   (`context.export`, `required: true`); reject absent, wrong-domain or
   ambiguous values. Import the verified tenant as identity, not as a
   generic text header.
4. Dispatch **before merging**: match `ingest_slot` to `ingest-0` or
   `ingest-1` with no default port. Name that exact port on the corresponding
   subscriber. Reject unwired ports and duplicate owners at startup.
   Balanced delivery *within* a port with only its pinned owner is fine;
   balancing or broadcasting *between* integrators breaks single ownership.
   The subscriber checks the fragment and map against its own slot before
   journal admission. Required context must also survive journal replay.
5. Set finite queue and outcome capacities, `on_full: block`, downstream
   outcome tracking and `ack_propagation.mode: auto` on the topic. Carry
   each owner's durable admission outcome back through the topic and the
   partitioner's join to the client. A successful topic publish alone is
   never a durable response. Bound waits and propagate saturation, timeout
   or owner refusal without sending the fragment to a spare core.

**Integration boundary.** The [topic example], [core allocation] policies,
partition node, topic ACK bridging and Quiver exist today. The proposal in
PR #4421 is not an implemented interface to assume for this example. G1 must
integrate its context transfer/port semantics, the fixed-map router, owner
checks and the external [metrics integrator] with a snapshot reader. It
must ship the fixture and show the outcome chain working; a YAML parse or
a topic enqueue is not that evidence.

## Planned run and snapshot oracle

Ship a config named `delta_ingest_two_core.yaml` beside the [topic example]
and a companion fixture driver with a mixed input and expected reads. The
driver must use the actual receiver and both integrators' snapshot readers,
not pre-partitioned sends or values calculated from log lines. The planned
commands below start the engine and then exercise it from another terminal,
both in the OTAP Dataflow workspace; the named artifacts are deliverables,
not existing commands to try on this branch:

```powershell
df_engine --config .\configs\engine-conf\delta_ingest_two_core.yaml
```

```powershell
python .\configs\engine-conf\fixtures\delta_ingest_two_core\exercise.py
```

Start with two empty, separately identified journal paths. Provision the
fixture's local verifier/credential for tenant `acme`; record the map version,
slot/core/volume/writer bindings and the two snapshot heads. Wait for both
subscribers and journals to be ready before sending. Keep the fixture's
minute open for revisions: use a controlled clock, or anchor the fixture at
a recent UTC minute and print that anchor for comparison. In the example
below the window is `(12:04, 12:05]`, with each source's cumulative counter
epoch opening at zero at 12:04.

Configure each reader to keep `service` and `route` and to show the
revision-aware count for each minute. For A and B, use the same resource,
scope, sum descriptor, `service=api, route=buy` attributes, start/end
timestamps and flags. Set their `__spatial` to A and B respectively; use integer
`__temporal` revisions 1 and 2. Include an `errors` point for the same
minute with value 1. For a second `requests` attribute set (`route=health`),
have A and B each report 4. Attach an exemplar to a point and compare
the recovered joins at the journals, even if the reader drops exemplars.

| Send to the same endpoint | Read core 0: `requests`, `route=buy` | Read core 1: `errors` |
| --- | --- | --- |
| One batch: A=4 and B=3 at revision 1, plus the health points and `errors` | 7 | 1 |
| B revises its original minute to 5 at revision 2; retain the interval | 9 | 1 |
| Resend B's identical revision 2 in a differently ordered batch with `errors` | 9 | 1 |

Pin a published snapshot for each read *on its owner*, after that owner
has evaluated the corresponding input. For the retry, wait for the input
cutoff to be processed, not necessarily a new snapshot version. Compare
minute totals from the same opening, not successive reader deltas: B's
correction changes the total by **2**, not by another 5 or 9. `route=health`
must read 8 independently. No `errors` may occur in core 0's journal or
snapshot, and no `requests` in core 1's. Summing two partial snapshots to
get the expected 7 would hide an affinity bug.

Then exercise the following gates with bounded waits on actual state,
not sleeps:

- **Different ingress workers.** Send successive readings via distinct
  receiver workers (verify the worker IDs, or control the worker dispatch
  in the harness). Check the same owner IDs, complete parent/child joins
  and `7 -> 9 -> 9` on a fresh fixture. The client never names the owner.
- **Admission barrier.** Pause slot 1 immediately before its durable append.
  Once slot 0 confirms persistence, observe the parent is still pending.
  Release slot 1 and observe one success. Repeat with slot 1 refusing or
  the queue saturated: bounded backpressure or NACK, never success or a
  write of `errors` to slot 0. Retry after recovery; slot 0 may replay an
  already admitted fragment without a second metric effect.
- **Bad metadata.** Omit the verified tenant but send a `tenant` header:
  reject before either journal changes. In separate fragment-level probes
  remove the partition header, substitute `errors` on a `requests`
  fragment, or mark it `ingest-1`. Expect NACK and no journal admission
  for that fragment. Another valid fragment already admitted is not undone.
- **Restart.** Stop and restart with the same map, volumes and bindings.
  Read the recovered 9, then send A=6 and B=5 for 12:06 with unchanged
  epoch starts. The next `route=buy` minute contributes **2**, not 11.
  Remove an owner volume on a separate run: startup or delivery must fail
  rather than silently initialize a fresh baseline.

## Extensions after G1

**G2: independent output (C receipts and D output routing).** Add a separate
topic downstream of the snapshot readers. Split by verified tenant, output
metric name and aligned window; resolve the rule generation, grid and window
end to the retained logical destination. Carry the tenant, destination and
association with the source snapshot delivery across that topic. Preserve
the output points, including `__spatial` and `__temporal`, and dispatch
on the internally selected `write_slot`. Stateless output routers share a
publisher map; they may publish locally or send one
authenticated hop to a peer. Topic transfer is not network propagation:
configure peer authentication, tenant authorization and the return path
separately. The peer publishes at the resolved destination or refuses; it
does not forward again. See [Parquet publication] and [receipts and replay].

Move only the preferred publisher after 12:05. Send a correction for 12:05
at 12:08 and an adjacent window ending at 12:06. The correction must appear
in the old period, the adjacent window in the new one; the [snapshot query]
at a confirmed manifest cut must agree with the integrator's corresponding
read. Withhold a commit: the output remains replayable, and a pre-commit
rejection reaches the output reader as a NACK. Neither event changes the
ACK already returned for journal admission.

**G3: another ingestor (D peer control and input handoff).** Resolve the same
input shard first to a peer and then to its local slot. Alternate receiving
pods for the fixture; require the same single owner and `7 -> 9 -> 9`.
If that owner fails, backpressure or retry there until safe recovery. Do
not enable reassignment until the old owner is fenced and the successor
can restore its checkpoint and accepted journal tail. A G2 publisher move
proves none of these things. See the [peer Assigner] and [routing and handoff].

[Placement RFC]: ../../rfcs/0000-delta-ingest-placement.md
[Worklist]: ../delta-ingest-placement-worklist.md
[Input affinity]: ingress-affinity.md
[the OTLP receiver]: ../../crates/core-nodes/src/receivers/otlp_receiver/README.md
[RFC 0006, upstream PR #4421]: https://github.com/open-telemetry/otel-arrow/pull/4421
[topic example]: ../../configs/engine-conf/topic_multitenant_isolation.yaml
[core allocation]: ../configuration-model.md#core-allocation
[metrics integrator]: https://github.com/jmacd/otel-arrow/blob/527f58dfa2404138c8d2380730fa0be4c37d3312/rust/otap-dataflow/rfcs/0000-metrics-integrator.md
[Parquet publication]: parquet-publication.md
[receipts and replay]: receipts-and-replay.md
[snapshot query]: snapshot-queries.md
[peer Assigner]: peer-assigner.md
[routing and handoff]: routing-and-handoff.md
