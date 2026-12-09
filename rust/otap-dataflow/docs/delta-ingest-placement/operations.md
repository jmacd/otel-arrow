# Explaining placement and deciding when to use it

[Placement RFC] | [Worklist], F1-F2

An operator investigating a late minute needs to know whether the owner
accepted the input, the output is waiting for a receipt, or a reader is
waiting for another shard. Those are different kinds of progress. This
chapter proposes local inspection semantics and adoption criteria, not an
existing CLI, endpoint or set of emitted metrics.

## F1: Explain one shard and window without a storage call

Given an authorized tenant, logical shard, grid and window end, a peer
should return a read-only explanation from its cached map, local journal
and output state, last peer reports, and observed receipts or coverage.
Index retained evidence by destination and window; keep the latest
transition and a bounded history, not every point. Inspection must not
wait on an object-store list, a remote process or a healthy telemetry
exporter. Snapshot counters on the owning core and copy summaries off the
data path. Bound lookups, response size and concurrent inspectors.

Return the observing peer and incarnation, observation time, age and source
of each fact. Distinguish `unknown`, `not observed here` and `expired` from
a known empty queue or sealed empty interval. Show last-known evidence as
such through an outage. On restart, recover durable facts from the local
volume; do not reconstruct an unobserved remote outcome from a heartbeat.

| Question | Required local evidence |
| --- | --- |
| Did the CPU owner accept the input? | Input map revision, expected peer/slot and journal identity, queue pressure and last durable admission observed from the owner. For a split request distinguish admitted and waiting fragments. Topic enqueue is not journal acceptance. |
| Where is the evaluated output? | Source snapshot cut, logical window destination, retained volume, replayable bytes and oldest pending age. Report the stage: queued, forwarding, file open/closing, publishing, or waiting for the receipt. |
| Why this peer? | Committed map revision used and effective period, preferred versus actual publisher and incarnation, fallback/refusal reason, last map refresh and last ready/idle report ages. Distinguish a stale map from a failed hop under a fresh map. |
| Is storage publication confirmed? | Stable publication ID and fragment coverage, last successful file close, payload versus manifest commit state, last confirmed manifest table/version for this publication if known, and receipt delivery state. An unanswered commit is unknown, not failed. |
| Can a rule read this window? | Last observed read token, expected versus sealed input shards, source cuts, gaps or missing publications. One manifest receipt is not a cluster-wide seal. If no reader evidence is cached, say so. |

For example, the sender may know "preferred B at revision 17; sent to B;
waiting 40 s for receipt; commit outcome unknown here". Only B may know
that file close is blocked before the first transaction. If a manifest
was committed but its reply was lost, B's retained receipt or later lookup
by publication ID can resolve that uncertainty. Neither a timer nor the
last manifest version confirmed for *another* publication can resolve it.
See [input affinity], [per-core admission], [peer maps], [output routing],
[receipt recovery] and [read coverage] for the corresponding boundaries.

### Measure queues and boundaries, not individual tenants

Attach proposed measurements to their stable local entities (owner slot,
channel, publisher or reader), following the [system metrics guide]. Record
gauges for current levels, counters for transitions and histograms for
durations or sizes. Examples with distinct measurement boundaries:

- **Admission:** owner queue depth/capacity, bytes awaiting journal
  acceptance, admission failures, and dispatch-to-durable-admission latency.
- **Output:** spool used/limit bytes, oldest unreceipted output age, open
  files, close duration, outstanding commits and receipt waiters. Measure
  end-to-end receipt latency from output enqueue until all fragments have
  confirmed receipts, separately from storage commit latency.
- **Placement:** age since last successful map refresh and last report,
  conditional proposal conflicts, moves, local/forwarded bytes, hop refusals
  and retries. An idle heartbeat with zero work differs from no heartbeat.
- **Publication and reads:** closed rows/bytes per file, files and confirmed
  payload/manifest commits, ambiguous outcomes and resolutions, incomplete
  evaluations by reason, and age of the oldest required unsealed window.

Use only fixed entity context and small closed enums for measurement
attributes, e.g. `route=local|peer`. Do not label metrics with tenant,
metric name, series, shard/window, peer incarnation, publication ID, token,
path or raw error. For correlation, use access-controlled structured
`otel_*` events for transitions and sampled failures: record reason, stage,
map revision, expected/actual slot or peer, window, publication ID, source
cut and manifest version when known. Rate-limit repeated events and redact
payloads, credentials and sensitive identifiers. Metrics still count events
when detail is suppressed.

### Backpressure and safe recovery

Set finite limits in bytes and items for owner queues, retained output,
open files, in-flight publications, receipts and waiters. Expose both usage
and limit. A full stage blocks within its configured deadline or returns a
retryable refusal upstream. Never report success for a dropped fragment.
Output pressure may eventually throttle new input; it cannot revoke an
already durable input ACK or advance an output reader without receipts.

| Observation | Operator action and boundary |
| --- | --- |
| Input owner unavailable or journal full | Restore capacity or the original volume. Keep the affinity mapping; do not start a fresh accumulator on another core. Input reassignment needs fenced recovery. |
| Stale map or preferred publisher unreachable | Refresh off the ingest path. If historical destination and authorization are known, an authorized healthy peer may publish there; otherwise retain and retry. Never reroute an old window to today's destination. |
| File close stalled or storage unavailable | Check size/age flush limits, open files, disk capacity and backend errors. Throttle admission before exhausting spool; retain output and intents. Switching to plain Parquet is not a recovery mode. |
| Commit outcome unknown or receipt lost | Reconcile by stable publication ID with the manifest, then return the original receipt or resume verified missing work. If evidence or the volume is unavailable, report pending recovery; do not mint a fresh ID or delete files/WAL to clear an alert. |
| Receipt confirmed but read incomplete | Inspect the missing shard/cut at the reader's token. Repair publication of the missing coverage and evaluate a new token; never fabricate a seal or substitute zero. |

A planned drain stops new preferred work at the effective window boundary
and retains the old backlog until receipted. A future CLI or OpAMP request
must carry the expected map revision, destination and grid boundary; use
the same authorization and conditional proposal as the [peer maps] policy.
A conflict requires rereading and re-evaluating the move, not forcing it.
Changing publisher preference neither transfers a WAL nor fences an input
owner. Keep evidence through the retry, lateness and snapshot horizons.

## F2: Compare with always-local Delta publication

Replay the same recorded inputs, event times, retries and late corrections
through the same owner slots, schemas, commit mode, backend and file/flush
settings. Start with one ingestor writing locally. On the same multi-peer
topology compare always-local publishing with preferred-peer placement;
change only the output route. Include an idle shard, one hot name, and an
output shard fed by several integrators with distinct input shards. Measure
steady state, a window-boundary move, a peer failure, and drain to the last
receipt. Count small tail files and control traffic during idle periods.

Report rows and bytes per closed file (including the small-file tail),
files and payload/manifest commits per minute, forwarded and retried bytes,
receipt p50/p95/p99, peak spool bytes and oldest pending age. Compare
accepted throughput, owner CPU/admission latency, control-store operations
and time to drain. Normalize costs per admitted point and reconcile source
cuts, receipts and final read coverage; uncommitted output is not a saving.

Set a receipt latency budget and spool ceiling before comparing results.
Choose target minimum file size and maximum flush wait from the file-size
versus receipt-latency curve; age must flush a low-volume file even below
target. Choose report cadence, minimum sustained gain and move hysteresis
from observed control cost, failure detection time and churn. Adopt
forwarding only when it reduces small files/commits or relieves a measured
publisher bottleneck **within** the agreed budgets. Otherwise keep local
publication. File placement cannot cure a saturated input owner.

### Functional gates before interpreting performance

1. Delay one CPU journal in a split request: local inspection identifies
   the waiting slot and the request has no durable success yet. After
   admission, delay storage instead: the input stays acknowledged and
   output remains replayable under the configured caps.
2. Stop map refresh, refuse a hop, block file close, then lose a commit
   reply in separate runs. Without querying storage, distinguish the local
   last-known stage and observation age from an unknown remote outcome.
   Restore service and verify replay returns one logical publication.
3. Compare pinned reads across routes for the same logical source cuts,
   including a late minute after a move. Results and coverage must agree;
   manifest version numbers across separate runs need not. Exercise the
   sealed-empty versus observed-zero case in [read coverage]. A performance
   win cannot compensate for premature success or a changed metric.

[Placement RFC]: ../../rfcs/0000-delta-ingest-placement.md
[Worklist]: ../delta-ingest-placement-worklist.md
[input affinity]: ingress-affinity.md
[per-core admission]: multi-core-pipeline.md
[peer maps]: peer-assigner.md
[output routing]: routing-and-handoff.md
[receipt recovery]: receipts-and-replay.md
[read coverage]: snapshot-queries.md
[system metrics guide]: ../telemetry/metrics-guide.md
