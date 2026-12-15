# SDK identity and liveness conventions

This proposal uses a standard OpenTelemetry SDK, its periodic metric reader
and OTLP export. It requires an explicit liveness instrument, not a modified
SDK or a scrape endpoint. A successful observation shows that the SDK's
metric path reported, not that requests succeeded or every signal arrived.

## Name what discovery can expect

The [roster](roster-publisher.md) and the receiver must independently derive
the same **subject** before joining any descriptions:

```text
subject = (verified tenant, cluster, k8s.pod.uid, configured slot)
example = (acme, west, p7, api)
```

Bind tenant and cluster to the authenticated ingestion route. Verify workload
identity against trusted deployment metadata; reject conflicting claims.
Supply `k8s.pod.uid` from `metadata.uid` via the Kubernetes Downward API and
set container identity in the deployment. Use the same identifying Resource
attributes for metrics, traces and logs. Let the roster supply mutable
descriptions such as team at event time. Do not match on IP, pod name,
`service.name`, job, or a random ID the roster cannot predict.

Declare one slot mapping on both sides:

| Deployment | How to derive the slot | Count |
| --- | --- | --- |
| One SDK per pod | Configured constant `pod` | One, even with several selected ports |
| One per participating container | Exact `k8s.container.name` | `api` and `worker` can contribute two |
| Several in one container | Enumerate slots in deployment configuration and supply each SDK its own Resource attribute, e.g. `example.sdk.slot` | One per declared slot, not one per observed writer |

If the roster cannot enumerate a proposed mapping, report it as unsupported.
Do not infer the expected count from who has already reported. Keep unmatched
telemetry for diagnosis; do not let it add subjects or satisfy another slot.

The **writer epoch** distinguishes running incarnations of a slot. For
example, generate a fresh `service.instance.id` at process start and keep it
stable across export retries. If that ID persists across restarts, supply a
separate per-start epoch. Retain the full writer and metric stream identity
for integration. Resolve epochs independently, then count a subject at most
once even if old and new reports overlap. Diagnose unexpected concurrent
writers. Reuse of a pod name with a new UID creates a different subject.

## Produce periodic evidence

Configure the accepted metric name, instrumentation scope, type, unit and
cadence per slot. Choose one of these policies:

- **Heartbeat:** register an [ObservableGauge][api] whose callback observes
  `1` once per collection, unit `1`, even when the application is idle.
  `heartbeat` is an illustrative name, not an OTel standard or SDK default.
  Export each observation even when the value has not changed.
- **Uptime:** reuse a conforming [process.uptime][uptime] Gauge if available,
  or observe elapsed seconds from a monotonic process clock in a callback.
  Keep the original measurement times and precision. A single positive
  reading does not establish advancement.

For example, attach a periodic exporting metric reader to the MeterProvider
and collect every 15s. Choose allowed silence `D = 60s` to leave room
for startup, missed collections, scheduling jitter and export delay. Budget
for two readings with uptime. Keep the callback independent of request
traffic, sampling and network I/O. An idle tracer owes no spans.

Example decoded OTLP metric, using relative seconds for `TimeUnixNano` and
shortened IDs. The route is verified separately, not trusted Resource data.

```text
route: tenant=acme cluster=west
Resource: k8s.pod.uid=p7 k8s.container.name=api service.instance.id=e1
Scope: example.liveness
Gauge: name=heartbeat unit=1
  point: time=15 value=1
  point: time=30 value=1
```

## Decide freshness by event time

At evaluation time `t`, the [rule](recording-rules.md) considers observations
in `(t-D,t]` at or after the start of continuous selection. Use the point
timestamp, not the receiver's clock or the time of a retry. A future point
cannot qualify early. Preserve timestamps across batching. Ignore exact
duplicates. A point flagged as having no recorded value supplies no positive
evidence. Report conflicting values at one writer timestamp as ambiguous.

For heartbeat, one matching `1` in the window suffices. For uptime, order
readings by event time within each writer epoch. Look for a qualifying pair
of consecutive readings in the window. For elapsed time `dt` and uptime
change `du` in seconds, require `dt > 0`, `du > 0` and, for example,
`abs(du - dt) <= 2` for a configured two-second tolerance. A decrease starts
a new baseline; never compare across a reset or restart. A repeated value
alone cannot renew evidence. Qualifying evidence from an earlier epoch can
age out normally. Distinct epochs for one known slot count at most once.

While selected, fresh evidence gives `1` immediately. Without it, allow
initial grace while `t < selected_since + D`. At the deadline and thereafter
emit `0` only when the required roster and reporting inputs are covered.
Missing coverage or ambiguous identity is unknown, not measured silence.
Coverage must come from the ingestion path independently of SDK traffic.
Restarting a writer does not restart grace. Deselection ends the result;
the SDK need not send a final zero.

## Develop with a fixture reader

Feed the records above to an in-memory sink or decode captured OTLP from a
standard SDK. Pin the input, mark both paths covered, select `api` at time
zero and step a fake evaluation clock. No real waits or cluster are needed.

| Fixture, with `D = 60s` | Expected observation |
| --- | --- |
| No points | Pending at 59, zero at 60, even if the SDK never started |
| Heartbeats at 15 and 30 | One at 15 and 89; zero at 90, even if the 30 point is redelivered at 90 |
| Replace heartbeat with uptime `(time, epoch, seconds)` = `(15,e1,12)`, `(30,e1,27)`, `(45,e2,3)` | One at 45, zero at 75: only one point per epoch remains in the window |
| Add `(60,e2,18)` to that uptime fixture | One at 60 and 75; the overlapping pairs at 60 still count once |
| Select a new UID `p8` at 30, replay `p7` reports | No evidence for `p8`; its own deadline is 90 |
| Remove reporting coverage at the deadline | Unknown instead of zero |

[api]: https://opentelemetry.io/docs/specs/otel/metrics/api/
[uptime]: https://opentelemetry.io/docs/specs/semconv/system/process-metrics/
