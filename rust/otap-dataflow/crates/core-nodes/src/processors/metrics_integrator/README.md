# Metrics integrator processor

## Metadata

- Type: `processor:metrics_integrator` (`urn:otel:processor:metrics_integrator`)
- Feature gate: `metrics-integrator`
- Stability: Experimental

## Overview

On one Linux pipeline core, this processor records `requests` by
`service`. The edge rule rolls ten-second StatsD cells into UTC minutes.
The regional rule rolls versioned one-minute edge deltas into five minutes.
The optional strict service profile resolves cumulative counters by writer
and publishes typed subtotals by resource `service.name`.
An input ACK confirms durable admission. The timer publishes at a cutoff
even after the last packet.

## Configuration

| Field | Requirement |
| --- | --- |
| `instance` | Stable name: 1-64 ASCII letters, digits, hyphens or underscores. |
| `spatial_id` | Optional writer name for intermediate readers: 1-64 ASCII letters, digits, dots, hyphens or underscores. Choose a name unique among the downstream inputs. |
| `incarnation` | Quoted decimal unsigned 128-bit writer incarnation. |
| `epoch_start_unix_nano` | Positive UTC boundary on the provisioned rule's grid. |
| `raw_capacity_bytes` | Finite raw-store budget large enough for the WAL and segments; the example uses 256 MiB. |
| `lateness` | Duration after each minute boundary before the writer may seal it. |
| `startup_timeout_ms` | Positive recovery timeout in milliseconds; default `30000`. |
| `max_snapshot_leases` | Optional limit from 1 to 65535 on concurrently pinned snapshots across all live routes. Omit to keep the reader private. |
| `push_reader` | Optional on the edge rule only. `output` names one connected port and its durable reader. `retry_delay_ms` and `ack_timeout_ms` are positive milliseconds (defaults `1000` and `30000`). |
| `opl_query` | Optional recording rule, at most 4096 bytes. Omitting both `opl_query` and `strict_service` selects the one-minute edge counter. |
| `strict_service` | Optional `{name, unit, inactivity_timeout}` selector for a provisioned cumulative service writer. The timeout must fit a positive number of nanoseconds. Incompatible with `opl_query`, `spatial_id` and `push_reader`. |
| `strict_service.max_output_epoch_age` | Optional positive whole-minute duration, for example `1h`. The first cutoff reaching this age becomes the next cumulative opening. Timer rollovers automatically reclaim eligible state after `lateness`. Omit for a single output epoch; set the policy at provisioning. |

```yaml
opl_query: |
  sums
  | where name == "requests"
  | aggregate every 1m by point.attributes["service"]
```

Use `aggregate every 5m` instead for the regional rule. It accepts unit `1`
monotonic integer delta sums in the `metrics_integrator` scope, with only
`service`, `__spatial` and `__temporal` point attributes. A new revision
contributes its delta; an identical retry adds nothing. The two rules use
different checkpoint profiles. See the [supported recording rules][rule].

Set `engine.state_dir` to a trusted absolute directory. Provision the named
instance once and use the same root, name, incarnation and epoch on restart.
Recovery completes before receivers start. Missing or incompatible state
and an existing writer lock fail startup. Stop the old pipeline before
starting its replacement.

With `max_snapshot_leases` set, recovery exports a read-only handle named
`instance` to this pipeline runtime. A host can [bind a snapshot route][pull]
without opening the store. Setting the limit alone opens no listening socket.

The first stamped publication persists `spatial_id` or assigns a UUID if
it is omitted. After that, omitting the option reuses the saved name;
changing it fails startup. A route with `source.intermediate: true` emits
the writer and point revision. Default readers keep their final labels.

With `push_reader: {output: region}`, declare `outputs: ["region"]` and
connect `record["region"]` to one destination, normally `exporter:otap`.
The writer sends sealed intermediate **deltas** on that port. First
registration starts at commit one unless an operator [registers the reader
at a retained cut][lifecycle]. Restart resumes at the saved position. Keep
the port name and logical destination stable; retire the reader before
removing its configuration. See [push delivery][delivery] for backpressure
and failure behavior.

## Examples

The [one-core configuration][config] receives packed DogStatsD counters on
loopback UDP and serves committed counts at `/metrics` (Prometheus or
OpenMetrics) and `/snapshot/metrics` (cumulative OTLP) on `127.0.0.1:9464`.
See the [walkthrough][run] to provision, scrape and restart the writer.
The [regional configuration][region] accepts OTAP on `127.0.0.1:4327`
and serves the latest sealed delta at `127.0.0.1:9465/snapshot/delta`.
The [strict service walkthrough][strict] provisions a cumulative `calls`
writer and binds its Arrow coverage route by name.

## Telemetry

`processor.metrics_integrator` reports `published.sequence` and
`sealed.unix.nano` for the latest confirmed commit. Both are zero at genesis.
`missing.edge.minutes` counts expected writer/service minutes with no point
in the latest regional cut; it does not count an observed zero as a gap.
For a push reader, `push.reader.sequence` is the consumed-through commit.
Compare it with `published.sequence` for the number of unconsumed windows.

## Limits

The fixed rule selects monotonic integer delta `requests` sums with unit `1`
from the `statsd` scope. It retains two sealed minutes for read-only access;
cumulative values retain the original epoch. Raw-store pressure pauses
intake while reserved cutoffs can still advance. UDP itself provides no
delivery guarantee.

The regional instance permits 256 writer/service identities per epoch,
4,096 distinct point revisions per five-minute window, and input for the
current and next unpublished windows. Conflicting copies within retained
evidence, overflow and excess state are refused before the batch is
acknowledged. After cutoff, an unseen older point is counted as late rather
than added to a later window. Exact retry recognition covers the two retained
cuts. The current wire profile accepts ordinary values and
`NO_RECORDED_VALUE`; the RFC's proposed end and uncertainty flags have no
wire assignments here.

The strict service profile permits at most 256 retained contributors,
4,096 selected observations and 4,096 raw records, with a slot reserved
for a closing cutoff. Selected malformed batches or excess identities are
refused before WAL submission. An ACK confirms raw admission, not a
validated window: contradictory cross-input evidence or numeric overflow
can still stop publication. Reads are full as-of results, not deltas.

After lateness, a service wakeup uses the latest elapsed UTC minute. It
publishes recorded cutoffs first and does not invent a backlog of missed
minutes after downtime. Once the current boundary covers the selected
measurements and a cutoff has checked the last selected receipt's timeout,
the timer can go idle. With an epoch age configured, a nonempty quiet
epoch still schedules its handoff; continued silence alone does not
produce a succession of empty epochs. New selected data rearms the timer.
At the hard prefix limit, intake pauses and the last confirmed head
remains readable. A rolling writer reserves its last raw record for
the next handoff and resumes intake after reclamation. A full store
that cannot admit a reserved cutoff requires operator intervention.

At a timer rollover, `lateness` is the grace period. The writer publishes
the closing total, checkpoints continuing baselines and early next-epoch
observations, then frees eligible inactive slots and older segments.
It rejects batches containing a selected endpoint at or before the closed
boundary. An oversized checkpoint defers release with a warning. See
[reclamation and recovery][reclaim] before upgrading a rolling writer.

## Related Docs

- [Admission, recovery and sealing](../../../../../docs/metrics-integrator/runtime.md)
- [Snapshot reader semantics](../../../../../docs/metrics-integrator/readers.md)

[config]: ../../../../../configs/statsd-integrator.yaml
[region]: ../../../../../configs/otap-regional-integrator.yaml
[delivery]: ../../../../../docs/metrics-integrator/readers.md#edge-push-delivery
[lifecycle]: ../../../../../docs/metrics-integrator/operations.md#manage-an-edge-push-reader
[rule]: ../../../../../docs/metrics-integrator/queries.md
[pull]: ../../../../../docs/metrics-integrator/http-pull.md#selecting-a-named-reader
[run]: ../../../../../docs/metrics-integrator/examples.md#run-the-registered-writer
[strict]: ../../../../../docs/metrics-integrator/examples.md#run-the-strict-service-pipeline
[reclaim]: ../../../../../docs/metrics-integrator/operations.md#reclaim-a-closed-service-epoch
