# Metrics integrator processor

## Metadata

- Type: `processor:metrics_integrator` (`urn:otel:processor:metrics_integrator`)
- Feature gate: `metrics-integrator`
- Stability: Experimental

## Overview

On one Linux pipeline core, this terminal processor accepts ten-second
`requests` counter cells from `receiver:statsd` and seals UTC minutes by
`service`. An input ACK confirms durable admission. Publication is separate:
the local timer seals a minute even after the last packet. Connect the
receiver to the processor and leave the processor without outgoing edges.

## Configuration

| Field | Requirement |
| --- | --- |
| `instance` | Stable name: 1-64 ASCII letters, digits, hyphens or underscores. |
| `spatial_id` | Optional writer name for intermediate readers: 1-64 ASCII letters, digits, dots, hyphens or underscores. Choose a name unique among the downstream inputs. |
| `incarnation` | Quoted decimal unsigned 128-bit writer incarnation. |
| `epoch_start_unix_nano` | Positive UTC minute boundary used when provisioning the instance. |
| `raw_capacity_bytes` | Finite raw-store budget large enough for the WAL and segments; the example uses 256 MiB. |
| `lateness` | Duration after each minute boundary before the writer may seal it. |
| `startup_timeout_ms` | Positive recovery timeout in milliseconds; default `30000`. |
| `max_snapshot_leases` | Optional limit from 1 to 65535 on concurrently pinned snapshots across all live routes. Omit to keep the reader private. |
| `opl_query` | Optional OPL spelling of the fixed rule. The complete query must fit in 4096 bytes. |

```yaml
opl_query: |
  sums
  | where name == "requests"
  | aggregate every 1m by point.attributes["service"]
```

Omitting `opl_query` selects the identical plan. Either spelling can resume
the other's checkpoint. A different metric, period or grouping key fails
configuration; see the [supported recording rule][rule].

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

## Examples

The [one-core configuration][config] receives packed DogStatsD counters on
loopback UDP and serves committed counts at `/metrics` (Prometheus or
OpenMetrics) and `/snapshot/metrics` (cumulative OTLP) on `127.0.0.1:9464`.
See the [walkthrough][run] to provision, scrape and restart the writer.

## Telemetry

`processor.metrics_integrator` reports `published.sequence` and
`sealed.unix.nano` for the latest confirmed commit. Both are zero at genesis.

## Limits

The fixed rule selects monotonic integer delta `requests` sums with unit `1`
from the `statsd` scope. It retains two sealed minutes for read-only access;
cumulative values retain the original epoch. Raw-store pressure pauses
intake while reserved cutoffs can still advance. UDP itself provides no
delivery guarantee.

## Related Docs

- [Admission, recovery and sealing](../../../../../docs/metrics-integrator/runtime.md)
- [Snapshot reader semantics](../../../../../docs/metrics-integrator/readers.md)

[config]: ../../../../../configs/statsd-integrator.yaml
[rule]: ../../../../../docs/metrics-integrator/queries.md
[pull]: ../../../../../docs/metrics-integrator/http-pull.md#selecting-a-named-reader
[run]: ../../../../../docs/metrics-integrator/examples.md#run-the-registered-writer
