# Push-based `up`: design requirements

**Of the SDK instances Kubernetes expects, how many are pushing telemetry?**
Answer that question without scraping application endpoints or making every
collector watch Kubernetes. Discovery publishes who is expected; standard
OpenTelemetry SDKs publish evidence of life. A recording rule joins the two.
At one evaluation time, `sum(up)` counts reporting instances. Operators can
plot it beside the expected count and break both down by namespace or team.

These are proposed requirements, not descriptions of shipped components.
The [metrics integrator RFC][integrator] and [placement and storage RFC][store]
are dependencies. The documents below specify what this application needs at
their interfaces rather than redefining those systems.

## Component contracts

| Component | Owns | Handoff |
| --- | --- | --- |
| [Roster publisher](roster-publisher.md) | Prometheus discovery and target relabeling | Selected subjects, descriptions, presence and discovery coverage |
| [SDK conventions](sdk-conventions.md) | Identity and periodic evidence from a standard SDK | Matchable subject, writer epoch and timestamped liveness |
| [Metrics integrator](metrics-integrator.md) | Resolution per writer and time alignment | Committed OTAP batches with levels, coverage and revisions |
| [Shard placement](shard-placement.md) | Input ownership across time and moves | Per-window owners and their progress |
| [Parquet publication](parquet-publication.md) | Transactional visibility of complete batches | Manifest read token and archived writer positions |
| [Snapshot reader](snapshot-reader.md) | Memory, recovery and historical reads | One selection at one read token, with coverage |
| [Recording rules](recording-rules.md) | Temporal joins and sum aggregation | Derived OTAP metric batches |
| [Alert evaluation](alert-evaluation.md) | Scheduled decisions and transitions | Alert state and notification history |
| [Dashboard queries](dashboard-queries.md) | Interactive range queries | Historical aggregates with consistent live results |

These are boundaries for parallel implementation, not nine required services.
A publisher can be exercised with a recording sink; rule and reader authors
can share fixtures without running Kubernetes or provisioning object storage.

## Shared examples

- **A target that never starts:** the roster selects three identifiable SDK
  slots, `a`, `b`, and `c`. Only `a` and `b` report. With both inputs covered
  and the reporting deadline passed, the results are `1, 1, 0`: expected `3`,
  reporting `2`. Selection of `a` by a second job leaves both cluster totals
  unchanged. Loss of discovery coverage yields uncertainty, not three zeros.
- **A late team change:** for one event-time minute, read token A gives blue
  12 errors and green 6. At token B, evidence effective in that minute assigns
  seven of blue's errors to green. Blue is now 5, green 13, fleet 18. Reading
  A again reproduces 12 and 6 within retention. No request is resent and no
  reader sees half of the transfer.

The first example advances evaluation time without new application data. The
second advances the read token while holding event time fixed. Both must work
from live state and from recoverable history. PromQL compatibility and a
distributed interactive engine are separate from implementing these rules.

[integrator]: https://github.com/open-telemetry/otel-arrow/pull/5087
[store]: https://github.com/open-telemetry/otel-arrow/pull/5088
