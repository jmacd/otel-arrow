# Push-based `up`: component designs

**Of the SDK instances Kubernetes expects, how many are pushing telemetry?**
Answer that question without scraping application endpoints or making every
collector watch Kubernetes. Discovery publishes who is expected; standard
OpenTelemetry SDKs publish evidence of life. A recording rule joins the two.
At one evaluation time, `sum(up)` counts reporting instances. Operators can
plot it beside the expected count and break both down by namespace or team.

These designs propose an OTel-native recording and alerting system built on
the [metrics integrator RFC][integrator] and [placement and storage RFC][store].
The first rule measures the push path, including an SDK that never starts.
A successful scrape and a successful push answer different questions.

```text
Prometheus discovery -> target relabeling -> roster publisher --+
                                                               |
Standard SDKs -> OTLP identity + periodic evidence -------------+
                                                               v
                                     shard placement -> integrators
                                                        |        |
                                             live memory|        v
                                                        |   OTAP -> Parquet
                                                        |   Delta manifest
                                                        v        |
                                            snapshot reader <----+
                                                   |
                                      one evaluation at (t, token)
                                       /           |             \
                        recording rules       alert state      dashboards
                          -> OTAP output      -> transitions   -> range data
```

Keep the active working set in memory for scheduled evaluations. Restore it
from Parquet after restart and use the archive for long dashboard ranges.
Recording rules publish through the same path as other metrics. The reader
can serve an evaluation entirely from memory; an object-store round trip is
not a prerequisite for noticing a missed heartbeat.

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
The following logical contracts let each component start against a fixture.
Names such as `presence`, `heartbeat` and `up` below illustrate the convention;
they do not reserve OTel metric names or specify a new wire protocol.

## Shared keys and clocks

| Term | Meaning |
| --- | --- |
| Subject | `(verified tenant, cluster, pod UID, slot)`; the slot can be implicit for one expected SDK per pod. Discovery can name it before the SDK exists. |
| Membership | A selected target's relation to a subject, with a time-varying description. Multiple jobs can select one subject. |
| Writer | The source of a contribution. An incarnation and commit position `P` locate a committed prefix of that writer's output. |
| Evaluation time `t` | The instant to observe, or the right edge of a window `(start,t]`. A membership change effective at `t` applies at `t`. |
| Read token | The immutable input positions selected for the whole evaluation, including the archived view when used. Only compare `P` within one writer incarnation. |
| Coverage | What the selected sources can establish about the requested scope and time. A repeatable read can have gaps. |
| Result cell | One rule generation, output series and evaluation boundary. A correction revises the cell at the original boundary. |

A publisher can send membership changes into a recording sink. A reader
can take archived commits plus a simulated live suffix. A rule worker can
consume the resulting rows from either that reader or an in-memory fixture:

```text
read(selection, interval or instant, token) -> OTAP inputs + coverage
evaluate(rule generation, t, token)         -> result cells + coverage
publish(result changes, input provenance)  -> committed output position
```

Keep the input token as provenance, separate from output series labels.
For a fixed rule, evaluation time and input positions, a restored evaluation
must agree with a live one. The fixture can use small integers for positions;
it needs no Kubernetes API server, object store or wall-clock waits.

## Shared examples

### A target that never starts

Select `a`, `b` and `c` at second 0; a second job also selects `a`. Set the
allowed silence `D` to 30 seconds. At second 20, `a` and `b` send heartbeats.
Keep discovery and the reporting path covered through second 50; `c` never
reports. Evaluate at three instants using those same inputs.

| `t` (seconds) | `a` | `b` | `c` | Expected | Reporting |
| --- | --- | --- | --- | --- | --- |
| 29 | 1 | 1 | Pending | 3 | 2 known, 1 pending |
| 30 | 1 | 1 | 0 | 3 | 2 |
| 50 | 0 | 0 | 0 | 3 | 0 |

At 50 the observations at 20 have left `(t-D,t]`. Repeat with a missing
discovery partition: the cluster count is now uncertain, not a measured zero.

### A late team change

Use one minute with three contributions: five blue errors, six green errors
and seven errors from subject `p`. At token A, `p` belongs to blue. Token B
includes a roster correction effective before all seven errors. No application
point is resent.

| Read token | Blue | Green | Fleet |
| --- | --- | --- | --- |
| A | 12 | 6 | 18 |
| B | 5 | 13 | 18 |
| A again, within retention | 12 | 6 | 18 |

No published view contains half the transfer. If the publisher learned of
the change later but only knows its observation time, it has no evidence to
rewrite this minute.

The first example advances evaluation time without new application data. The
second advances the read token while holding event time fixed. Both must work
from live state and from recoverable history. PromQL compatibility and a
distributed interactive engine are separate from implementing these rules.

[integrator]: https://github.com/open-telemetry/otel-arrow/pull/5087
[store]: https://github.com/open-telemetry/otel-arrow/pull/5088
