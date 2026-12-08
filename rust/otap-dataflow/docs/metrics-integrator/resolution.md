# Resolve each writer's observations before grouping

[Worklist](../metrics-integrator-worklist.md) (C1-C2, E3) |
[Identity](identity.md) |
[Accumulator contracts](accumulators.md)

If hosts A and B report `service=api`, an increase of 7 on A and 3 on B
is a service increase of 10. Differencing a service total would lose the
information needed to recognize a reset on A. In `processor:metrics_integrator`,
`Select` retains identity, `Resolve` produces one contributor's changes or
observations, and **only then** may the rule project away `host`.

## One event-time ledger

Key the ledger by the resolved [writer identity](identity.md), scoped
metric descriptor (including input temporality and monotonicity) and typed
point attributes: the `ContributorKey`. Compare full keys on hash matches,
not [in-process stream IDs][stream-id], batch row numbers or request IDs.
Keep descriptive resource attributes with their observation for grouping;
a change outside the designation does not reset a baseline. Delta and
cumulative inputs can coexist: resolve each series according to its own
descriptor, then combine compatible **disjoint** contributions. These are
not two ways to count the same writer's coverage.

For each contributor keep its input epoch and start evidence, the predecessor
at or before the open edge, ordered in-horizon observations and their grouping
attributes, last gauge observation (including absence), and any closure with
its cut. A regional child is a contributor too: its designated writer
attribute (`__spatial`) preserves the edge identity. Reconcile `__temporal`
revisions within the same writer, series, epoch and point interval before
grouping. A retry of the same revision and value has no second effect;
two writers reporting the same number still contribute independently.

## Decide what the first valued point means

| Input to `Resolve` | First contribution | Subsequent observations |
| --- | --- | --- |
| Delta Sum or ordinary histogram with `(s,t]`, `s < t` | Take the whole reported change; a regional first delta of 7 means 7. | Validate coverage; reject missing/reversed intervals and conflicting overlaps. |
| Cumulative with a genuine start `s < t` | There was a known zero at `s`. Take the value on `(s,t]`. | Difference adjacent values within that epoch, not lifetime totals across writers. |
| Cumulative with absent start or a valued `start == end` marker | At first event time `T`, store `(T,T,value)` as an unknown-start baseline. It contributes no increment. | Reuse `T` for this unbroken sequence, including after recovery. `900` then `907` contributes 7, not 907. |
| Gauge | Store the event time, value and tie key. | Use the last eligible observation per contributor at each boundary; never difference a temperature. |

A new, nonoverlapping known start declares a reset: `907` then `2` from a
new known zero contributes 2, not `2 - 907`. A new valued unknown-start
marker opens an epoch without an increment. For overlapping cumulative
epochs of one contributor, warn with both starts and trim the older epoch at
the younger start in event time. Split a straddling old edge using the
[window policy](windows.md); compute the younger changes against their own
baseline. A later receipt from the older epoch cannot restore its pruned
tail. Repair affected open cells, subject to the existing seal policy.
Equal-start contradictory observations have no younger epoch to prefer.
A decrease with an explicitly unchanged start in a monotonic Sum
is inconsistent, not a rollover. With missing starts a monotonic decrease
establishes a new unknown baseline; a signed Sum decrease alone does not.
Restarting the evaluator or the scraper is not a measurement reset.

Use the [point views][views] to check `NO_RECORDED_VALUE` **before** reading
a value, even if a numeric placeholder is present. In the [proposed flag
model][ends], `UNCERTAIN | NO_RECORDED_VALUE` marks an inferred gap in an
expected interval; the writer's epoch stays open. `END_OF_SERIES` ends
that contributor's epoch at the indicated time. Count any last measured
value normally and keep earlier contributions. `END_OF_REVISIONS` closes
only that point to newer revisions. Determine these flags for the output
series itself: one contributor ending does not end the group's series.

## Insert and repair in event time

Keep the observations needed on **both** sides of an insertion. Inserting
903 between 900 and 907 replaces the old edge of 7 with edges of 3 and 4;
remove the old contribution before applying its replacements. Reject
conflicting cumulative observations for one epoch endpoint. For gauges at
boundary `b`, select the latest observation in `(b-lookback,b]` (default
lookback five minutes); break event-time ties by greatest durable input
ordinal then point ordinal. A last absence suppresses the series: never
search past it for an older value.

Pass reported or differenced intervals through the [window policy](windows.md).
An increase on `(58,62]` straddles the boundary at 60: the default conserves
the source total while estimating its allocation, not inventing a sample at
60. Strict `reject` instead reports incomplete coverage; the valid observation
at 62 can still anchor the next difference. [StatsD ingress](statsd.md)
already emits aligned OTAP cells, not counter instants for `Resolve` to time.

Recompute affected open cells, not the current population from an old event.
An observation before closure may revise eligible history without reviving
the contributor. Sealed-only recording rejects and counts changes requiring
a sealed repair; optional bounded refinement appends a late change to a new
commit, never edits the earlier cut. For sums, gauges and histograms the
temporary history must fit the [state limits](limits.md). It can be restored
from [private commit state](commits.md) or explicitly [retained replay
ranges](retention.md); a projected service total cannot restore host baselines.

## Prometheus ingress: leave missing starts missing

This is a separable change to `receiver:prometheus`, not a cache required
inside every scraper. Follow the [timestamp mapping][mapping] per row.
Preserve genuine `_created` times. Without one, leave `start_time_unix_nano`
absent (missing column or null row), even in a batch with known starts.
`honor_timestamps` selects the end time; an untimestamped sample gets the
scrape time. Neither that time, target discovery nor process launch proves
a zero start. Gauges do not acquire a cumulative start.

The [current receiver][scraper] passes `TargetScraper.start_timestamp_ns`
through both whole-response and chunked `records_to_otap_with_resource`
paths; `ensure_cumulative_start_time_unix_nano` supplies the fallback.
Remove that fallback on both paths without changing target attribution or
sample timestamps. On upgrade, consumers must accept missing starts or use
stateful resolution. Restore only demonstrably compatible baselines;
otherwise begin a new rule generation with fresh baselines. Do not mix
synthetic and true starts mid-epoch or reinterpret published history.

For example, A first reports 900 at 10:03 and B first reports 42 at 10:47,
both without starts. The wire has two absent starts; the ledger has two
different baseline times. A later 907 contributes 7 even after restart.
In the same batch C can report 5 at 10:47:30 with `_created=10:47:10`:
C contributes 5 on that interval. See the [resolver fixture][fixture] and
the [OTel unknown-start convention][unknown].

[stream-id]: ../../crates/core-nodes/src/processors/temporal_reaggregation_processor/identity.rs
[views]: ../../crates/pdata-views/src/views/metrics.rs
[ends]: ../../rfcs/0000-metrics-integrator.md#two-ways-a-writer-can-finish
[fixture]: fixtures.md#resolver
[scraper]: ../../crates/core-nodes/src/receivers/prometheus_receiver/mod.rs
[mapping]: https://opentelemetry.io/docs/specs/otel/compatibility/prometheus_and_openmetrics/#timestamps
[unknown]: https://opentelemetry.io/docs/specs/otel/metrics/data-model/#cumulative-streams-handling-unknown-start-time
