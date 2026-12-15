# Resolve each writer's observations before grouping

[Worklist](../metrics-integrator-worklist.md) (C1-C2, E3) |
[Identity](identity.md) |
[Accumulator contracts](accumulators.md)

If hosts A and B report `service=api`, an increase of 7 on A and 3 on B
is a service increase of 10. Differencing a service total would lose the
information needed to recognize a reset on A. In `processor:metrics_integrator`,
`Select` retains identity, `Resolve` produces one contributor's changes or
observations, and **only then** may the rule project away `host`.

The delta-based implementation passes a counter change and its interval
to aggregation. A direct cumulative accumulator must give the same answer.
Suppose the last accounted reading was `20`. After a gap, `24` with the
same confirmed start supplies `+4` over the interval between readings;
the gap still matters to a rate within that interval. If the predecessor
has been safely retired and the old epoch cannot be reconstructed, `24`
is a baseline. Emit gap evidence and resume differencing from `24`.
In neither case does the grouped sum receive `24` as an increment.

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

## Prometheus ingress and integrator-owned history

The [scraper] forwards the target resource, descriptor, labels,
value and any start time the target reports. Leave `start_time_unix_nano`
absent on each row without a reported start, even alongside rows with a
genuine OpenMetrics `_created`. `honor_timestamps` selects the measurement
time; an untimestamped sample uses scrape time. Whole and chunked responses
follow the same [timestamp mapping][mapping]. Neither path needs a
per-series cache or a scrape-completion signal.

Place the cost of state in the **integrator's resolver**, which needs it
for every input protocol. Prefer a sender's genuine start; validate
monotonicity even when it is supplied. When it is missing, assemble the
ordered observations from memory or retained storage before choosing an
[unknown-start baseline][unknown]. For `907 @ 20s`, `2 @ 30s`, `5 @ 40s`,
the drop starts a valued baseline `(30,30,2)`. The rate over `(20,30]`
is unknown; over `(30,40]` it is `0.3/s`. If the `2` instead has a
genuine start of 25s, `(25,30]` has a measured rate of `0.4/s`. If the
explicit start was unchanged, report the inconsistency. Do not repair
it by inventing a start or spreading the decrease over the interval.

### Embedded cumulative counter resolver

[`InputJournal::resolve_counter_epochs`][resolver] reads one accepted
input prefix, including after restart. Select a cumulative monotonic Sum
by name and unit. The result keeps `service.name`, `service.instance.id`,
scope name/version and all string point labels separate. It supports
nonnegative integers and finite nonnegative doubles without converting
integers to floating point. The registered `strict_service` profile uses
this resolver; the edge and regional rules still accept deltas.

The result distinguishes a valued baseline, a measured interval, an
uncovered interval, an explicit absence and an overlap diagnostic. An
interval spanning an absence carries that evidence with its change.
A genuine younger start clips an older crossing interval: the result
keeps the original change and duration plus the end of the retained
prefix for the window allocator. A missing-start decrease leaves the
gap before its baseline intact even if an old packet arrives later.

This operation replays from genesis: it requires the retained prefix and
accepts up to 4,096 journal records, 4,096 selected observations and 256
contributors per call. After [prefix release][release], the service
publisher restores continuing writers and reads from the pinned rollover
instead. The standalone genesis-only API cannot substitute for that state.

## Inactivity is a gap, not retirement

Track time since the integrator last received a point for the contributor,
independently of other contributors in the same group. At timeout,
record the decision and its input cut so recovery reproduces the gap.
This clock detects silence; sample timestamps determine rates. Publish
one missing transition, retry it for push, and keep it visible to
independent pull readers for the visibility period. A new measurement
can make the series present again. It does not by itself resolve the
earlier gap. See the [RFC flag rules][gaps].

The embedded journal's `admit_with_inactivity` records the integrator's
receipt clock and a positive timeout alongside each input. Use it from
genesis, on metrics and on idle cutoffs. The ordinary journal retains its
original untimed format. Reopening preserves the clock profile; a backwards
clock or policy change is rejected before admission. When late packets with
mixed starts make the live epoch ambiguous, the clock uses the same epoch
resolver as the rates. A cut requiring more than 262,144 rows of such
rescans returns an error rather than publishing partial evidence.

At a clocked cutoff, a contributor is overdue when its deadline is reached.
A data receipt at that exact time can refresh it first; a later receipt
records the missed deadline even without an intervening cutoff. Each
timeout identifies the last receipt, its deadline, the deciding ordinal and
any subsequent receipt that rearmed it by the requested cut. Repeated idle
cutoffs, backfill and retries do not rearm a missing series. A new valued
observation rearms it; an explicit absence disarms it. A return in the
same epoch preserves the measured increment and flags the edge from the
last measured predecessor as spanning an absence. A receipt deadline is
not an event-time endpoint for rate calculations. The [embedded timeout
view](readers.md#embedded-timeout-markers) exposes stable missing transitions
to independent readers. The [embedded service subtotal][service-total]
retains a missing writer's contribution and marks affected results
uncertain. The [service publisher](commits.md#embedded-service-counter-publication)
persists that coverage alongside the number. The [strict service
pipeline](examples.md#run-the-strict-service-pipeline) delivers both in
Arrow IPC.

A scrape omission, a failed scrape and `up=0` do not establish an end
of series. Defer propagation of `up` through its mapped resource. The
first policy needs no target-wide scrape inventory.
For a cumulative aggregate, keep each disappeared contributor's accounted
value, predecessor and gap evidence recoverable for the output epoch.
Expiry of a marker's reader visibility does not release that state. Apply
the [retirement limits](limits.md#retire-by-event-time-not-by-scrape-activity)
when the integrator advances its own output start.

[stream-id]: ../../crates/core-nodes/src/processors/temporal_reaggregation_processor/identity.rs
[views]: ../../crates/pdata-views/src/views/metrics.rs
[ends]: ../../rfcs/0000-metrics-integrator.md#two-ways-a-writer-can-finish
[gaps]: ../../rfcs/0000-metrics-integrator.md#gaps-and-start-time
[scraper]: ../../crates/core-nodes/src/receivers/prometheus_receiver/mod.rs
[mapping]: https://opentelemetry.io/docs/specs/otel/compatibility/prometheus_and_openmetrics/#timestamps
[unknown]: https://opentelemetry.io/docs/specs/otel/metrics/data-model/#cumulative-streams-handling-unknown-start-time
[resolver]: ../../crates/core-nodes/src/processors/metrics_integrator/epochs.rs
[service-total]: accumulators.md#embedded-service-counter-totals
[release]: commits.md#reclaiming-a-rollover-prefix
