# Record one metric rule written as a query

[Worklist](../metrics-integrator-worklist.md) (E6, E6a-E6d) | [Query RFC][rfc] |
[Accumulator contracts](accumulators.md)

The [local example](examples.md) accepts one native OPL `aggregate` as an
alternative spelling of its fixed counter. Both select the same durable
recorder. PromQL import, KQL bins and DataFusion scans remain design targets.

## First query: count requests, not datagrams

```text
sums
| where name == "requests"
| aggregate every 1m by point.attributes["service"]
```

In the [DogStatsD v1.1 fixture](fixtures.md#edge-count),
`requests:3:4|c|#service:api` adds 7. The
[receiver](statsd.md) emits an aligned OTAP delta Sum cell per sender,
series and type; the rule binds a compatible minute grid. `point` refers
to the count's data point, not the resource. With a nonnegative integer
count descriptor, both declarations lower to this plan:

```text
Select    requests: monotonic Sum
Resolve   one aligned 10s delta cell per sender, service and start
Window    (start,end], period=range=1m, UTC origin=Unix epoch
Aggregate sum by point.service; partial=checked integer sum
Emit      requests: monotonic Sum, inherited unit
```

Set `opl_query` on `processor:metrics_integrator`, or omit it for the fixed
rule. The `metrics_integrator.rule.ready` startup event identifies the bound
plan (`RequestsByService`), metric, point key and period in nanoseconds.
`60s` and `1m` bind identically. The edge input contract stays
the same: `statsd` scope, unit `1`, nonnegative integer monotonic delta Sum
and aligned ten-second cells. Switching spellings preserves the checkpoint
and epoch; reader temporality is independent of the query.

Changing the period to `5m` (or `300s`) selects `RegionalRequestsByService`
on a separately provisioned regional store. It folds ordinary one-minute
intermediate reader deltas by point identity before grouping by service.
Other selectors, periods, keys and stages fail configuration. See the
[regional example](examples.md#f2-did-retrying-a-minute-count-it-twice).

At the commit sealing that minute the `service=api` cell contains 7, not 2
packed values or 1 packet. Two separate `|c` lines contributing 3 and 4 in
the same cell give the same answer. The cumulative pull reader sees 7 on
both reads of that commit and after recovery. One writer's delta reader can
forward that same change to the region without resetting the pull reader.

## What compiles to a plan

The [rule envelope](identity.md) fixes generation, grid, [coverage and
seal policy](windows.md), refinement and [budgets](limits.md). It does not
set reader temporality. The query declares selection, grouping and
calculation. Bind before installing a generation: reject unknown clauses,
cycles, incompatible alignment or an unsupported output representation
rather than dropping the clause or replacing a working generation.

| Operator | Contract |
| --- | --- |
| `Select` | Predicate on qualified resource, scope, descriptor and point fields; preserve full contributor identity. |
| `Resolve` | Normalize mixed input temporalities **per series** in the [ledger](resolution.md); produce interval changes or eligible gauge observations. |
| `Window` | Assign contributions with the plan's origin, period, range, offset and straddle policy; preserve coverage. |
| `Aggregate` | Declare typed partial, merge, finalize, empty/absent value, Arrow schema, and [space/time/retraction rules](accumulators.md). |
| `Map` | Deterministic typed arithmetic, explicit unit conversion, labels or comparison on cells. Pre-resolution transforms must preserve all identity and time information needed by `Resolve`. |
| `Combine` | Match cells at one boundary. Declare units, matching keys, uniqueness, bounded fan-out and how a filter flip or input replacement is represented. |
| `Emit` | Fix output name, kind, unit, retained attributes and their provenance. Delta/cumulative presentation belongs to the [reader](readers.md). |

Compile a versioned acyclic graph. A rule consuming another rule in its
group reads the dependency's cell at the **same cut and boundary**, not
its last scrape. Bound node count, nested aggregation, range panes and join
depth/cardinality. `explain` identifies the window, allocation and arithmetic
policies, partial schema, supported staging/refinement, and equivalent
fixed rule when one exists. Reject a staging request at the first node
without sufficient partials. Diagnostics name the rule, construct and
source span. At input bind, exclude and count incompatible descriptors,
units or label collisions with a rate-limited diagnostic. Warn if nothing
binds by the first sealed window.

OPL's [grammar][grammar] has a separate entry point for the terminal
recording aggregate. Per-batch `where`, `set`, `rename`, `scale_metric` and
`apply` retain their existing transform semantics. Multiple grouping keys,
`using <fn>` and additional expressions are future extensions. Reuse
typed columnar expressions and [OTAP parent/child joins][join] where valid;
those joins neither retain writer history nor schedule boundaries.

## Gated: Prometheus rule syntax, OTel interval semantics

Require explicit opt-in to an **OTel event-time dialect**. A Prometheus YAML
file parsing successfully does not promise Prometheus answers. A candidate
importer reads [recording groups][rules] (`name`, `interval`, `record`,
`expr`, constant labels); rule labels override group constants. Resolve
defaults explicitly. [`promql-parser`][parser] produces an AST, not samples.
Reject alert rules, cycles, unknown fields and unsupported nodes before
installing any rule.

For `sum by (service) (increase(requests_total[1m]))`, bind the selector
through declared [name translation][compat] to an OTel Sum. In this dialect
`increase(x[R])` sums the contributor's assigned changes in `(t-R,t]`;
`rate` divides by `R` in seconds and emits a Gauge with unit per second.
There is **no extrapolation** from samples as in Prometheus. A change wholly
within a pane is exact. A straddling source interval follows the same
[default estimated allocation or strict rejection](windows.md) as the fixed
rule. A bare counter selector returns an epoch-relative total, not necessarily
the last raw sample. Signed Sum changes are not Prometheus counter resets.
Use nonoverlapping periods for additive delta output; overlapping rolling
results are not successive deltas.

Require positive ranges in whole periods. Prometheus group `query_offset`
shifts evaluation time; lateness delays sealing without moving the window.
Reject nonzero group offsets in the initial importer. Support positive
whole-pane expression `offset` only with sufficient retained history.
Reject `@`, subqueries, `irate`, `idelta`, `changes`, `resets`, forecasting,
unimplemented range functions, vector matching and holistic aggregates
rather than approximating their sample semantics. Later, ratios must merge
both branches before dividing and histogram quantiles must consume merged
histograms, not previously computed quantiles.

Support explicitly native names or Prometheus translation. Match absent
labels as empty strings in PromQL **matchers**, not as a general identity
rule. Track point attributes, promoted resource fields, `job`, `instance`
and scope labels back to their origins; reject ambiguous bindings unless
precedence is explicitly defined. `record` supplies the output name. Bind
the metric kind required by each function and require compatible units or an
explicit typed unit contract for arithmetic. An optional [PromQL execution
engine][engine] is a differential comparator only where samples, lookback,
labels, timestamps and ties actually agree (e.g., a gauge sum at one instant).
Use hand-derived expectations for resets, extrapolation and lateness.

## Gated: KQL `summarize` without a boundary shift

The [KQL parser][kql] represents `summarize` with named keys, sum/count/
minimum/maximum/average and optional post-expressions in a [summary
expression][summary]. The [columnar planner][planner] currently rejects
`DataExpression::Summary`. Parsing is not execution. KQL [`bin()`][bin]
rounds down: `10:01:00` belongs to `[10:01,10:02)`. As an interval end in
this recorder, it belongs to `(10:00,10:01]`. Reject raw `bin(EndTime,1m)`
for right-closed recording; changing the output label cannot repair it.

A possible later binding exposes **assigned interval parts**, not raw
cumulative samples:

```kusto
ResolvedSums
| where Name == "requests"
| summarize total = sum(Delta) by Service, pane = bin(IntervalStart, 1m)
```

Here `Service` is a bound point attribute, `Delta` the part's assigned
change and `IntervalStart` a UTC datetime, not the start of a cumulative
epoch. Require `b <= start < end <= b+period` for `b = bin(start,period)`
on the rule's grid. The key stays `b`; output coverage is `(b,b+period]`.
Thus `(10:00:50,10:01:00]` counts in the minute ending at 10:01. If it
ends a second later, the window policy must first split the source interval
or reject it in strict mode; binning an unsplit straddler by either endpoint
is wrong. Explain the view, source coverage and part convention. Reject
unbound timestamps, dynamic bin sizes, unsupported post-expressions and
`sum` of raw cumulative snapshots. No such view is needed for the OPL demo.

## Replay now; bounded verification scan only if needed

The incremental recorder is the only production executor in v0. Replay
retained input and recorded decisions through it at the same cut, comparing
logical [commit](commits.md) contents/digests. Separately compare direct,
restarted and eligible staged results to the independent [fixture
interpreter](fixtures.md) and its hand-derived answers. Two executions of the
same erroneous plan are not an oracle.

A later DataFusion scan would be read-only and off the local recording
thread. Pin one instance commit `P`, its group generation, plan/schema,
input cut `C`, seal `S` and decisions, and bounded leases on **both** the
[retained input](retention.md) (including predecessors) and results as of
`P`. Separate `TableProvider`s could expose the inputs for a `LogicalPlan`
and the committed cells for comparison. Order input by contributor, epoch,
event time and durable tie keys; resolve, assign and fold without reading
the target aggregate as the answer. Compare keyed multisets including
duplicate counts, absence, times, kind, unit, coverage and declared float
tolerance. Input beyond `C` and later commits are invisible. Missing or
corrupt history or an expired lease is an error, never an empty result.

Before pinning, reserve queue slots, concurrent jobs, rows/bytes, time,
partitions, memory/spill, pins and returned cells. Report bounded mismatch
samples and progress; check cancellation between bounded work units,
including sort/merge. Release both pins and scratch on exhaustion, deadline
or shutdown; report an unfinished comparison. A scan changes no seal,
bookmark or reader cursor. It is not a fallback writer for unsupported plans.

[rfc]: ../../rfcs/0000-query-defined-metric-rules.md
[grammar]: ../../crates/query-engine-languages/src/opl/opl.pest
[join]: ../../crates/query-engine/src/pipeline/expr/join.rs
[rules]: https://prometheus.io/docs/prometheus/latest/configuration/recording_rules/
[parser]: https://github.com/GreptimeTeam/promql-parser/tree/v0.11.1
[compat]: https://opentelemetry.io/docs/specs/otel/compatibility/prometheus_and_openmetrics/
[engine]: https://github.com/prometheus-community/promql-rs/blob/98bc8f13d98f7b0855aa52795df5c8be43a8537f/promql-engine/src/source.rs
[kql]: ../../../contrib/data_engine/kql-parser/src/tabular_expressions.rs
[summary]: ../../../contrib/data_engine/expressions/src/summary/summary_data_expression.rs
[planner]: ../../crates/query-engine/src/pipeline/planner.rs
[bin]: https://learn.microsoft.com/en-us/kusto/query/bin-function
