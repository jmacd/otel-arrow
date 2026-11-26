---
Proposal Name: query-defined-metric-rules
Start Date: 2026-11-24
RFC PR: open-telemetry/otel-arrow#0000
Tracking Issue: open-telemetry/otel-arrow#0000
---

# RFC NNNN: Query-Defined Metric Rules with Progressive Refinement

## Summary

Let a query and a fixed metric rule compile to one typed plan for the
proposed [metrics integrator][worklist], `processor:metrics_integrator`.
Start with fixed-rule recording and one native OPL aggregation over the
same accepted input. A plan states what partial information survives at
an edge, so a region can combine it or reject a lossy binding. The design
chapters specify the contracts; this RFC explains why to share the plan.

## Motivation

An operator wants a service request count locally, a regional total after
a link outage, and the same answers after restart. Grouping raw counters
by service too early loses the per-writer information needed to detect
resets. Scrapes taken a minute apart may also see different inputs. A
recorded event-time rule makes the comparison meaningful: same accepted
input, decisions and boundary, not the same wall clock.

Fixed configuration suffices for this example. Queries let users express
filters, derived metrics and eventually dependencies without adding a field
for every expression. The [two-dimensional time requirement][model] also
motivates optional refinement: show an early value without counting it a
second time when a better value arrives.

## Guide-level explanation

The [local demo](../docs/metrics-integrator/examples.md) starts with
DogStatsD `requests:3:4|c|#service:api`. The [receiver][statsd] emits an
aligned OTAP delta Sum cell. First configure a fixed minute rule; then
spell it in OPL as `aggregate every 1m by point.attributes["service"]` over
the selected `requests` sums. Either should explain the same plan and record
7. Pulling that commit twice still returns 7. Delta and cumulative are
[reader choices][readers], not two rules or two changes.

For optional refinement, suppose the region sees a provisional count of
90, then a sealed count of 98, then a late update to 100. A capable link
consumes **one negotiated public projection of the instance commits**;
it can reconstruct 100 without adding 90, 98 and 100 together. An unaware
push peer sees the ordinary sealed 98 at least once. Its exporter ACK is
not durable regional deduplication; post-seal changes are withheld and
counted. See [publication][publication] for the wire contract.

## Reference-level explanation

- [Identity and rule generations][identity] and [windows][windows] fix what
  counts at each boundary. Default interval splitting conserves the source
  total but estimates its allocation within the interval.
- [Resolution][resolution] normalizes each series before projection.
  [Accumulators][accumulators] say whether a partial adds over time, replaces
  a snapshot, or requires rebuilding. A parent needs `(sum,count)` for a
  spatial mean, not a child's average. Open aggregates are folds of the
  bounded ledger, not independent recovery state.
- [Queries][queries] defines the operators, diagnostics, OPL milestone and
  gated dialects. The [local runtime][runtime] owns the incremental recorder;
  [limits][limits], [retained input][retention] and one recoverable instance
  [commit stream][commits] bound temporary state and replay.
- The [fixture oracle][oracle] checks direct, restarted and eligible staged
  results against hand-derived answers. Production replay uses the same
  recorder; v0 does not require a separate verification executor.

## Drawbacks

A query that looks familiar can give an unfamiliar answer: Prometheus
extrapolates counters from samples and KQL bins timestamps into left-closed
intervals. A dialect name, explicit bind errors and an inspectable plan are
necessary. Retaining full contributor identities costs memory even for a
single output group. Refinement costs more history and requires a peer that
can apply replacements; sealed-only operation avoids that cost.

## Rationale and alternatives

- **Keep only fixed rules.** They are the simplest starting point and remain
  the canonical form for simple plans. They do not explain how to combine a
  ratio's branches or which partials a region must receive.
- **Adopt a PromQL engine or a streaming query plan wholesale.** A scan of
  stored samples does not own our acceptance cuts, source baselines or seals.
  Reuse columnar expressions and appropriate accumulator APIs, not a second
  clock or authority for recording. A [DataFusion grouped accumulator][groups]
  drains emitted groups on `state` and `evaluate`; it is not a checkpoint
  snapshot.
- **Ship all syntaxes together.** Native OPL exercises qualified OTLP keys
  without a label translation or a different boundary convention. Defer
  PromQL and KQL until their supported subsets have useful, testable meanings.
  A bounded read-only scan is a separate decision, not a fallback for an
  unmergeable query.

## Prior art

- [Prometheus recording rules][prom-rules] supply group, interval and
  expression syntax; [OTel's Prometheus mapping][otel-prom] supplies name
  and label translation. Neither defines an interval recorder's semantics.
- [GreptimeDB's pinned PromQL planner][greptime-planner] demonstrates AST
  lowering, label matching, joins and a [delta-specific range path][greptime-delta].
  Reuse the ideas, not its catalog, DataFusion fork or [range-array
  encoding][greptime-range]. Its [standalone parser][greptime-parser]
  produces syntax, not an execution result.
- [prometheus-community/promql-rs][promql-rs] has a [block-oriented series
  source at the inspected revision][promql-rs-source]. It is a candidate
  comparator on matching sample semantics, not an oracle for OTel resets,
  allocation or admission.
- [VictoriaMetrics stream aggregation][vm-stream] shows how far matchers,
  intervals and retained labels go without a general query language.
  [OpenTelemetry SDK views][otel-views] motivate natural aggregation by kind.
- [The Dataflow Model][dataflow] (Akidau et al., VLDB 2015) distinguishes
  early, on-time and late firings and describes accumulating and retracting
  results. Those require downstream capability, not just another metric point.

## Unresolved questions

Which additional OPL operators warrant a bounded partial? Would users need
an explicitly Prometheus-extrapolating mode, and could any such mode stage
without raw samples? Which label-collision policies and filter retractions
should a future importer expose? Reject ambiguous selections or unsupported
plans until they have an answer.

## Future possibilities

After the native query, consider narrowly scoped PromQL import, KQL over a
resolved interval view, or a bounded DataFusion scan as described in
[queries][queries]. Ad hoc queries, alert rules and sealed-only holistic
functions would need separate execution and resource contracts. Optional
[series attribution](../docs/metrics-integrator/series-attribution.md) and
[trace links](../docs/metrics-integrator/trace-links.md) attach information
to the same cells without changing the recorded metric.

[worklist]: ../docs/metrics-integrator-worklist.md
[identity]: ../docs/metrics-integrator/identity.md
[windows]: ../docs/metrics-integrator/windows.md
[model]: ../docs/model_requirements.md#two-dimensional-time-axis
[resolution]: ../docs/metrics-integrator/resolution.md
[accumulators]: ../docs/metrics-integrator/accumulators.md
[queries]: ../docs/metrics-integrator/queries.md
[oracle]: ../docs/metrics-integrator/fixtures.md
[statsd]: ../docs/metrics-integrator/statsd.md
[readers]: ../docs/metrics-integrator/readers.md
[runtime]: ../docs/metrics-integrator/runtime.md
[limits]: ../docs/metrics-integrator/limits.md
[retention]: ../docs/metrics-integrator/retention.md
[commits]: ../docs/metrics-integrator/commits.md
[publication]: ../docs/metrics-integrator/publication.md
[greptime-parser]: https://github.com/GreptimeTeam/promql-parser/tree/v0.11.1
[greptime-planner]: https://github.com/GreptimeTeam/greptimedb/blob/f4ff272/src/query/src/promql/planner.rs
[greptime-delta]: https://github.com/GreptimeTeam/greptimedb/blob/f4ff272/src/query/src/promql/planner.rs#L4317-L4357
[greptime-range]: https://github.com/GreptimeTeam/greptimedb/blob/f4ff272/src/promql/src/range_array.rs#L24-L64
[promql-rs]: https://github.com/prometheus-community/promql-rs
[promql-rs-source]: https://github.com/prometheus-community/promql-rs/blob/98bc8f13d98f7b0855aa52795df5c8be43a8537f/promql-engine/src/source.rs
[groups]: https://docs.rs/datafusion-expr-common/55.1.0/datafusion_expr_common/groups_accumulator/trait.GroupsAccumulator.html
[otel-prom]: https://opentelemetry.io/docs/specs/otel/compatibility/prometheus_and_openmetrics/
[otel-views]: https://opentelemetry.io/docs/specs/otel/metrics/sdk/#view
[prom-rules]: https://prometheus.io/docs/prometheus/latest/configuration/recording_rules/
[vm-stream]: https://docs.victoriametrics.com/victoriametrics/stream-aggregation/
[dataflow]: https://www.vldb.org/pvldb/vol8/p1792-Akidau.pdf
