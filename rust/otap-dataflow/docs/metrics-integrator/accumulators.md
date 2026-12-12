# Accumulator contracts: what can an edge send to a region?

[Worklist](../metrics-integrator-worklist.md) (C2-C4, E6a) |
[Resolver ledger](resolution.md) |
[Typed plans](queries.md)

An accumulator declares its input, `partial(inputs)`, versioned Arrow partial
schema, spatial and temporal merge, `finalize`, empty/absent result, and how
to retract or rebuild. Staging is valid only if finalizing merged partials
matches direct evaluation of the same accepted input and seal decisions. A
partial must retain every key needed by the parent. Partition **resolved**
contributions; never partition raw cumulative snapshots away from their
predecessors. A retried child commit is not a new partition.

## The merge table

Space means disjoint contributors at the same coverage. For interval rows,
time means disjoint child panes tiling the parent on the [same grid](windows.md).
For snapshots, use the child population **at the parent boundary**, not all
the snapshots within the parent window. Retractability is a property of the
partial, not a promise that its difference is a representable wire value.

| Kind and input | Partial | Merge across space | Merge across time | Retract or rebuild | Scope |
| --- | --- | --- | --- | --- | --- |
| Interval Sum or event count | Sum or count | Add | Add | Subtract old, add new | Counter first |
| Minimum, maximum | Extremum and presence | Min or max | Min/max for interval extrema; replace for a live population | Not invertible; refold retained members | Typed aggregate |
| Last eligible gauge per contributor | Timed value or absence, tie key | Keep contributor identity until selection | Replace at boundary within lookback | Reselect from ordered observations | After counter demo |
| Spatial gauge mean at a boundary | `(sum, population)` | Add both; divide once | Replace | Remove old member's `(v,1)`, add new | After counter demo |
| Ordinary histogram of an interval | Count, buckets, optional sum/extrema | Add compatible distributions | Add | Retract counts/sum when known; rebuild extrema/presence; a negative bucket cannot travel as a delta | After counter demo |
| Gauge histogram of live values | Buckets, population, signed sum | Add disjoint partitions at one boundary | Replace | Remove old membership then insert new | Negotiated snapshot only |
| [Series bottom-k](series-attribution.md) of per-series pane sums | Winners and first excluded rank/key | Union only for disjoint original-series ownership and unchanged weights | Not generally mergeable; aggregate each repeated series at parent interval and rerank | Rebuild from bounded full series state or replay | Optional |
| [Trace reservoir](trace-links.md) of eligible exemplars | Top `m` distinct trace IDs and representatives | Union by trace ID then take top `m` | Same for fixed priorities and compatible policies | Rebuild on withdrawal or changed representative | Optional |

Add child **counts**, not the number of partial rows. For ratios merge each
branch before division; a filter that flips must retract the prior output.
Raw quantiles and unconstrained `topk` are not mergeable by keeping scalar
child answers. Reject plans lacking a bounded partial for the requested
topology. This is different from space-only sketches with a proven
disjointness condition. For `min`, replacing a child minimum of 2 by 8 when
another child has 5 gives 5, not 8.

## Sums, precision and output epochs

Both Counter and UpDownCounter add across writers. For an UpDownCounter at 7
then 4 in one epoch the level is 4 and its change is -3. Another writer
changing by +2 gives a group change of -1. Receiving only the change from
900 to 907 does not reveal the opening 900: do not call the regional result
a lifetime level. Reject negative Counter deltas, incompatible descriptors,
non-finite numbers and overflow. Use checked integer arithmetic, signed
where needed, with sufficient intermediate precision. Never wrap or clamp.

Specify the reduction for finite doubles: bit-for-bit staging requires a
reproducible accumulator and adequate partial precision. Otherwise publish
the plan's numerical error bound and use it in [fixture comparisons](fixtures.md).
Refuse an exact forwarding claim if the representation loses precision.
The [allocation policy](windows.md) governs integer, floating and bucket
splits at boundaries; splitting does not change units. Exact conservation
of a source total does not imply exact knowledge of its subintervals.

The integrator owns an `OutputEpoch`, independent of all input epochs. A
[delta reader](readers.md) gets pane changes; a cumulative reader gets their
prefix from the output start `B`, always with start `B`. Suppose an old epoch
ends at 100 at `B`, with two continuing input baselines 40 and 60. Close the
old epoch; when they reach 43 and 62, the new epoch's first cumulative point
is `(B,t,5)`, not 105. The earlier 100 remains readable. Keep real input
predecessors and use the window policy if one spans `B`; do not manufacture
boundary readings. Checkpoint the output start, prefix and closure alongside
the recoverable ledger. Neither a reader reconnect nor switching its
temporality starts a new epoch.

### Embedded service counter totals

`InputJournal::evaluate_service_counters(opening, closing, name, unit)`
reads a clocked journal through `closing`. Both positions must name
recorded event-time cutoffs. The result groups whole changes in
`(start, end]` by `service.name`, after resolving each writer and label
set. Earlier input supplies predecessors. Select the epoch's opening
cutoff for a cumulative subtotal or a later opening cutoff for a shorter
interval. This evaluation neither publishes a commit nor retires state.
The [embedded publisher](commits.md#embedded-service-counter-publication)
materializes a selected cumulative result for reads after restart.

The [timeout fixture][service-fixture] yields `123` with uncertainty while
B is missing. B's return in its confirmed epoch raises the total to `127`
once. Reported endpoints in the same epoch can establish a whole change
across a gap without establishing the rate inside it. A range that starts
before an unknown baseline or includes an unresolved gap remains uncertain.
Receipt deadlines never serve as measurement timestamps.

This evaluator uses the **strict** window policy. It omits a source
interval that would need splitting at either boundary or an epoch
handoff, counts it in `unallocated_intervals`, and marks the subtotal
uncertain. A missing number is distinct from a measured zero. Integer
addition is checked; mixed integer/double reductions and overflow are
errors. Doubles are summed in event order per contributor and then in
contributor-key order. For up to 4,096 nonnegative changes, use a relative
tolerance of `1e-12` against the sum of the represented changes; an
all-zero sum is exact.

[service-fixture]: ../../crates/core-nodes/src/processors/metrics_integrator/epochs/tests/service.rs

## Gauge populations

Select one live value per contributor as in [resolution](resolution.md).
In the [gauge fixture](fixtures.md#resolver), values `2,4,6` on one edge
and `12` on another yield partials `(12,3)` and `(12,1)`. The mean is 6,
not the mean of edge means, 8. An unchanged next snapshot is still `(24,4)`,
not `(48,8)`. An empty population has no mean.

The optional `gauge_histogram_snapshot` schema counts **current members**.
Bind finite, strictly increasing explicit upper-inclusive bounds and a unit.
The first bucket includes underflow and the last overflow. With bound `[0]`,
hosts at -4 and 6 give `[1,1]`, count 2, sum 2. Move the second to -1:
`[2,0]`, count 2, sum -5. Mark the first absent: `[1,0]`, count 1, sum -1.
Expiration removes membership, not a zero-valued replacement. Falling bucket
counts across snapshots are not resets.

Associate key, layout, boundary, generation, writer, partition and
[commit identity](publication.md) with the partial. Reject overlapping
populations, incompatible units/layouts or conflicting publications.
Distinguish a known empty partition (population and sum zero) from silence:
coverage is proved by committed progress, including a seal-only commit when
no cells exist, not by manufacturing a zero series. A cutoff missing a
required partition is incomplete. Gate plan binding and wire capability;
without the negotiated snapshot type, reject the requested output. Ordinary
OTLP histograms and Prometheus/OpenMetrics counter-style `_bucket`/`_sum`/
`_count` exposition are not representations of these snapshots.

## Ordinary histogram intervals

Bind a target layout and unit for the generation and normalize each endpoint
**before** differencing cumulative measurements per contributor. A delta
needs no predecessor. Count and every bucket must have nonnegative integer
changes, including the exponential zero bucket; the buckets must sum to
count. With bounds `[5,10]`, cumulative buckets `[2,1,1]` then `[3,3,1]`
yield `[1,2,0]`, count 3. Coarsening to `[10]` gives `[3,0]`, still 3.

- Explicit bounds must increase strictly; counts have one extra overflow
  bucket. Coarsen only to a subset of source bounds by adding adjacent
  whole buckets. A count-only distribution cannot satisfy a bucketed rule.
- For exponential buckets, compute signed index `i = offset + position`
  separately on each sign. To lower scale by `d`, add into `floor(i / 2^d)`,
  align offsets, and add the zero counts separately. Initially require equal
  zero thresholds. Reject upscaling, layout bucket splits, cross-family
  conversions, oversized spans and arithmetic overflow before allocation.
- Difference an optional sum only if both endpoints supply it; merge sums
  only if known throughout. Absence is not zero. Combine interval extrema
  only if every nonempty part supplies them. A first known-zero interval can
  retain its extrema; later differences of lifetime extrema cannot. For a
  time split, [windows](windows.md) assigns each bucket separately, derives
  count from assigned buckets, splits the sum proportionally and omits split
  extrema. That policy divides **time**, not a bucket's value range.
- If an accepted replacement lowers a child bucket from 4 to 3, rebuild
  or retract the old partial locally. Publish a **full** distribution on a
  capable link: an unsigned bucket delta cannot encode -1.

Use the existing [metric views][views] and [record builders][builders] for
I/O. Report and exclude a valued gauge missing its number, a histogram
without temporality, or a Summary with unmergeable precomputed quantiles.
Pass eligible input exemplars, including original value, time, attributes
and trace/span IDs, to the bounded [trace sampler](trace-links.md) before
projection. They are not measurements to add a second time.

## Derive open aggregates; drain at seal

The bounded [contributor ledger](resolution.md) is authoritative while a
pane can change. One pane's working groups may cache a fold of those rows;
an insertion or child replacement can invalidate and rebuild that fold.
The [DataFusion 55.1 `GroupsAccumulator`][groups] can fold local batches
with `update_batch` and merge compatible partials with `merge_batch`.
`state(EmitTo)` **and** `evaluate(EmitTo)` remove emitted groups; neither
is a snapshot. Drain a pane once at seal, using stable cell keys rather
than transient group indices. If partials are needed for staging, drain
state and finalize from those partials; do not expect a second drain to
yield the values. A provisional read uses a bounded fold of the ledger,
never a destructive read of the only live state.

No separate rotating open-aggregate store is needed. A [checkpoint](commits.md)
covers sealed cells, output epochs, and the ledger or bounded recipes for
[replay of retained input](retention.md) at the cut. For sums, gauges and
histograms, charge temporary fold arrays, retained input and reconstruction
work to the [limits](limits.md). Recovery or a failed extraction refolds
from the last complete commit; never reconstruct a partial by adding
finalized averages, quantiles or extrema. A read, checkpoint, late open
update and restart must agree with one uninterrupted fold.

[views]: ../../crates/pdata-views/src/views/metrics.rs
[builders]: ../../crates/pdata/src/encode/record/metrics.rs
[groups]: https://docs.rs/datafusion-expr-common/55.1.0/datafusion_expr_common/groups_accumulator/trait.GroupsAccumulator.html
