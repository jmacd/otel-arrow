# Metrics integrator

This RFC defines the metric and reader semantics. The [implementation
worklist](../docs/metrics-integrator-worklist.md) tracks delivery and links
to the storage design, experiments and reference fixtures.

## Design objective

The integrator is a metrics processor node for OTel-Arrow DFE that
maintains a consistent slice of metrics state used as a platform for
querying and aggregating metric streams on the collection path, giving
users the ability to shape and control the cost of timeseries
collection.

The normal mode of operation uses persistent metric snapshot
coordinated with durable ingest queue, both managed by the Quiver
library. Optionally, the node supports in-memory delivery, at the risk
of reporting incomplete or incorrect data.

The objective is a metrics engine for the OpenTelelemetry Metrics data
model capable of aggregation in multi-stage push- and pull-based
metrics collection pipelines, including environments with mixed
aggregation temporality. The integrator is required to perform
safe/correct cardinality reduction for high-cardinality inputs.

[OpenTelemetry SDK Views][sdk-views] let an application select instruments,
choose an aggregation and keep the attributes that identify each output
series. The integrator applies that idea in the collector: its inputs are
already metric streams from many writers rather than measurements from one
process. It must resolve each writer's contributions before projecting away
its identity, so that the collector is the [single writer][SINGLEWRITER]
of the resulting stream. Independent readers can then push or pull it.

The [Lightstep Go metrics SDK][lightstep-sdk] illustrates how accepting
deltas makes retirement possible. A synchronous counter accepts increments.
At collection the SDK [merges the increments since the previous
collection][lightstep-accumulators] into the aggregate. It can then
[retire an idle input record][lightstep-records] while its [cumulative
collector][lightstep-collectors] keeps the total. The next increment
can be added without looking up the retired record's last value.

**The requirement is to limit state under cardinality churn and retire
identities without losing or double-counting accepted contributions.**
One implementation feeds interval deltas into grouping, even for
cumulative output. Native deltas already describe a change. For cumulative
inputs, the resolver retains or recovers each writer's predecessor, emits
the measured change, and reports gaps separately. Converting to deltas
moves that state to the resolver; it does not eliminate it.

A direct cumulative implementation could instead keep each live writer's
accounted contribution and a subtotal for closed epochs. Folding a final
contribution into that subtotal preserves the number, but does not by itself
make the writer safe to forget: a retry must not add it again. A timeout
leaves the epoch open. If a silent writer returns at `24`, the service total
alone cannot tell whether it already includes `20` from that writer.

**A cardinality limit controls admission; retirement makes room for new
identities as old ones disappear.** For example, short-lived pods can
leave a collector with one service counter but thousands of pod
baselines. Either implementation must enforce [state limits][limits] before
and after grouping. If no identity can be safely reclaimed at the hard
limit, apply backpressure. To retire silent writers, the integrator needs
an orderly reset of its own: a [durable output-epoch rollover](#cardinality-limits)
that readers can see in the cumulative start timestamp. This is a
requirement of the integrator, not a reset policy prescribed by SDK Views.

[SINGLEWRITER]: https://opentelemetry.io/docs/specs/otel/metrics/data-model/#single-writer
[sdk-views]: https://opentelemetry.io/docs/specs/otel/metrics/sdk/#view
[limits]: ../docs/metrics-integrator/limits.md
[lightstep-sdk]: https://github.com/lightstep/otel-launcher-go/tree/9d691d16c457943809a4098fc45fdb0cd1ffac43/lightstep/sdk/metric
[lightstep-accumulators]: https://github.com/lightstep/otel-launcher-go/blob/9d691d16c457943809a4098fc45fdb0cd1ffac43/lightstep/sdk/metric/internal/viewstate/accumulators.go
[lightstep-records]: https://github.com/lightstep/otel-launcher-go/blob/9d691d16c457943809a4098fc45fdb0cd1ffac43/lightstep/sdk/metric/internal/syncstate/sync.go
[lightstep-collectors]: https://github.com/lightstep/otel-launcher-go/blob/9d691d16c457943809a4098fc45fdb0cd1ffac43/lightstep/sdk/metric/internal/viewstate/collectors.go

Metrics integrator is designed to solve these problems, implement
necessary aggregation logic with every attention to the OpenTelemetry
metrics data model. We expect:

- Conservation of rate, average, and total values when aggregated
- Attention to gaps, overlaps, and missing data in timeseries
- Maintenance of single-writer rule, start-time semantics.

## Spatial and temporal slices

Each colored block is a counter history. Height shows requests per second.
Observed time runs horizontally; depth shows what had arrived by a given
time. A late observation can change the rate for an earlier window.

Within a region, the integrator sums across pods and keeps `service` and
`route`. The 36 pod histories become six regional histories, one for each
service and route pair.

![Regional integrator: 36 pod histories become six service-route histories][regional-rollup]

[regional-rollup]: images/metrics-integrator-pod-rollup.svg

West, Central, and East each publish those six histories. The global
integrator sums across regions at the same observed time and arrival cutoff.
Its state still has six histories, with the same service and route keys.

![Global integrator: three regions contribute to six service-route histories][global-rollup]

[global-rollup]: images/metrics-integrator-global-rollup.svg

Follow `orders /read` for the one-second window ending at 12:00:10 UTC.
Two late requests raise West's rate from 3 to 5 requests/s at 12:00:19.
When the correction reaches the global integrator at 12:00:24, its rate for
that same second rises from 7 to 9 requests/s. Each stage adds a layer to
that history when the correction arrives there.

![West gains a second layer and global gains a third for the same window][late]

[late]: images/metrics-integrator-local-global-arrivals.svg

The test for a staged aggregation is whether it gives the same answer as
aggregating the same observations directly. For a mean, the edge must retain
both the sum and the population at the evaluation boundary. If west observes
`2, 4, 6` and east observes `12`, each edge has a sum of `12`, but their
populations are `3` and `1`. The regional mean is `24/4 = 6`; averaging the
two edge means gives `8`. See the [merge table] for other metric kinds.

[merge table]: ../docs/metrics-integrator/accumulators.md#the-merge-table

## Extending OpenTelemetry Metrics data model

This RFC proposes the following point flags and attribute conventions.
The new flag names describe semantics; no OTLP bit assignments are assumed.
`NO_RECORDED_VALUE` is an existing OTLP flag.

1. New metric data point flag UNCERTAIN for use in cases where the
   point may contain duplicate or missing data as a result of
   incomplete information.
2. New metric data point flag REPEATED for use in cases where the
   point is a known duplicate for aggregation with earlier copies of itself.
3. `END_OF_REVISIONS`: the writer will produce no newer revision of this
   point. The series can report another measurement interval.
4. `END_OF_SERIES`: this point's end timestamp is the end of this writer's
   series epoch. Points in that epoch can still receive revisions.
5. New general conventions for maintaining the single-writer property,
   using two leading underscores in the attribute key
   (`__pipeline=A`). These artificially construct a slice of the
   metric collection space defined as a single-writer stream.
6. New specific conventions used by integrator to signify spatial and
   temporal single-writers for correct multi-stage aggregation,
   `__temporal=<sequence>` (int64) and `__spatial=<name>` (string).

The use of double-underscore to mean "labels that are dropped" is a
norm established in Prometheus, with variables like `__address__` and
`__meta_`-discovery target variables used in relabeling rules, and in
Prometheus serverthe `external_labels` `__replica__` label is used to
distinguish replicas in a multi-collector arrangement. We adopt that
principle here.

```yaml
global:
  scrape_interval: 30s
  external_labels:
    cluster: prod-monitoring  # global properties
    __replica__: prom-a       # distinguish replicas
```

This design prescribes the use of spatial and temporal attribute
markers so that consumers are able to safely drop these attributes by
means of correct aggregation logic as specified in the [OpenTelemetry
Metrics data model][DATAMODEL].

[DATAMODEL]: https://opentelemetry.io/docs/specs/otel/metrics/data-model/

## Detailed design

### Configuration

Integrator's configuration model includes:

- Global window alignment
- List of output configurations (like SDK MetricReaders)
- Settings:
  - Past acceptance window
  - Future acceptance window
  - Input cardinality limits
  - Storage time-to-live
  - Missing data tolerance and behavior
  - Checkpoint interval

Each output configuration includes:

- Push or pull exclusively:
  - Push: output port name, export interval
  - Pull: extension name
- List of policies (like SDK Views)
  - Selector
  - Attributes
  - Mutation
  - Aggregation
  - Cardinality
- Decrees:
  - Is this reader definitely a single-writer?

This configuration resembles the OTel Metrics SDK configuration
corresponding to the its MetricReader interface. While SDKs are not
specified to implement distinct Views per reader, integrator supports
per-output view-equivalent configuration.

The "decrees" area is for configuring properties that cannot be
internally established. If the reader definitely a single-writer,
`__temporal` and `__spatial` attributes will not be observed.
Nodes with final aggregation responsibility and push-based outputs
will delay data until the close of the acceptance window, since they
cannot produce temporal slices.

For example, a final push reader can sum across routes and send a delta
per service for each minute after the acceptance window closes. A scraper
can independently request cumulative totals by service and route from the
same snapshot.

### Reader contracts

A **cursor** records how far a reader has read. A reader can request a
point-in-time value or an incremental update since its saved cursor.
For a sum, each `__temporal` revision represents the total since
the start of the series epoch. A delta reader gets `new_value - old_value`,
the same calculation a Metrics SDK uses to convert cumulative observations
of an asynchronous counter to delta. Here the reader supplies the
previous revision.

Suppose a counter opens a minute at `100`, reaches `107` at revision `r1`,
and closes at `109` at `r2`. A cumulative read at `r2` returns `109`. A
delta from the minute opening returns `9`; a delta from `r1` returns `2`.
If both revisions describe that same minute, `2` corrects that minute.
Reading the same pair of revisions again gives the same answer.

Return the ending cursor with the result. A per-series cursor identifies a
revision of that series; a cursor for a whole reader identifies one
consistent snapshot, including series that appeared or ended. If the
previous revision has expired or belongs to a different epoch, report the
gap or reset rather than subtracting from zero.

In durable mode, acknowledging input means it can be recovered. Its effect
becomes visible when the integrator publishes the corresponding result.
A scrape reads one published snapshot from start to finish, even if a
newer one appears mid-response. Scraping neither closes a window nor
advances another reader's cursor.

### Cluster and global aggregation during a WAN outage

Each cluster aggregates its workloads once and serves two readers. The local
dashboard reads 10-second counts by service and route over the cluster
network. The other reader pushes 1-minute deltas by service to the global
integrator. Each point's `__spatial` key identifies its cluster writer.
For the same writer, service, and minute, `__temporal` orders revisions of
that point. The point's event timestamps place it in the 5-minute fleet window.

Suppose cluster B loses its WAN connection. Clusters A and B continue serving
their local dashboards, and A continues to reach the global site.
For the checkout minute ending at 12:02, the global stage has accepted four
requests from A and three from B. B now counts five locally, but its revised
point has yet to reach the global stage.

When exports resume, B sends the retained correction of `+2` with
`__spatial="B"`, `__temporal=r2`, and the original minute's timestamps. If
the fleet window still accepts updates, B's contribution rises from three
to five; A's stays at four. A retry of B's `r2` leaves the total at nine.
If B's history expires or the window closes before backfill, the fleet view
retains a gap for that minute.

### Durability

The default mode uses two Quiver-backed stores. For the input, an ordinary
ingest queue similar to the durable buffer processor writes data to
persistent storage to ensure reliable delivery. Without a persistent
queue, the integrator determines that an earlier copy of itself could
have been running up until the moment it started; in this case all
output points falling into the acceptance window at start will have
the `UNCERTAIN` bit set. With persistent storage, the integrator resumes
from its published snapshot and accepted input. Quiver's replay bookmark
pins the oldest input segment still needed, including any early input for
a later window. It advances only after the new snapshot is durable.

The metric state snapshot is the full representation of the
integrator's metric data set, at a specific time, in a the form of OTAP
metric data memory-mapped from Quiver. This state covers closed
windows from before its acceptance window and open windows still
accepting new points.

The cutoff marks how far the evaluator read; the bookmark marks the first
segment it still needs. For example, a cutoff in segment `42` can leave the
bookmark at `41` if that segment holds early input for the next minute.

On restart, the [published head][publication-order] determines which work
remains. If the old head survives, the queue still holds the input to
rebuild the minute. If the new head survives with the old bookmark, recovery
can advance the bookmark without counting the published minute again.

[publication-order]: ../docs/metrics-integrator/commits.md#publication-order

### Temporal alignment

The integrator computes aggregates using event timestamps over the
input data according to the OpenTelemetry metrics data model.

The global interval aligns to midnight UTC. Request metadata carries the
interval (e.g., `__interval=10s`).

- If >= 1 second, must divide 60s without remainder: 1, 2, 3, 4, 5, 6,
  10, 12, 15, 20, 30s are valid
- If >= 1 minute, must divide 60m without remainder: 1, 2, ... 30m are
  valid
- If >= 1 hour, must divide 24h without remainder: 1, 2, 3, 4, 6, 8,
  12h are valid
- If >= 1 day, ... (follow the SQL standard)
- If less than 1s, must be an exact binary fraction of 1: 1/2s, 1/4s, ...,

The minute ending at 12:01 covers `(12:00,12:01]`: a measurement at
exactly 12:01 belongs to that minute.

Configured rollups require **perfect subsetting**: grids share a UTC
origin and every parent window consists of whole child windows. For
fixed periods, the parent period must be an integer multiple of the
child period. Accept `10s -> 1m -> 5m`; reject `10s -> 15s` even though
both divide a minute. Interpolation is for unaligned raw input, not for
combining configured stages.

When data arrives (by push) with `__temporal` set, integrator tracks
its signal-writer identity to ensure inputs are not counted
twice. When data arrives from SDKs sending directly, single-writer is
presumed.

Resolve each writer's contributions **before** dropping its identity. A
delta sum supplies the change for its interval; a cumulative sum is
differenced against that writer's own baseline. Two writers can each
contribute `7`. A retry of one writer's point, with the same series,
start and end timestamps, revision (if present), value and flags, adds
nothing. A newer revision can leave the value unchanged but end the series.
An integrator that publishes revisions assigns its own `__temporal` to
the grouped output.

During the acceptance window, late input can produce a new revision of
the same point. A push reader can deliver successive differences (`7`,
then `2`); it must not deliver the revised minute total `9` as a second
increment. A retry reuses the same revisions.

### Single-writer property

The [single-writers][SINGLEWRITER] property is maintained using
`__spatial` and `__temporal` attributes.  Unless an integrator is
declared as the final aggregator, it will output `__spatial` and
`__temporal` attributes to maintain distinct stream identity for
downstream consumers.  These attributes are computed by the integrator
and propagated from integrator to integrator for successive stages of
metrics aggregation.

When two cumulative series claim the **same writer and output identity** over
the same event time, prefer the series with the later `start_time`. Keep the
older series up to that start and prune its remaining fragments. Warn with
the writer, both starts, and the handoff time. A late packet from the older
epoch cannot move the handoff. Distinct writers still contribute independently.

If the handoff falls between observations, interpolate on the older series
up to the handoff, then count changes from the younger series' own baseline.
A conflicting pair with identical starts has no younger member; report that
ambiguity separately.

The `__spatial` attribute is set to a string, could be host name or
instance name. The spatial attribute setting should be unique within
its output domain, among the set of inputs seen by downstream
consumers. If the user does not define this property (and unless
integrator is declared final), the `__spatial` attribute will be set
to a random string retained across restarts of the same writer.

The `__temporal` attribute is used by integrator to indicate
successive aggregates for a data point to allow late-arriving
information. Integrator readers observe successive metric data points
with identical timestamps `start_time_unix_nano`, `time_unix_nano` and
ascending `__temporal` attribute as follows:

- The publication time assigned to the revision, in Unix milliseconds: `T`
- The point sequence number in the range `[0,1e6)`: `S`
- The `__temporal` value is `T*1e6+S`.

Revisions must remain ordered across restarts and clock changes. A read
or retry reuses the published `__temporal`; it does not mint a revision.

### Two ways a writer can finish

`END_OF_REVISIONS` is about **revision order** (the arrival-time axis).
For this writer, series and measurement interval, the marked revision is
the last one the writer will produce. An older revision or a retry can
still arrive later. `END_OF_SERIES` is about **measurement time**: after
the indicated end, readers should expect no later intervals in this
writer's epoch. It says nothing about another writer of the same metric.

The flags are independent of each other and of value presence. For example,
west can report a last measurement of `7` with `END_OF_SERIES`, then correct
that same interval to `9` with both flags. The value changes; the epoch's
end does not. Conversely, a minute can carry `END_OF_REVISIONS` while west
continues reporting the next minute. These meanings also apply when a final
reader omits `__spatial` and `__temporal`.

**Suggested SDK behavior:** on graceful shutdown, an OpenTelemetry SDK
could mark the last exported measurement of each series epoch it is ending
with `END_OF_SERIES`. Preserve the measured value, including zero; if there
is no last value to report, use `NO_RECORDED_VALUE | END_OF_SERIES`.
Add `END_OF_REVISIONS` only if no further revision of that point will be
produced. An ordinary flush does not end a series. Shutdown notification
is best effort: a crash, lost export or SDK without this extension can
leave a reader observing a gap instead. Receiving the end marker explains
silence **after** its measurement time. It does not repair an earlier gap
or declare the end of an aggregate to which this writer contributed.

### Entities

The rules for aggregation outlined here are meant to safely remove
input timeseries identity and produce new timeseries identity with
aggregated output timeseries identity. OpenTelemetry distinguishes
between identitying and descriptive attributes in its [Entities data
model][ENTITIES].

Integrator supports a configurable set of recognized entities it will
use to associate with a single-writer. In general, it is not safe to
remove identifying attributes without aggregation. However, it always
safe to remove descriptive attributes from metric timeseries, even on
arrival since by definition removing a descriptive property should not
cause an identity conflict.

When stored in a metric snapshot, the complete identity for data
points is defined by point resource and/or point scope attribute
values, as described in a [pending pull
request](https://github.com/open-telemetry/opentelemetry-specification/pull/5361),
combined with the metric name, retained point attributes, timestamps and
`__spatial`. How the snapshot stores revisions is an implementation detail.

[ENTITIES]: https://opentelemetry.io/docs/specs/otel/entities/data-model/

### Cardinality limits

Grouping reduces **output** cardinality. A single output counter can still
depend on many input series whose histories the integrator must distinguish.
The output `__spatial` is implicit, as it belongs to this instance. The
`__temporal` attribute is materialized in the snapshot.

A snapshot retains the full output cardinality, including more than
2^16 points of one metric type. OTAP's 16-bit metric IDs join metrics
to points within a batch; they do not number series across the snapshot.

A monotonic counter keeps every accepted contribution for the life of its
**output epoch**. After an input series disappears, keep or be able to
recover its identity, epoch, last accounted value and time, and unresolved
gaps. This need not keep every raw point in RAM: a checkpoint or retained
input can supply the evidence. A timeout is not a safe eviction boundary.
Cumulative aggregations **must support durable output-epoch rollover**.
The rollover policy chooses a seal boundary `B`. Record that decision and
its input cut, then publish `B` as the new output `start_time_unix_nano`.
Recovery reuses the recorded boundary. For the strict service profile,
[`max_output_epoch_age`][rollover] selects a maximum age aligned to the
rule's seals; omission retains one output epoch. Durability is required
regardless of what triggers rollover.

The strict service timer uses the past acceptance window (`lateness`)
once: it can close `B` at `B + lateness`. The recorded rollover ends
acceptance through `B`. It checkpoints already received observations
after `B` and their dependencies with the old aggregate. Pull readers
retain the published result independently of the raw input.

After publication, release a disappeared contributor's evidence only when
late correction, replay and retry no longer need it. Carry continuing
writers' baselines into the new epoch so their old totals are not counted
again. A gauge's live population can shrink on absence; an UpDownCounter
can have a measured decrease, but disappearance itself is not a decrement.

[rollover]: ../docs/metrics-integrator/commits.md#durable-service-output-epoch-handoff

### Arrow IPC snapshot representation

The integrator uses one Quiver snapshot per instance. The snapshot
uses global window alignment; readers are expressed as queries. The
`__spatial` and `__temporal` attributes are expressed as OTAP metric
datapoint attributes.

A snapshot can span many record batches. In the [layout experiment][layout],
one manifest names immutable IPC segments by series key range. A writer
can replace a whole range or publish only its changed rows. With a limit
of `D` overlays, a point lookup consults at most `D + 1` segments; the
writer compacts on the next update to a range at its limit. Readers can keep
reading the old cut while a Prometheus scrape reads the new one.
Packing several ranges' patches in one IPC segment lets a scrape reuse the
mapping, while a point lookup pays to verify the whole segment.

[layout]: ../docs/metrics-integrator/fixtures.md#large-snapshot-layout-experiment

An additional implementation-defined attribute value `__integrator`
stores internal state used to avoid deduplication of the inputs that
map to each output aggregate.

The OTAP metric point tables in a metric snapshot are sorted by entity
and scope identity, metric name, `start_time_unix_nano`,
`time_unix_nano`, the output metric attributes, and lastly `__spatial`
and `__temporal` attributes.

The integrator maintains a configurable number of `__temporal` points
per spatial series, depending on reader requirements.

### Gaps and start time

The metrics data model and its supplemental guidelines explain how to
recognize timeseries gaps, in particular the `NO_RECORDED_VALUE` data point
flag. Cumulative sums use the output epoch start as `start_time_unix_nano`;
delta sums use the start of the interval they describe. As
permitted by the OpenTelemetry data model, the integrator sets
`start_time_unix_nano` even for gauge timeseries to signify an
unbroken sequence of measurements; this enables overlap detection,
too.

The **integrator**, before grouping, detects inactivity per previously
observed writer and series. If no point arrives for the configured period
and no `END_OF_SERIES` was received, publish a missing observation:
`NO_RECORDED_VALUE`, with the proposed `UNCERTAIN` flag for the inferred
gap. An explicit no-value point also records absence; only `END_OF_SERIES`
declares a definite end. Push the missing transition at least once; expose
the same transition to pull readers for a visibility period without
consuming it on a GET. A timely late observation can revise an open gap.

**Uncertainty follows the computation.** Suppose A and B have contributed
`100` and `20`. B goes silent without an end marker and A adds `3`.
The aggregate is **`123` with `UNCERTAIN`** wherever B's gap could change
the answer. It is not `103`, zero, or a no-value point. Downstream stages
carry that uncertainty into results that depend on the gap. If B's `20`
had arrived with `END_OF_SERIES`, the same total would be `123` without
uncertainty from B's *subsequent* silence. A clean end says nothing about
coverage before it. This computation needs no roster of all possible writers.

The Prometheus receiver should be stateless across scrapes: preserve a
reported `_created` and leave an unreported start absent. Ordinary
Prometheus supplies no producer-declared end when a series disappears.
A measured `up=0` describes target reachability; a missing `up` point is
itself an absence. Neither ends the associated series. Start with the
per-series inactivity timeout; resource-wide `up` propagation is future work.

Prefer sender-provided starts. Otherwise the integrator must retain or
read back timestamped observations for each contributor and reconstruct
epochs in measurement-time order. Never compute a rate across an unresolved
reset. A counter falling from `907` at time 20 to `2` at 30 without a
reported start establishes `(30,30,2)`: the rate over `(20,30]` is unknown.
If the sender instead reports a genuine start of 25, the `2` belongs to
`(25,30]`. A decrease with an explicitly unchanged start is inconsistent.

The point value of the identical metric timeseries where
`start_time_unix_nano` equals `time_unix_nano` is the first
observation in its series. When evaluating the value of a timeseries
at a point in time, use the most-recent series with
`start_time_unix_nanos` less than or equal to the current time, then find
points with `time_unix_nanos` overlapping the desired range within that
epoch, respecting any explicit `END_OF_SERIES`.

### Counter interpolation

OpenTelemetry Counters and UpDownCounters produce monotonic and non-monotonic
sums, respectively, in either cumulative or delta form. When an input interval
crosses an output window boundary, linear interpolation allocates its change
in proportion to the time spent on each side. For cumulative input, use the
reading at the boundary if present; otherwise, interpolate between the
immediately preceding and following observations in the same series epoch.

For pull input, scheduling a scrape shortly before a boundary gives the
target a chance to sample near it. The lead time is a scheduling choice,
not a correction to point timestamps. Latency varies: a request started
before the boundary can sample after it. Use sample time to place the
point and receipt time to determine when it is available. If the target
supplies no timestamp, use the receiver's timestamp convention; the exact
sampling instant within the scrape is unknown.

For example, suppose samples arrive with event times of 9 s and 21 s. At
the 20 s boundary, a gauge uses the 9 s reading if it is within lookback.
A counter can use both readings to estimate its value at 20 s.

Suppose the first `requests` point reads `900` with
`start_time_unix_nano == time_unix_nano`. This marks an unknown start: `900`
establishes the baseline and contributes **zero requests**. The next readings
in the same epoch are `906` at 15 seconds and `918` at 30 seconds.

The 10-second boundary is two-thirds of the way from `900` to `906`, so its
estimated reading is `904`. At 20 seconds the estimate is `910`, one-third
of the way from `906` to `918`. Subtracting the baseline gives cumulative
outputs of `4`, `10`, and `18`. The window deltas (`4`, `6`, and `8`) sum
to the observed increase: `918 - 900 = 18`. Only its allocation across
windows is estimated.

For an integer increase of `5` spanning two equal panes, independent
rounding could yield `2 + 2` or `3 + 3`. Instead, round the cumulative
share at the shared boundary once and take differences: the panes receive
`2 + 3` or `3 + 2`. The [allocation rule] reproduces the same split on
replay. A coarser stage adds those whole panes without rounding again.

[allocation rule]: ../docs/metrics-integrator/windows.md#what-goes-into-a-pane

### Schema enforcement

The integrator determines the output schema for each metric from the
input timeseries. The default behavior is to emit full cardinality;
when it detects multiple schemas in use, they register as independent
writers. When the integrator detects multiple schemas in use, it warns
the user.

The user can configure the expected dimensions for metric names using
a schema registry, allowing configure output dimensions correctly at
start time, to quiet warnings about mixed schemas.

The admin aggregate endpoint illustrates why a scope name alone cannot
define a reader's schema. [open-telemetry/otel-arrow#4670][admin-aggregate]
proposes preserving `messages`, `items`, and `size` when separate
descriptors contribute them to `node.input`. An integrator reader should
likewise retain every selected instrument and check that same-name
definitions are compatible before combining their values.

[admin-aggregate]: https://github.com/open-telemetry/otel-arrow/pull/4670

### Diagnostics

The integrator will log and metric about problematic metric input data:

- Data point type mismatch
- Mixed metric schemas
- Overlapping timeseries
- Missing start time
- Etc.
