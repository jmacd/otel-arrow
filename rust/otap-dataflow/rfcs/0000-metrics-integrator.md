# Metrics integrator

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

The OpenTelemetry Metrics SDK defines a MetricReader interface for
SDKs to support periodic push-based readers mixed with on-demand
pull-based readers, with independent control over what each reader
through its Views specification. Metrics collection has the same
demands that are placed on the SDK MetricReader and Views interfaces;
to support multiple readers with independently varying aggregation,
interval, and metric rename settings. SDKs are defined as
[single-writers][SINGLEWRITER] automatically, which makes this task
relatively simple. The integrator general has a more difficult task of
re-establishing the single-writer property for itself after dealing
with multiple writers.

[SINGLEWRITER]: https://opentelemetry.io/docs/specs/otel/metrics/data-model/#single-writer

Metrics integrator is designed to solve these problems, implement
necessary aggregation logic with every attention to the OpenTelemetry
metrics data model. We expect:

- Conservation of rate, average, and total values when aggregated
- Attention to gaps, overlaps, and missing data in timeseries
- Maintenance of single-writer rule, start-time semantics.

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

### Reader contracts

A reader can request a point-in-time value or an incremental update since
a cursor. For a sum, each `__temporal` revision represents the total since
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

### Durability

The default mode uses two Quiver instances. For the input, an ordinary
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

Integrator deduplicates the input using point identity (with or
without `__temporal`) according to its identifying metric, scope, and
resource attributes, data point kind, metric named, metric attributes,
start and end timestamps. If a point arrives with identical values,
integrator will not apply any change. Input `__temporal` attributes
are removed after aggregation into the snapshot.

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
leave a reader observing a gap instead.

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

The integrator avoids maintaining full input cardinality. The output
`__spatial` is implicit, as it belongs to this instance.  The
`__temporal` attribute is materialized in the snapshot.

The integrator maintains full output cardinality. The integrator is
required to support more than 2^16 points per metric type per
snapshot. The integrator is required to store full output cardinality
in metric snapshots.

A monotonic counter keeps every accepted contribution in its output
total for the life of the output epoch. If A contributed `100` and B
contributed `20`, retiring A leaves `120`. If A instead resets to a known
zero and contributes `3`, the total becomes `123`. Keep or recover the
per-writer predecessor needed to distinguish a reset from an increment.
An UpDownCounter can contribute a measured negative change; disappearance
alone is not a decrement. A gauge reports a level or absence, not the
difference from the reader's previous level.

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

When an expected reporting interval passes for a previously active series
without a point or an explicit series end, represent the inferred gap as
`UNCERTAIN | NO_RECORDED_VALUE`. A late measurement within the acceptance
window can replace this marker. A timeout describes what the reader has
observed; it does not declare that the writer ended its epoch.

At the region, west and east are ordinary OTAP inputs to the same integrator.
If west contributed `7` and east `5` in a five-minute window, a later gap in
west's series leaves the observed total at `12`. The aggregate can carry
`UNCERTAIN`, but it has a value. `NO_RECORDED_VALUE` belongs on the missing
interval. Neither calculation requires a roster of all writers.

The point value of the identical metric timeseries where
`start_time_unix_nano` equals `time_unix_nano` is the first
observation in its series. When evaluating the value of a timeseries
at a point in time, use the most-recent series with
`start_time_unix_nanos` less than or equal to the current time, then find
points with `time_unix_nanos` overlapping the desired range within that
epoch, respecting any explicit `END_OF_SERIES`.

### Counter interpolation

OpenTelemetry Counter and UpDownCoutner instruments register as
monotonic and non-monotonic sum values. With temporality considered,
they may appear in both cumulative and delta forms. Counter data point
values are interpolated when they are received and do not align with
their configured global window alignment. When an OpenTelemetry metric
datapoint overlaps with more than one temporal slice of the output
metric space, the following is performed:

- Find the nearest point of the same series defined before the end of
  a temporal slice. Find the youngest point defined on or after the
  boundary value in question.
- Use linear interpolation between the two adjacent points.

### Schema enforcement

The integrator determines the output schema for each metric from the
input timeseries. The default behavior is to emit full cardinality;
when it detects multiple schemas in use, they register as independent
writers. When the integrator detects multiple schemas in use, it warns
the user.

The user can configure the expected dimensions for metric names using
a schema registry, allowing configure output dimensions correctly at
start time, to quiet warnings about mixed schemas.

### Diagnostics

The integrator will log and metric about problematic metric input data:

- Data point type mismatch
- Mixed metric schemas
- Overlapping timeseries
- Missing start time
- Etc.
