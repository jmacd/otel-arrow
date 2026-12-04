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

These qualities are not achievable without minor extensions to
OpenTelemetry protocol, breifly summarized:

1. New metric data point flag UNCERTAIN for use in cases where the
   point may contain duplicate or missing data as a result of
   incomplete information.
2. New metric data point flag REPEATED for use in cases where the
   point is a known duplicate for aggregation with earlier copies of itself.
3. New metric data point flag TERMINAL for the final observation in a series.
4. New general conventions for maintaining the single-writer property,
   using two leading underscores in the attribute key
   (`__pipeline=A`). These artificially construct a slice of the
   metric collection space defined as a single-writer stream.
5. New specific conventions used by integrator to signify spatial and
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

### Durability

The default mode uses two Quiver instances. For the input, an ordinary
ingest queue similar to the durable buffer processor writes data to
persistent storage to ensure reliable delivery. Without a persistent
queue, the integrator determines that an earlier copy of itself could
have been running up until the moment it started; in this case all
output points falling into the acceptance window at start will have
the `UNCERTAIN` bit set. With persistent storage, all output points
falling into acceptance window the start of the persistent storage
unit.

Integrator will use a feature from Quiver, one not yet implemented,
allowing it to persistently pin a reference to an ingestion point at a
specific time. Ingestion will be pinned at a point matching its most
recent metric state snapshot.

The metric state snapshot is the full representation of the
integrator's metric data set, at a specific time, in a the form of OTAP
metric data memory-mapped from Quiver. This state covers closed
windows from before its acceptance window and open windows still
accepting new points.

### Temporal alignment

The integrator computes aggeregates using event timestamps over the
input data according to the OpenTelemetry metrics data model.

The integrator runs with a global interval. Time is aligned case it is
aligned with 00:00:00 of every day. The alignment of the global
interval is presumed to be a global constant, it is carried in request
metadata (e.g., `__interval=10s`).

- If >= 1 second, must divide 60s without remainder: 1, 2, 3, 4, 5, 6,
  10, 12, 15, 20, 30s are valid
- If >= 1 minute, must divide 60m without remainder: 1, 2, ... 30m are
  valid
- If >= 1 hour, must divide 24h without remainder: 1, 2, 3, 4, 6, 8, 12m are valid
- If >= 1 day, ... (follow the SQL standard)
- If less than 1s, must be an exact binary fraction of 1: 1/2s, 1/4s, ...,

These rules are have a perfect subsetting property allowing metrics
aggregated over short intervals to be losslessly aggregated into metrics
aggregated over longer intervals.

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

Periodically during the acceptance window, a push-based integrator
reader sees aggregate point values. It uses `__temporal=<sequence>` to
annotate the sequence of observations that it writes. Consumers are
expected to aggregate multiple appearances of identical series,
recognizing late-arriving data in the pipeline.

The integrator writes cumulative or delta point values with successive
values of `__temporal` distinguishing successive points to push-based
readers. Consumers should apply successive deltas and replace
successive cumulative using sequence numbers; not doing so, they will
observe "multiple-temporal" series.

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
to a random string.

The `__temporal` attribute is used by integrator to indicate
successive aggregates for a data point to allow late-arriving
information. Integrator readers observe successive metric data points
with identical timestamps `start_time_unix_nano`, `time_unix_nano` and
ascending `__temporal` attribute as follows:

- The read Unix timestamp in millisecond precision: `T`
- The point sequence number in the range `[0,1e6)`: `S`
- The `__temporal` value is `T*1e6+S`.

Temporal values are strongly ordered; the final observation in a
sequence will include the TERMINAL data point flag. For gauge
observations, the largest value of `__temporal` should be taken as the
last measured value. For delta-temporality counters, successive
`__temporal` values should be aggregated with earlier datapoint
aggregate values. For cumulative-temporality counters, successive
`__temporal` values replace earlier datapoint aggregate values.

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
combined with the metric name, the timestamps, including
`__spatial`. The metric snapshot's handling of temporal state is an
implementation detail, as these values can be 

[ENTITIES]: https://opentelemetry.io/docs/specs/otel/entities/data-model/

### Cardinality limits

The integrator avoids maintaining full input cardinality. The output
`__spatial` is implicit, as it belongs to this instance.  The
`__temporal` attribute is materialized in the snapshot.

The integrator maintains full output cardinality. The integrator is
required to support more than 2^16 points per metric type per
snapshot. The integrator is required to store full output cardinality
in metric snapshots.

### Arrow IPC snapshot representation

The integrator uses one Quiver snapshot per instance. The snapshot
uses global window alignment; readers are expressed as queries. The
`__spatial` and `__temporal` attributes are expressed as OTAP metric
datapoint attributes.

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
recognize timeseries gaps, in particular the MISSING_DATA data point
flag. The integrator establishes an output timeseries and uses its
series start time as the output series `start_time_unix_nano`. As
permitted by the OpenTelemetry data model, the integrator sets
`start_time_unix_nano` even for gauge timeseries to signify an
unbroken sequence of measurements; this enables overlap detection,
too.

When a series becomes stale, according to a configured threshold, the
integrator will report a `MISSING_DATA|TERMINAL` data point posted to
readers. After the terminal report, the series may be removed from the
snapshot and forgotten.

The point value of the identical metric timeseries where
`start_time_unix_nano` equals `time_unix_nano` is the first
observation in its series. When evaluating the value of a timeseries
at a point in time, use the most-recent series with
`start_time_unix_nanos` less than or equal to the current time, then find
points with `time_unix_nanos` overlapping the desired range until
finding a terminal point.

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

### Open questions
