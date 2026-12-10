# StatsD at the edge

[Worklist](../metrics-integrator-worklist.md) | [Local example](examples.md)

`receiver:statsd` is an experimental UDP receiver for counters and explicitly
mapped gauges. Configure **one
wire dialect per listening socket**, `statsd` or `dogstatsd-v1.1`. Do not
sniff a packet to select a grammar. TCP, Unix sockets, events, service checks
and extensions after DogStatsD v1.1 are out of scope.

## What survives ingestion

StatsD supplies no event timestamp. Capture the datagram's UTC ingress time
and peer at socket receipt, before any application queue, batch or parse.
All lines and packed values in it share that observation. Parse at ingress;
build OTAP Arrow metrics directly. Set the sender's IP address as the resource
attribute `network.peer.address`, the default [writer designation](identity.md)
for this source. Tags are point attributes. A peer address is not
authenticated and may conflate distinct senders behind the same address.

Keep a cell per sender, metric descriptor/type and full series (including
tags). Use a UTC grid with the Unix epoch as default origin and **10 s**
default cell width. An arrival exactly at `T` belongs to `(T - width, T]`;
a later arrival belongs to the next cell even if both are processed on the
same timer tick. At bind, require every consuming rule period to be an
integer multiple of the receiver cell width, with a common UTC origin.
Reject a mismatch before admitting traffic; do not shift cells or rely on
the [straddle policy](windows.md) to repair the configuration.

- A `c` value is an increment, not a row to count. Add the weighted values
  for the series in that cell; emit one **delta Sum** with start time at the
  cell start and point time at its end, not at flush or last receipt. Bind
  monotonicity and unit to the descriptor; reject a signed decrease where a
  nonnegative count was promised.
- For a `g` mapped to a Gauge, an unsigned wire value assigns the absolute
  level. A leading `+` or `-` changes the last known level for that sender
  and series. Apply updates in receipt order (then line/value order). Emit
  the last observed level in the cell with **its observation time**, not a
  synthetic boundary sample. Keep the level across cells in bounded memory;
  after startup, restart or eviction it is unknown. A relative update that
  needs an unknown level is rejected and counted until an absolute assignment
  establishes the base. Never initialize it to zero from a scrape or from a
  different sender. A `|g` token alone does not establish additive Sum
  semantics or a unit.
- An empty cell emits no numeric series. Close cells on the timer even if no
  later packet arrives. Drain observations received through a boundary before
  reporting progress through it; a delayed flush cannot change membership.

The integrator admits the resulting bundles through the
[durable-buffer OTAP adapter][buffer] at the [input barrier](runtime.md).
The replayable input is Arrow: the counter interval or gauge observation
and the sender resource are already in it. There is no StatsD raw envelope,
deferred decoder, byte-exact relay, or third point timestamp. A crash before
durable admission can lose an in-memory cell. UDP has no producer ACK.

## Grammar and bounded updates

Start with counters for the local example. Plain StatsD accepts single
values and no tags; [DogStatsD v1.1][dog] supports `#` tags and, for
numeric types, colon-packed values. Use the [Collector packed-value
proposal][packed] as a conformance reference. Initially allow only letters,
digits, `_` and `.` in metric names. Report unsupported fields and types;
choosing this dialect does not imply the full grammar is implemented.

1. Cap datagram bytes and lines, line/name bytes, tags and tag bytes, and
   packed values before expanding a line. Drop a truncated datagram rather
   than parsing its prefix. Keep the single-value fast path.
2. Resolve tags once per line. For `c`, `g`, `ms`, `h` and `d`, a supported
   packed line acts like successive supported single values in wire order.
   Skip empty entries between values. Validate the entire line, applicable
   sample rate (`0 < p <= 1`), all numeric values and the bounded resulting
   updates **before changing any state**. A malformed, all-empty, non-finite,
   over-limit or unrepresentable list applies none of the line. Other valid
   lines in a non-truncated datagram remain independent.
3. Apply an eligible sample rate **to each value** per its type. A counter
   value `v` contributes `v / p` (default `p = 1`). For example,
   `n:3::4|c|@0.5` contributes `6 + 8`; `n:3:oops|c` and `n:3:NaN|c` do
   not contribute `3`. With a gauge mapping, `level:10:+2:-3|g` assigns
   `10`, then ends at `9`. Reject a rate unsupported by the type; do not
   scale gauge levels.

Gate additional types on faithful mappings. `ms` is a duration observation
in milliseconds; `h` and `d` are histogram and distribution samples, not
pre-aggregated bucket counts. Specify the interval, layout and weighting
before accepting them. `s` has one literal member even when it contains a
colon; distinctness requires bounded membership and a defined overflow
outcome, not a point of value `1` for every line. Cover all six wire types
before claiming DogStatsD v1.1 metrics compatibility.

## Embedded counter ingress

[`CounterIngress`][ingress] implements the nonnegative, unit-`1` counter
profile. Select `Dialect::Statsd` or `Dialect::DogStatsdV11` for the
socket. Pass the **complete** datagram, peer IP (without port), and receipt
time to `observe`. The [one-datagram UDP example][udp-example] does this
immediately after `recv_from`, with a buffer large enough for a full UDP
payload. Its `seed` mode uses the same parser with a fixed receipt clock.

Both dialects accept `name:value|c` and an optional `|@rate`. DogStatsD
also accepts packed values and `|#key:value,...`. Keyed tags must be unique,
nonempty printable ASCII without whitespace. Tag order does not create
another series. Counts and rates use fixed-point decimals (up to nine
fractional digits); **each** weighted increment and the cell total must
fit exactly in a nonnegative `i64`. An invalid packed tail, duplicate tag,
or overflow leaves the whole line unapplied. `observe` reports accepted,
invalid, unsupported and capacity-limited lines separately.

The limits are 8192 bytes and 64 lines per datagram, 1024 bytes per line,
128 bytes per metric name, eight tags of up to 128 bytes each, and 32
packed fields including empty fields. A datagram over its byte or line
limit is rejected as a unit. Up to two nonempty ten-second cells may be
open, each with at most 1024 sender/metric/tag combinations. At capacity,
existing combinations can still advance. No sender is merged or evicted.

Use `next_cell_end()` to arm the owner's timer. After processing captured
receipts through a horizon, call `flush_next(horizon)` until it returns
`None`. Each call hands off at most one elapsed nonempty cell as native
Arrow: one resource per peer, a `statsd` scope, and one integer delta Sum
point per series. The owner must deliver that batch to the downstream
admission path. A delayed flush preserves interval ends; an arrival behind
the closed horizon cannot reopen a cell. The [engine receiver][node] owns
this timer, the socket and downstream handoff.

## Named gauge input

Set `gauge_units` on the receiver to map an exact wire name to an OTLP
Gauge unit, for example `gauge_units: {room.temp: Cel, queue.depth: "1"}`.
Use `"1"` for a dimensionless gauge. Units must be 1 to 63 printable ASCII
bytes without spaces. At most 1024 names may be configured. A mapped
name accepts `|g` only; other names retain the `|c` counter profile.
Omitting the mapping leaves gauge lines unsupported.

Gauge values use finite binary64 arithmetic. An unsigned value assigns
the level; a leading `+` or `-` adjusts the last accepted level for the
same peer IP, name and tag set. DogStatsD accepts a packed list in wire
order; plain StatsD accepts one value per line. Neither accepts a sample
rate on a gauge. If any adjustment lacks a base, any value is invalid,
or an intermediate result overflows, the whole line is refused without
changing the observation or the next relative update's base.

Each nonempty cell emits its last accepted gauge observation with its
receipt timestamp and no start time. Within a cell, socket receipt order
wins even if the UTC clock steps back; lines and packed values retain
wire order. A rollback into an older cell than that series' last accepted
observation is refused rather than applying a future base.
Flushing a cell retains the level but does not repeat the observation.
For `room.temp:10:+2:-3|g` the level is `9`. A later `room.temp:-1.5|g`
emits `7.5`, even if empty cells elapsed between the two packets.

Gauge levels are in-memory: a restart requires a fresh absolute value.
At the limit of 1024 retained gauge identities, new identities are
refused and existing ones can continue. Gauges and counters share the
1024-point limit in each open cell. A capacity refusal advances neither
the cell nor the baseline. `lines.unknown.gauge.base` counts lines that
need an absolute assignment; `lines.limited` counts capacity refusals.
The embedded entry point is `StatsdIngress::with_gauge_units`.

[ingress]: ../../crates/core-nodes/src/receivers/statsd_receiver/mod.rs
[udp-example]: examples.md#seed-the-same-counter-from-udp
[node]: ../../crates/core-nodes/src/receivers/statsd_receiver/README.md

## Serving the socket

Signal ready only after dialect, mappings, grid binding and limits validate,
the downstream admission path is ready, the socket is bound and the cell
timer is armed. Bound active senders/series, relative levels, open cells,
Arrow builders, queued batches/bytes and work per turn. Refuse new state
at the cap rather than pooling senders or growing while downstream stalls.
Count parse errors, unknown relative bases, limit refusals, observed socket
loss/truncation and failed handoffs separately; unseen network loss is not
measurable from this socket.

On shutdown stop receiving, drain captured observations, and allow nonempty
cells to reach their natural ends and hand off within the shutdown deadline.
Report which handoffs reached durable admission. If the deadline expires,
report unflushed observations as loss; never shorten an interval, shift it
to the next cell or claim the in-memory level is recoverable. Exercise the
parser and boundaries using **literal datagrams** and a controlled ingress
clock; the first example does not need a StatsD exporter.

## Counter output codecs

With the `statsd` feature, choose `statsd` or `dogstatsd-v1.1` as the
encoding for a metrics output plan. Both [encoders](../codecs.md) emit
one `name:value|c` line per observed increment. Values must fit a
nonnegative `i64` exactly; an integer stays an integer above `2^53`.
Only dimensionless monotonic **delta** sums are supported. A packed,
sampled input `requests:3:4|c|@0.5` becomes `requests:14|c`: the receiver
has already applied the sample rate. An observed zero emits `0`; an empty
projection returns zero bytes and needs no datagram.

Project one resource and scope per batch. Plain StatsD accepts no point
attributes. DogStatsD writes up to eight unique string tags in key order;
each `key:value` is at most 128 bytes. Commas, pipes, whitespace, empty
keys or values, and colons in keys are rejected. Metric names follow the
[ingress grammar](#grammar-and-bounded-updates). Other attribute tables,
exemplars, flagged points, unmapped gauges and histograms are refused. The one
resource attribute the codec may omit is the IP `network.peer.address`
from a `statsd` scope. Scope names, descriptions and source timestamps
are not wire fields: the destination assigns its own peer and cell time.

A nonempty batch produces one datagram with up to 64 lines of at most
1024 bytes each, separated by newlines. The complete body must fit both
8192 bytes and the encoding plan's byte limit. If a line, the packet or a
series' combined count would overflow, encoding fails without returning
a prefix. Encoding opens no socket.

## Absolute gauge output

The counter-only defaults above apply when the output encoding has no
gauge mapping. To export a gauge, declare the destination's wire names
and units on the **codec binding**, for example:

```yaml
codecs:
  bindings:
    statsd:
      options:
        gauge_units: {room.temp: Cel}
```

Use `dogstatsd-v1.1` as the binding key for that dialect. The source must
provide an OTLP Gauge with the configured name and exact unit. Configure
the destination receiver with the same `gauge_units`: UDP carries no
unit. Each batch accepts one absolute observation per gauge name and
tag set. The value must fit finite binary64 without rounding an integer;
both signs of zero emit an unsigned `0`. Flags and exemplars are refused.
The receiving peer assigns the observation timestamp at receipt.

For `-3.5 Cel` plain StatsD emits two adjacent lines, `room.temp:0|g` and
`room.temp:-3.5|g`, in **one datagram**. DogStatsD emits one packed line,
`room.temp:0:-3.5|g`, with the point's tags. Both replace the previous
level, whether it was positive, negative or unknown. A repeated packet
sets the same level again. The plain reset counts as a wire line; if
the pair does not fit the packet, the exporter sends none of the batch.

## UDP exporter

[`exporter:statsd`][exporter] uses the selected scalar codec and a
connected UDP socket. The [relay example][relay] accepts DogStatsD on
port 8125 and sends closed cells to 8126. The exporter checks every line
before sending, then packs whole lines into datagrams of at most
`max_datagram_bytes` (default 1200). Its ACK confirms all local sends;
the destination assigns fresh receipt times. After a failure partway
through a batch, a permanent NACK prevents automatic replay of the
already-sent prefix.

[buffer]: ../../crates/core-nodes/src/processors/durable_buffer_processor/
[dog]: https://docs.datadoghq.com/extend/dogstatsd/datagram_shell/#dogstatsd-protocol-v11
[packed]: https://github.com/open-telemetry/opentelemetry-collector-contrib/pull/53348
[exporter]: ../../crates/core-nodes/src/exporters/statsd_exporter/README.md
[relay]: ../../configs/statsd-relay.yaml
