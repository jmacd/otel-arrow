# StatsD UDP receiver

## Metadata

- Type: `receiver:statsd` (`urn:otel:receiver:statsd`)
- Feature gate: `statsd`
- Stability: Experimental

## Overview

Receives UDP counters on one pipeline core and emits native metrics. Each
nonempty ten-second UTC interval produces a batch with a monotonic integer
delta Sum per sender, metric and tag set. The resource identifies the sender
IP with `network.peer.address`; keyed DogStatsD tags are point attributes.
Independent datagrams contribute to the same interval. The timer closes it
even if traffic stops. Empty intervals produce no points.
The optional `gauge_units` mapping also emits the last observed level of
each named gauge in a cell, timestamped at receipt.

## Configuration

```yaml
type: receiver:statsd
config:
  listening_addr: "127.0.0.1:8125"
  dialect: dogstatsd-v1.1
  gauge_units:
    room.temp: Cel
```

`listening_addr` and `dialect` are required. Use `statsd` for single values without
tags, or `dogstatsd-v1.1` for counters with packed values and keyed tags.
Assign each instance its own UDP address. UDP does not authenticate peers.
The pipeline must run on one core so its partial cells have one owner.

## Examples

Run `df_engine --config configs/statsd-console.yaml` from the OTAP workspace.
Send `requests:3:4|c|#service:api` to UDP port 8125. At the end of the cell,
the console shows `requests` with a value of `7` and `service=api`.
Two separate packets with increments `3` and `4` in the same interval from
the same IP produce the same result.

To enable the example gauge, add `gauge_units` as shown above to the
console pipeline. `room.temp:10:+2:-3|g` emits a Gauge of `9 Cel`. In a
later cell, `room.temp:-1.5|g` from the same sender and tag set emits
`7.5 Cel`. A cell without a gauge observation emits no gauge point.
Omitting `gauge_units` keeps the existing counter-only behavior. Enable
gauges only with downstream components that accept them. The fixed
counter integrator requires counters. For the [StatsD exporter][exporter],
configure the same gauge unit on its output codec and at the destination.

## Telemetry

`receiver.statsd` counts accepted, invalid, unsupported and limited lines,
plus `lines.unknown.gauge.base` for signed updates without a prior assignment;
byte- and line-limit datagram refusals; late, pressure-shed and throttled
datagrams; successful and failed cell handoffs; and points abandoned at
the shutdown deadline. A closed output ends the receiver with an error.
Shared receiver telemetry measures the external datagram, not each packed
value. An optional message-rate limiter charges one unit per datagram.
`cells.sent` confirms downstream channel handoff, not durable storage.

## Limits

The [counter profile][profile] defines the exact numeric, grammar and
cardinality limits. A receive buffer holds a complete conventional UDP
payload; an oversize packet contributes no prefix. Under downstream
backpressure, one cell can wait for handoff. The receiver stops reading
the socket while it waits; kernel or network loss is possible and is not
included in the receiver's counters.

Across cells the receiver keeps at most 1024 sender/name/tag gauge levels.
At capacity it refuses new gauge identities rather than evicting known
ones. A receiver restart clears these levels. See the
[gauge input profile](../../../../../docs/metrics-integrator/statsd.md#named-gauge-input).

On drain or shutdown the receiver stops receiving and waits for captured
cells to reach their natural ends and enter the pipeline. At the deadline
it reports remaining points and exits without shortening their intervals.

## Related Docs

- [StatsD grammar and native cells][profile]
- [Runnable console pipeline](../../../../../configs/statsd-console.yaml)

[profile]: ../../../../../docs/metrics-integrator/statsd.md#embedded-counter-ingress
[exporter]: ../../exporters/statsd_exporter/README.md
