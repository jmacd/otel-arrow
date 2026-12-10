# StatsD UDP exporter

`exporter:statsd` (`urn:otel:exporter:statsd`, experimental, feature
`statsd`) sends monotonic delta counters and explicitly mapped absolute
gauges to one UDP destination. Choose a
dialect explicitly; `dogstatsd-v1.1` preserves string point tags, while
plain `statsd` requires untagged points.

```yaml
type: exporter:statsd
config:
  endpoint: "127.0.0.1:8126"
  dialect: dogstatsd-v1.1
  max_datagram_bytes: 1200
```

`endpoint` requires a destination IP literal and a nonzero port. Enclose
IPv6 addresses in brackets. Each exporter instance opens one socket with
an ephemeral source port and uses the pipeline's selected codec for its
dialect. UDP provides no peer authentication or delivery receipt.

## Batches and delivery

Supply one projected resource and scope per input. The [selected codec][codec]
accepts up to 64 wire lines and 8192 encoded bytes per batch. Larger
inputs must be divided upstream. `max_datagram_bytes` (1 to 8192, default
1200) limits **each UDP packet**, not the input batch. The exporter packs
whole lines up to that limit and checks the entire batch before sending:
even an oversized last line rejects the batch without sending its prefix.
A negative plain gauge requires a reset and adjustment in one packet.
Both lines count toward the limit. DogStatsD packs them into one line.
An empty metrics batch is acknowledged without sending a datagram.

One batch sends at a time; the pipeline input channel provides backpressure.
There is no exporter retry queue. The socket sends for one batch share a
one-second deadline. An ACK means that the local socket accepted every
datagram; packets can still be lost, reordered or duplicated on the network.

| Outcome | Completion |
| --- | --- |
| Unsupported input or a line or gauge reset pair too large for its packet | Permanent NACK; no datagrams sent. |
| Socket error or timeout before the first datagram was sent | Retryable NACK. |
| Socket error or timeout after a successful send, or a short UDP write | Permanent NACK; retrying the whole batch could double-count a prefix. |

`exporter.statsd` reports `datagrams.sent`, `datagrams.failed`,
`batches.rejected` and `batches.partial` alongside shared exporter attempt
metrics. `datagrams.sent` includes complete datagrams in a partially sent
batch. Inspect the NACK reason for the confirmed prefix length.

## Example

The [relay pipeline][relay] receives DogStatsD on loopback port 8125 and
exports to 8126. For a single sender, `requests:3:4|c|#service:api` in
an otherwise empty ten-second cell produces `requests:7|c|#service:api`
when the cell closes. The destination observes a new peer and receipt
time; the source interval and address are not forwarded.

The relay also maps `room.temp` to `Cel` in the receiver and in the
`dogstatsd-v1.1` codec binding. Configure the destination with the same
mapping. An observed absolute level of `-3.5 Cel` emits `room.temp:0:-3.5|g`;
it replaces the destination's prior level. See the [gauge profile][gauges].

[codec]: ../../../../../docs/metrics-integrator/statsd.md#counter-output-codecs
[gauges]: ../../../../../docs/metrics-integrator/statsd.md#absolute-gauge-output
[relay]: ../../../../../configs/statsd-relay.yaml
