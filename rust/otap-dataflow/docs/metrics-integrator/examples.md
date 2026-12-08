# One counter, read locally and forwarded to a region

[Worklist](../metrics-integrator-worklist.md) | [Fixtures](fixtures.md) |
[Operations](operations.md)

These are delivery criteria for two examples. The F1 walkthroughs below cover
the registered writer and the embedded protobuf reader. Use the Linux
[state directory](../state-directory.md) with stable writer identities and
isolated namespaces; use separate loopback ports for UDP, HTTP, OTAP and admin.

## F1: Did a packed count survive a scrape and a restart?

```text
fixture -> receiver:statsd (UDP, dogstatsd-v1.1) -> processor:metrics_integrator
                                                          |
                                                  cumulative reader
                                                          |
                                             GET /metrics or /snapshot/metrics
```

1. Start clean. Bind the [receiver](statsd.md) on its 10 s UTC grid and a
   sealed-only rule on a one-minute grid with the same origin. Select the
   nonnegative `requests` Sum; resolve each sender before retaining the
   **point** attribute `service`. Choose cumulative temporality on the reader,
   not in the rule. Document the translation to `requests_total`.
2. Wait for readiness. Send the literal packed DogStatsD datagram from
   [edge-count](fixtures.md#edge-count) in the designated interval. Wait for
   the receiver cell to reach durable input admission and for the instance
   commit `P` sealing the minute. A sender's successful `send` is not that
   barrier; a GET cannot trigger it.
3. At this `P`, parse two [text scrapes](http-pull.md). Both must show the
   counter `requests_total{service="api"} 7`, not one datagram or two values.
   Decode the OTLP bytes route at the same `P` and check its epoch, boundary
   and value. Reads do not consume pending output for another reader.
4. Restart with the same state namespace and rule generation. Wait for
   recovery; do not resend. Read the same logical result and epoch. In a
   fresh run use the fixture's single-value lines instead: the same accepted
   increments must give the same series and `7`.

For the typed extension, use the [resolver cases](fixtures.md#resolver):
a non-monotonic cumulative Sum decreasing from 7 to 4 contributes `-3` in
an unbroken epoch; a temperature Gauge ends at `4`. Supply explicitly typed
input, not an inferred interpretation of `|g`. This comparison does not gate
the first counter demo on general gauge aggregation or a StatsD exporter.

Try **one equivalent OPL recording rule early**, once the fixed rule works.
Select `requests` from `sums` and `aggregate every 1m` by the point's
`service` attribute. Bind the same descriptor and envelope, inspect the
[lowered plan](queries.md), then run edge-count with the same accepted input
and seal. Require the same output series, value and restart behavior; this
is not a requirement for broader OPL, KQL or PromQL support.

### Run the registered writer

The [terminal pipeline](../../configs/statsd-integrator.yaml) runs the StatsD
receiver, durable writer and HTTP snapshot service on one Linux core. From `rust/otap-dataflow`,
build the binaries first. Then choose a fresh private instance and compute its
epoch once, close to the first packet:

```sh
cargo build --locked --bin df_engine --no-default-features \
  --features statsd,metrics-integrator,http-pull,crypto-ring
cargo build --locked -p otel-arrow-dfe-core-nodes --example metrics_integrator_snapshot \
  --no-default-features --features durable-buffer
snapshot=./target/debug/examples/metrics_integrator_snapshot
export INTEGRATOR_STATE_DIR="$HOME/edge-counter-state"
export INTEGRATOR_EPOCH_NS=$(( $(date +%s) / 60 * 60000000000 ))
"$snapshot" provision "$INTEGRATOR_STATE_DIR" 42 edge "$INTEGRATOR_EPOCH_NS"
./target/debug/df_engine --config configs/statsd-integrator.yaml
```

Use the corresponding binary paths if `CARGO_TARGET_DIR` is set. Save the
epoch with the deployment configuration. Once the pipeline is ready, send
the packed datagram once from a second terminal:

```sh
python3 -c 'import socket; socket.socket(socket.AF_INET, socket.SOCK_DGRAM).sendto(b"requests:3:4|c|#service:api", ("127.0.0.1", 8125))'
```

Wait for `processor.metrics_integrator`'s `sealed.unix.nano` to reach the
end of the packet's minute, then request both text representations:

```sh
url=http://127.0.0.1:9464/metrics
curl -fsS "$url"
curl -fsS -H 'Accept: application/openmetrics-text; version=1.0.0' "$url"
```

Both scrapes show `requests_total{service="api"} 7` followed by the sealed
timestamp. Prometheus text uses milliseconds; OpenMetrics uses seconds and
ends with `# EOF`. A GET at genesis returns `204`. The protobuf route at
`/snapshot/metrics` includes the cumulative epoch start; decode it as below.
Stop the engine, rerun it with the **original** environment, and repeat the
GETs without resending. The epoch and count persist; an idle seal may have
advanced the end timestamp.

On the same port, `/snapshot/delta` returns the latest sealed minute alone.
At the commit containing the packed packet it reports `7`; a later empty
minute has no delta points. Reading either path leaves the other unchanged.

For offline inspection only, stop the engine and run:

```sh
"$snapshot" serve-instance "$INTEGRATOR_STATE_DIR" 42 edge "$INTEGRATOR_EPOCH_NS" \
  crates/core-nodes/examples/counter-route.yaml
```

This tool takes the writer lock; stop it before restarting the engine.

### Serve a sealed fixture by name

The [embedded example][embedded] parses the literal DogStatsD datagram
`requests:3:4|c|#service:api` into a native ten-second cell, seals the
durable counter, and serves a protobuf GET using the [named reader
configuration][route]. `seed` supplies a fixed receipt time for a repeatable
fixture; `seed-udp` below uses the socket peer and UTC clock. Both run on
one Tokio thread with Unix directory locking and fsync. For continuous
ingress, the [StatsD console pipeline](../../configs/statsd-console.yaml)
runs the registered receiver without a store. The registered writer above
uses the same fixed rule for its text and protobuf routes.

From `rust/otap-dataflow` on Linux, choose a **new** state directory under
an existing parent and a numeric incarnation. Reuse both on every `serve`:

```sh
run_snapshot() {
  cargo run --locked -p otel-arrow-dfe-core-nodes --no-default-features \
    --features durable-buffer --example metrics_integrator_snapshot -- "$@"
}
run_snapshot seed ./edge-fixture 42
run_snapshot serve ./edge-fixture 42 crates/core-nodes/examples/counter-route.yaml
```

`seed` publishes commit 1 with `requests{service="api"} = 7` and exits.
`serve` recovers the checkpoint, resolves the YAML name `edge`, then prints
its loopback address. In a second terminal in the same workspace, substitute
that address below and decode the response with `protoc`:

```sh
url=http://127.0.0.1:PORT/snapshot/metrics
proto=../../proto/opentelemetry-proto
curl --fail --silent --show-error -H 'Accept: application/x-protobuf' "$url" |
  protoc -I "$proto" \
    --decode=opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest \
    opentelemetry/proto/collector/metrics/v1/metrics_service.proto
```

Expect one monotonic cumulative `requests` Sum, `service="api"`, `as_int: 7`,
start `60000000000` and end `120000000000`. Fetch again, stop the server with
Ctrl-C, then repeat **only** `serve` and use its new address. Both reads
return the same interval and count without re-admission or a new clock cut.

[embedded]: ../../crates/core-nodes/examples/metrics_integrator_snapshot.rs
[route]: ../../crates/core-nodes/examples/counter-route.yaml

### Seed the same counter from UDP

Use a fresh directory: `run_snapshot seed-udp ./edge-live 43`. It prints an
ephemeral loopback UDP address and waits up to two minutes for **one**
DogStatsD datagram. In another terminal, substitute the printed port:

```sh
python3 -c 'import socket, sys; socket.socket(socket.AF_INET, socket.SOCK_DGRAM).sendto(b"requests:3:4|c|#service:api", ("127.0.0.1", int(sys.argv[1])))' PORT
```

The example reports line outcomes, admits the native cell at its natural
end, and publishes at the next UTC minute boundary. The **commit** line
confirms durable publication and prints `epoch_ns`. Use that value to
recover the live fixture:

```sh
run_snapshot serve ./edge-live 43 crates/core-nodes/examples/counter-route.yaml EPOCH_NS
```

Decode the GET as above: expect `7` from `EPOCH_NS` through
`EPOCH_NS + 60000000000`. To compare unpacked input, seed another fresh
directory with `requests:3|c|#service:api\nrequests:4|c|#service:api` as a
single datagram (a newline between lines). Its count is also `7`; its
timestamps follow its own receipt.

## F2: Did retrying a minute count it twice?

```text
each edge: receiver:statsd -> processor:metrics_integrator -> cumulative pull
                                      |
                                  delta follow
                                      v
west exporter:otap --+-> receiver:otap -> regional integrator -> cumulative pull
east exporter:otap --+
```

Give each edge and the region its own raw store, checkpoint store, writer
and incarnation. One instance has one head `P`, one keep-from bookmark `K`
and an independent cursor per follower; `P` is not comparable across edges.
Read locally and forward from the **same edge commits**. Use
[`exporter:otap`][otap] on a negotiated [capable link](publication.md);
the region must durably accept the commit before the edge advances that
follower. Do not substitute an ordinary exporter's pipeline ACK.

Use [region-retry](fixtures.md#region-retry). Project away `host` at the
edges; retain the designated edge writer for reconciliation, not as a final
service label. Combine sealed one-minute child deltas into a five-minute
parent on the shared origin. Fix the required child writers and generations
for this cut. Calculate the direct reference from the accepted edge inputs;
sending duplicate UDP to another process would change receipt times and loss.

1. Disconnect west before forwarding its minute. Its local pull still sees
   `7`; its delta follower remains behind. Let east publish independently.
   A numeric result from east does not prove west's minutes were empty.
2. Reconnect within retention. Drop the ACK **after** regional durable
   acceptance of west's commit. Restart the region before a retry; separately
   restart the edge before its cursor update is durable. A retry in a new
   gRPC stream has the original writer, incarnation and `P`, not an identity
   derived from the transport batch ID. It has no second numeric effect.
3. Wait for the contiguous input positions of both writers through their
   seals, including seal-only commits for empty minutes. Compare at the same
   boundary and cut with aligned output epoch starts: the regional cumulative
   result is `12` for `service=api`, equal to the direct result. Additional
   GETs or retries do not change it.
4. Separately let the configured cutoff pass with west missing, or request
   history after explicit retirement and expiry. Expect recorded incomplete
   coverage or a reader gap, respectively. Neither is evidence of equality;
   the [runbook](operations.md) distinguishes them from recoverable lag.

[otap]: ../../crates/core-nodes/src/exporters/otap_exporter/README.md
