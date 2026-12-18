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

The configuration below uses the [OPL rule](queries.md) for `requests` by
point `service`. To compare with the fixed rule, omit `opl_query`; all
other settings stay the same. You can also switch spellings at restart
and read the original seven without sending another packet.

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

### Run the strict service pipeline

The [strict example][strict-config] accepts OTLP/gRPC on `127.0.0.1:4317`
and serves service totals on `127.0.0.1:9466/coverage`. From the Rust
workspace on Linux, build the writer and provision a **fresh** instance:

```sh
cargo build --locked --bin df_engine --no-default-features \
  --features otlp,metrics-integrator,http-pull,crypto-ring
cargo build --locked -p otel-arrow-dfe-core-nodes --example metrics_integrator_snapshot \
  --no-default-features --features durable-buffer
snapshot=./target/debug/examples/metrics_integrator_snapshot
export INTEGRATOR_STATE_DIR="$HOME/service-counter-state"
export INTEGRATOR_EPOCH_NS=$(( $(date +%s) / 60 * 60000000000 ))
"$snapshot" provision-service "$INTEGRATOR_STATE_DIR" 44 services \
  "$INTEGRATOR_EPOCH_NS" calls 1 30000000000
./target/debug/df_engine --config configs/otlp-service-coverage.yaml
```

Here `30000000000` is the inactivity timeout in nanoseconds (`30s` in
YAML). To enable output rollover on a **fresh** instance, add
`max_output_epoch_age: 1h` under `strict_service` and append
`3600000000000` to `provision-service`. Use the same age and original
`INTEGRATOR_EPOCH_NS` on every restart; leave the age out of both places
for one cumulative epoch. A timer rollover releases eligible inactive
slots automatically after `lateness`. Inspect release progress with
[service-status][release-service].

Send a cumulative monotonic Sum named `calls`, unit `1`,
with string `service.name` and `service.instance.id` resource attributes.
Use string point labels and an unadorned scope (name/version only; no
resource or scope schema URL). Supply the writer's actual start when
known. For a first reading of `7` since the opening boundary, the first
cut containing the entire measurement interval has a measured total of `7`.
A first reading without a start is a baseline instead. With `grpcurl` and
the repository's proto submodule, send the known-start example from
another shell using the **same** `INTEGRATOR_EPOCH_NS`:

```sh
grpcurl -plaintext -import-path ../../proto/opentelemetry-proto \
  -proto opentelemetry/proto/collector/metrics/v1/metrics_service.proto \
  -d @ 127.0.0.1:4317 opentelemetry.proto.collector.metrics.v1.MetricsService/Export <<EOF
{"resourceMetrics":[{"resource":{"attributes":[
  {"key":"service.name","value":{"stringValue":"api"}},
  {"key":"service.instance.id","value":{"stringValue":"host-a"}}
]},"scopeMetrics":[{"metrics":[{"name":"calls","unit":"1","sum":{
  "aggregationTemporality":"AGGREGATION_TEMPORALITY_CUMULATIVE","isMonotonic":true,
  "dataPoints":[{"startTimeUnixNano":"$INTEGRATOR_EPOCH_NS","timeUnixNano":"$(date +%s%N)","asInt":"7"}]
}}]}]}]}
EOF
```

After the publication boundary, fetch the table:

```sh
curl -fsS -H 'Accept: application/vnd.apache.arrow.stream' \
  http://127.0.0.1:9466/coverage -o coverage.arrow
```

`204` means no commit yet. A `200` stream retains the commit metadata,
numeric type, uncertainty and unallocated interval count. An idle check
can mark a timed-out contributor without removing its contribution.
Restart with the same environment and config, **without provisioning
again**. The first wakeups publish any recorded cutoffs in order before
choosing a new cutoff from the clock. See the [limits][strict-writer]
before using this bounded profile for a long-running stream.

[strict-config]: ../../configs/otlp-service-coverage.yaml
[release-service]: operations.md#reclaim-a-closed-service-epoch
[strict-writer]: ../../crates/core-nodes/src/processors/metrics_integrator/README.md#limits

### Serve a sealed fixture by name

The [embedded example][embedded] parses the literal DogStatsD datagram
`requests:3:4|c|#service:api` into a native ten-second cell, seals the
durable counter, and serves a protobuf GET using the [named reader
configuration][route]. `seed` supplies a fixed receipt time for a repeatable
fixture; `seed-udp` below uses the socket peer and UTC clock. Both run on
one Tokio thread with Unix directory locking and fsync. For continuous
ingress, the [StatsD console pipeline](../../configs/statsd-console.yaml)
runs the registered receiver without a store. The registered writer above
uses the same counter plan for its text and protobuf routes.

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
                                OTAP point export
                                      v
west exporter:otap --+-> receiver:otap -> regional integrator -> GET /snapshot/delta
east exporter:otap --+
```

Each edge reads its committed snapshot and sends metric points through
[`exporter:otap`][otap]. The region has its own Quiver journal and runs the
same integrator on a five-minute grid. It reconciles points by writer and
revision before grouping by `service`.

The [regional receiver pipeline](../../configs/otap-regional-integrator.yaml)
accepts OTAP/gRPC on loopback port `4327` and serves sealed five-minute
deltas on port `9465`. From the Rust workspace, provision a separate store
on its grid and reuse that epoch on restart:

```sh
cargo build --locked --bin df_engine --no-default-features \
  --features statsd,otap,metrics-integrator,http-pull,crypto-ring
cargo build --locked -p otel-arrow-dfe-core-nodes --example metrics_integrator_snapshot \
  --no-default-features --features durable-buffer
export INTEGRATOR_STATE_DIR="$HOME/regional-counter-state"
export INTEGRATOR_EPOCH_NS=$(( $(date +%s) / 300 * 300000000000 ))
./target/debug/examples/metrics_integrator_snapshot provision-region \
  "$INTEGRATOR_STATE_DIR" 43 region "$INTEGRATOR_EPOCH_NS"
echo "Use epoch $INTEGRATOR_EPOCH_NS on both edges"
./target/debug/df_engine --config configs/otap-regional-integrator.yaml
```

In two separate shells, set `INTEGRATOR_EPOCH_NS` to the printed epoch.
Run the following for west, then for east with `EDGE_ID=east`, UDP port
`8126` and scrape port `9466`. Provision each fresh store once; omit the
provision command on restart.

```sh
export EDGE_ID=west EDGE_STATSD_ADDR=127.0.0.1:8125 EDGE_SCRAPE_ADDR=127.0.0.1:9464
export INTEGRATOR_STATE_DIR="$HOME/$EDGE_ID-counter-state"
./target/debug/examples/metrics_integrator_snapshot provision \
  "$INTEGRATOR_STATE_DIR" 42 edge "$INTEGRATOR_EPOCH_NS"
./target/debug/df_engine --config configs/statsd-edge-push.yaml
```

The [edge pipeline](../../configs/statsd-edge-push.yaml) pushes its
one-minute deltas without a scrape. From another shell, send west seven
and east five in the same five-minute window:

```sh
python3 -c 'import socket; s=socket.socket(socket.AF_INET,socket.SOCK_DGRAM); s.sendto(b"requests:3:4|c|#service:api",("127.0.0.1",8125)); s.sendto(b"requests:5|c|#service:api",("127.0.0.1",8126))'
```

The region waits for durable admission before responding on the OTAP
stream. After both points arrive and the window seals, decode a GET on
`http://127.0.0.1:9465/snapshot/delta` as in F1: expect `12` for `api`.
The edge `/metrics` scrapes remain cumulative and independent. If the
link is down, two unconsumed edge windows stop further publication and
backpressure input; a later regional cutoff still enforces its lateness policy.

Use [region-retry](fixtures.md#region-retry) over `(300s,600s]`. East's
`5` arrives first. West's `7` for minute one arrives late but within the
acceptance window: the result revises from `5` to `12`. Lose the ACK and
resend west's identical point after restart: the result stays `12`.

If west then misses minute five, its previously active series has a gap;
the region keeps the `7` already observed. The total `12` may be uncertain,
but it has a value. If west instead marked its last measurement
`END_OF_SERIES`, no later interval is expected in that epoch. If it marked
only `END_OF_REVISIONS`, west closed that point, not the series.

[otap]: ../../crates/core-nodes/src/exporters/otap_exporter/README.md
