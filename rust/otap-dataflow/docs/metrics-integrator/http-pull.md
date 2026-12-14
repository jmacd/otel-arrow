# Export a committed snapshot in an HTTP response

[Worklist](../metrics-integrator-worklist.md) | [Reader contract](readers.md)

The endpoint receives a **GET** and exports **pipeline data** in
the response. It neither accepts OTLP pushes nor contacts scrape targets.
[`receiver:prometheus`][scraper] is a client. Keep this listener distinct
from the [admin endpoint](../admin/README.md), which reports engine telemetry,
not the user's recorded series.

## Route contract

Configure a path, signal, read-only snapshot source and ordered offers. An
offer binds a media type and its parameters to a registered byte encoding.
Resolve its [encoding plan][plan] against the pipeline's [codec bindings]
at startup. Reject an unknown encoding, a decode-only binding, a signal
mismatch, or indistinguishable offers for different encodings. Native OTAP
is a processing representation, not an HTTP media type. Prometheus text is
one use; any signal with a suitable source and HTTP-body encoder can use
this server.

The embedded counter now supplies a [read-only handle](readers.md) for the
one-core demo. A route can pin one commit and pass its owned native
projection to the negotiated encoder, without opening the input log or
calling the evaluator. Each route on the loopback listener selects its
named reader independently.
Other snapshot sources can supply the same semantics.

1. With no `Accept` header use the configured default. Otherwise determine
   each offer's effective quality from its most specific matching media
   range, including parameters. Exclude `q=0`, even when a broader wildcard
   has a positive weight. Prefer the highest acceptable quality and use
   offer order to break ties. Return `406 Not Acceptable` when none matches.
2. Bind `latest` to one published, immutable **instance commit `P`** for
   the entire request. Obtain the public snapshot from the configured reader
   with its selected output temporality. Use compatible bytes only when they
   already form the negotiated representation; otherwise ask the pipeline
   codec service to encode it. Return one valid body, its precise
   `Content-Type`, and `Vary: Accept`. Do not concatenate independent
   responses, include private checkpoint state, or mix `P` and `P+1`.
3. The server owns access control, deadlines and transport compression;
   codecs own body syntax. Bound concurrent requests, lease lifetime, pinned
   bytes, encoding work and response bytes. Reject over-budget work rather
   than truncate a successful response. Release the pin on completion,
   cancellation or timeout. A GET never flushes the receiver, advances the
   seal or a follower cursor, or starts a new output epoch.

## Embedded response handler

[`SnapshotRoute`][route] binds one exact path to a `SnapshotSource` and the
pipeline's `CodecService`. Supply 1 to 16 ordered `(media type, encoding)`
offers and a nonzero response-byte limit. For the embedded counter, use
`reader.http_source(temporality)`; for `/snapshot/metrics` offer
`application/x-protobuf` with `PdataEncoding::OTLP`. The first offer is the
default. Codec resolution and signal checks happen at bind time.

`respond(&request)` negotiates before asking for the latest snapshot. It
accepts up to 32 ASCII media ranges across at most 8 KiB of `Accept` fields,
with up to 16 parameters per range. Malformed fields return `400`; excess
header bytes or ranges return `431`. An unsupported representation returns
`406`, and a non-GET on the route returns `405` with `Allow: GET`. This slice
serves latest only and rejects query parameters.

Before the first commit the response is `204`. A published empty snapshot
is `200` with the selected codec's complete empty representation. Responses
carry `Vary: Accept` and `Cache-Control: no-store`. The encoded body owns
the lease until its last byte-buffer reference drops; another publication
cannot change its contents. Source and encoder errors retain their causes
for server diagnostics. `error.response()` produces a body-free `503` for
an unavailable source or busy codec, or `500` for encoding, size or other
internal failures. No partial payload is returned on encoding failure.

[route]: ../../crates/core-nodes/src/exporters/http_pull/mod.rs

## Live service coverage over Arrow IPC

An embedder can serve the [strict service publisher][service-head] while
it continues admitting and publishing input. Bind its read handle with
`publisher.bind_reader(max_leases)`, then construct
`ServiceCounterRoute::bind("/coverage", reader, max_bytes)`. Pass a
pre-opened loopback socket to `route.serve_loopback` with the connection
limit and deadline. Binding a reader alone opens no socket.

The only representation is `application/vnd.apache.arrow.stream`: one
complete stream containing the [public service table][service-table] at
the latest durable commit. For a host serving `/coverage` on port 9464:

```sh
curl -fsS -H 'Accept: application/vnd.apache.arrow.stream' \
  http://127.0.0.1:9464/coverage -o coverage.arrow
```

An uncertain `123` has both its number and `uncertain=true` in the same
row. An OTLP-only or Prometheus-only request gets `406` before it takes
a lease. Genesis returns `204`; a published empty table returns `200`
with its commit metadata. A complete IPC encoding can be reused across
requests; each route still enforces its own byte limit. An oversized
response fails without sending partial IPC. Handles for one publisher
share a pin limit, and a response holds its pin through the final write.
On shutdown or ambiguous publication, new GETs return `503`; after
restart bind a new handle. To use the same route in pipeline YAML, set
`source: {service_coverage: services}` on an `http_pull` route and set
`max_snapshot_leases` on the strict writer named `services`. Omit
`offers` and `temporality`: this source selects one typed representation.
It can share a listener with codec-backed routes on other paths. See
the [runnable configuration](examples.md#run-the-strict-service-pipeline).

[service-head]: commits.md#embedded-service-counter-publication
[service-table]: readers.md#reading-committed-service-coverage

## Selecting a named reader

The [example route YAML][yaml] selects instance `edge`, cumulative output,
`/snapshot/metrics`, an ordered list of media type and encoding pairs, and
a response-byte limit. `SnapshotRouteConfig<CounterSourceConfig>` takes the
signal from the reader and checks each encoder against it. The pipeline
owner supplies its `CodecService` and a table of explicitly exported
`CounterReader` handles. Lookup happens once, before the listener opens.

A missing name, closed writer or unresolved publication fails setup. A live
reader at genesis is valid. Binding neither reads a snapshot nor takes a
lease; the GET does that later. A route keeps the selected handle even if
the table is dropped. After a writer restart, bind the route again to its
new reader. See the [seed and restart walkthrough][walkthrough] for a
runnable standalone example.

For a **running registered processor**, configure `max_snapshot_leases`
on the writer to export its instance name after recovery. The host can
clone `RuntimePipeline::runtime_services()` before starting the pipeline.
At readiness, `route_config.bind_pipeline(&services)` resolves the name
and encoders within that generation. All routes to the instance share the
writer's lease limit. Shutdown withdraws the name; an old route can finish
sending an already pinned response but cannot acquire another snapshot.
Bind again on restart. The [HTTP pull extension][host] does this for the
configured pipeline: it resolves the reader and opens the listener after
processor recovery, before receiver startup. On shutdown it closes the
socket and releases in-flight leases. The writer option by itself only
makes the read handle available.

Use `routes` to share one listener across up to 16 exact paths. All readers
and encoders must resolve before the socket opens. The request path selects
the route before negotiation or pinning; an unconfigured path returns `404`.
The connection slots and deadlines belong to the listener. Response-byte
limits and media offers belong to each route, and routes for the same writer
share its lease limit.

[yaml]: ../../crates/core-nodes/examples/counter-route.yaml
[walkthrough]: examples.md#serve-a-sealed-fixture-by-name
[host]: ../../crates/core-nodes/src/exporters/http_pull/README.md

## Loopback listener

An embedder can pass an open Tokio `TcpListener` to
[`route.serve_loopback(listener, max_connections, connection_timeout_ms)`][listener].
Use a loopback address: this HTTP/1 listener serves plaintext without
authentication. It accepts one request per connection, rejects GET bodies,
and stops accepting while all connection slots are in use. Pending connects
use the OS backlog; they do not allocate snapshot leases or server tasks.
The HTTP parser uses a 16 KiB buffer limit and accepts at most 64 headers.

One deadline starts at accept and covers incomplete headers and slow writes.
Projection and encoding run synchronously; if they finish past the deadline,
the listener discards the result before sending headers. A deadline reached
mid-write closes the socket, so a client can detect an incomplete response.
The listener retains the snapshot through the final transport write, even
when the HTTP library has already buffered its bytes. Dropping the serving
future closes every accepted socket and releases its lease. Authenticated
remote access and compression remain separate.

[listener]: ../../crates/core-nodes/src/exporters/http_pull/listener.rs

## Two routes for the same metrics

The first example uses a cumulative reader and two representations of its
committed data:

| Route | Offer | What to check |
| --- | --- | --- |
| `/metrics` | `text/plain; version=0.0.4; charset=utf-8` or `application/openmetrics-text; version=1.0.0; charset=utf-8` | A scrape selects one offered text format and decodes the expected counter and labels. |
| `/snapshot/metrics` | `application/x-protobuf` with [`otlp-bytes`][otlp-bytes] | Decode one OTLP metrics service request and compare the descriptor, attributes, value, epoch start, temporality and boundary against the same `P`. |

The text encoders read native OTAP scalar points from one projected scope.
They accept dimensionless units (`1` or empty); `.` and `-` in metric names
become `_`. A cumulative monotonic Sum gets one `_total` sample suffix;
gauges and signed cumulative sums render as gauges. Other units and delta
sums are rejected rather than silently renamed or accumulated. String point
labels use ASCII identifiers. Their values are escaped, and empty values
have the same series identity as missing labels. Conflicting wire names or
duplicate series fail the whole response. A no-recorded-value point emits
no sample; an observed zero emits `0`.

Timestamps come from the point's event time: integer milliseconds for
Prometheus and seconds for OpenMetrics. A sealed empty snapshot is `200`
with an empty Prometheus body or `# EOF` followed by a newline for
OpenMetrics. The encoded-size limit is the smaller of the route budget and
1 MiB. The scalar profile allows up to 8,192 input table rows and 32 labels
per point; it returns a complete body or an error.

If the format cannot express incomplete coverage, withhold the
affected subtotal or fail the read per the [publication policy](publication.md);
do not expose it as a complete value. Consult the reader's seal and coverage
at `P`, not the scrape time.

Use the [edge-count fixture](fixtures.md#edge-count). Scrape each text offer
with the existing receiver and an independent Prometheus parser or server.
In a controlled run with no intervening commit, the OTLP route must report
the same series and value. Asking for only protobuf on the text-only route
must produce 406. Start another commit during a bounded GET: its result
belongs to a later read, never to the unfinished body. The protobuf GET is
not the OTLP/HTTP ingestion protocol.

[scraper]: ../../crates/core-nodes/src/receivers/prometheus_receiver/mod.rs
[plan]: ../../crates/pdata-codec/src/plan.rs
[codec bindings]: ../codecs.md
[otlp-bytes]: ../../crates/pdata-codec/src/codecs/otlp.rs
