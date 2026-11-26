# Export a committed snapshot in an HTTP response

[Worklist](../metrics-integrator-worklist.md) | [Reader contract](readers.md)

The proposed endpoint receives a **GET** and exports **pipeline data** in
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

For the one-core demo, bind the route to a read-only handle supplied by the
named instance's reader on that runtime. The handle acquires/releases an
immutable commit lease; the HTTP handler never opens the input log or calls
the mutable evaluator. Reject an unbound or inaccessible reader at startup.
This is a proposed snapshot interface, not a general request channel between
pipeline nodes. Another snapshot source can implement the same contract.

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

## Two routes for the same metrics

The first example uses a cumulative reader and two representations of its
committed data:

| Route | Offer | What to check |
| --- | --- | --- |
| `/metrics` | `text/plain; version=0.0.4; charset=utf-8` or `application/openmetrics-text; version=1.0.0; charset=utf-8` | A scrape selects one offered text format and decodes the expected counter and labels. |
| `/snapshot/metrics` | `application/x-protobuf` with [`otlp-bytes`][otlp-bytes] | Decode one OTLP metrics service request and compare the descriptor, attributes, value, epoch start, temporality and boundary against the same `P`. |

The proposed text encoders own name and unit translation, labels, timestamp
units (Prometheus milliseconds, OpenMetrics seconds), and the OpenMetrics
end marker. Reject translation collisions instead of merging series. Render
a cumulative monotonic Sum as a counter and a non-monotonic Sum as a gauge;
the latter remains additive in storage. Omit a stale series rather than print
a zero. If the format cannot express incomplete coverage, withhold the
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
