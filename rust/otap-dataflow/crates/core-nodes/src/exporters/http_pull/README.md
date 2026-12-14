# HTTP pull snapshot service

`extension:http_pull` (feature `http-pull`, experimental) serves a read-only
pipeline snapshot in response to a loopback HTTP/1 GET. Configure it under
the pipeline's `extensions`; it uses a named reader rather than a pdata
connection. It serves application metrics separately from engine telemetry.

```yaml
extensions:
  snapshot:
    type: extension:http_pull
    config:
      listening_addr: "127.0.0.1:9464"
      max_connections: 4
      connection_timeout_ms: 5000
      route:
        path: /snapshot/metrics
        source: {instance: edge, temporality: cumulative}
        max_response_bytes: 4096
        offers:
          - {media_type: application/x-protobuf, encoding: otlp-bytes}
```

Set `max_snapshot_leases` on the [writer][writer] to export its instance
name. Use `route` for one path, or `routes` for a list of 1-16 distinct
exact paths on the same socket. Each selects its own reader, temporality,
offers and response-byte limit. All paths share the connection limit and
deadline policy. For a strict service writer, use this route instead:

```yaml
route:
  path: /coverage
  source: {service_coverage: services}
  max_response_bytes: 131072
```

This source has one representation, `application/vnd.apache.arrow.stream`;
omit `temporality` and `offers`. It carries uncertainty alongside the
subtotal. A codec route cannot bind a strict service reader, or vice versa.
After recovery, the service resolves the source and encoder, then opens the
listener. A missing reader, incompatible codec or occupied port fails
startup before receivers accept data.

Use a numeric loopback address. This is plaintext HTTP without authentication;
any local client with socket access can read the route. Port `0` selects an
ephemeral port reported by `http_pull.listening`. The positive connection
limit and per-connection timeout cover slow readers. Each GET holds a lease
on one commit through the response write. A GET before the first seal
returns `204`; a sealed snapshot returns `200`. Requests do not advance the
writer. Pipeline shutdown closes the listener and outstanding connections.

The [one-core example][example] serves a cumulative `/metrics` on the same
listener. It defaults to Prometheus text 0.0.4; request
`application/openmetrics-text; version=1.0.0` for OpenMetrics. Protobuf
remains available at `/snapshot/metrics`.

- [Run, scrape and restart the one-core pipeline][example]
- [Negotiation, status codes and resource limits][contract]

[writer]: ../../processors/metrics_integrator/README.md
[example]: ../../../../../docs/metrics-integrator/examples.md#run-the-registered-writer
[contract]: ../../../../../docs/metrics-integrator/http-pull.md
