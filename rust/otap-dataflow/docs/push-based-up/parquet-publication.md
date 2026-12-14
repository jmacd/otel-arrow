# Parquet exporter and transactional publication

The exporter writes complete integrator and recording-rule OTAP batches to
Parquet object storage. Implement the [publication contract][rfc] so readers
can restore memory, query history, and reproduce the evidence behind an alert.

## Visibility contract

- Preserve the OTAP relationships, original window, writer, revision and
  coverage. Closing a file is not publication. A Delta Lake commit is atomic
  per table; when one publication spans tables, publish a manifest naming the
  exact committed payloads after all parts are available.
- Identify a read token by manifest identity and version. Include per-writer
  incarnation and commit position so a live reader can resume after the
  archived prefix. An unchanged shard need not write new data to be included
  in a consistent read. Coverage and data visibility remain separate.
- Make retries of the same publication idempotent and reject conflicting
  contents. Publish both sides of a derived attribution change together.
  Retain old views for the advertised replay horizon and report expiry.

## Acceptance

Interrupt publication after writing blue's replacement but before green's
replacement is discoverable. Readers still see the previous pair. Finish or
retry the publication: the next manifest exposes both replacements once.
Within retention, the earlier manifest still reproduces the original pair.

[rfc]: https://github.com/open-telemetry/otel-arrow/pull/5088
