# Proposed Delta publication mode for the Parquet exporter

[Placement RFC] | [Worklist], B1-B3, C1-C2 and H1-H2

**First deliverable:** one integrator output fixture, one exporter, one
independent reader. Keep plain `exporter:parquet` as the default. Bind the
optional `parquet_committer` capability to a Delta provider, reusing the
existing storage configuration. Only the provider needs the Kernel dependency.
The fixture runs without Dicer, a live integrator, or a cloud account.

## Boundary with placement

| Direction | Information | Responsibility |
| --- | --- | --- |
| Router to publisher | Authenticated tenant, logical shard, output window, OTAP fragments and completion association | Select the local or one-hop route. Preserve the same logical destination on retry. |
| File writer to transaction writer | Closed file descriptors grouped by logical publication | Keep Arrow data on the per-core path; hand off only metadata to a local commit coordinator. |
| Publisher to router | Receipt identifying the publication, committed manifest table/version and covered fragments, or an explicit failure | Complete output only on confirmed remote visibility. No peer lookup in the exporter. |
| Storage to query reader | One pinned manifest snapshot and its exact referenced payloads | Read without contacting the writers or consulting the placement map. |

## Turn today's writes into a publication

1. **Prepare.** Reuse the exporter's [schema normalization], [ID generator]
   and [writer manager]. The process-local batch number tracks outstanding
   writes; `_part_id` scopes physical parent/child IDs. Neither is a metric
   coordinate or a durable publication ID. Persist the publication ID and
   input coverage before the first remote attempt. Combine multiple inputs
   for the same destination to make large files; for the first implementation
   give each file exactly one publication group. Open transactions on the
   target table snapshots and use Kernel's `write_state` to validate table
   features and physical write schemas before producing files.
2. **Close.** Extend the writer result beyond counts: collect table/payload
   type, table-relative path, byte size, partition values, ID namespace and
   the other add-file metadata required by the table. Preserve nanosecond
   boundaries and typed attribute values; explicitly map OTAP unsigned IDs
   and timestamp precision to lossless Delta-compatible columns. File close
   is necessary but does not publish an OTAP group.
3. **Commit payloads.** The candidate layout has one table per OTAP payload
   schema. Use `add_files_schema` to construct the required `EngineData`.
   Stage file metadata with `add_files`, call `commit` for each table, and
   retain confirmed versions.
   Gate table creation and schema evolution separately; begin with known,
   provisioned schemas. Reuse an object-store client or prove equivalent
   URI roots, conditional writes and credentials in the selected engine.
4. **Publish and read.** After all required payload commits, append the group
   to a manifest table with its stable ID, logical shard, effective placement
   revision, integrator snapshot, coverage, join namespace(s), exact file set
   and payload table identities/versions. A seal-only entry needs no payload
   commit. Only the manifest receipt completes the group. Readers pin one
   manifest version and use [Kernel time travel] for each payload table.
   A payload snapshot alone can contain files from *other* groups still in
   progress. Apply exact row predicates after [Kernel file pruning] and
   verify physical-to-logical mappings, including partition columns.

Compaction and vacuum must respect retained read tokens and in-flight intents:
keep the referenced log history and data files for the promised horizon.
Evaluate carrying a stable publication-group ID on rows so a newer manifest
can identify the same data in rewritten files. That ID cannot restore an
expired snapshot. Retain exact nanosecond coordinates independently of Delta's
microsecond timestamp type.

The [Kernel transaction API] includes `with_transaction_id(app_id, version)`
to record a Delta `SetTransaction` action. Evaluate it for **one publication
stream** per exporter incarnation, with durable monotonically increasing
versions and serialized outstanding versions per table. Demonstrate how to
look up the committed evidence through the retry horizon; a high-water mark
alone does not identify arbitrary out-of-order batches. This is bookkeeping
for an ambiguous storage commit. The integrator's `__spatial`, `__temporal`,
point interval and descriptor survive unchanged for revision-aware readers.

## Failure decisions

| Observation | Action |
| --- | --- |
| A file fails to close, or only some payload tables commit | Withhold the manifest and receipt. Retry the missing work; clean up only files proved unreferenced and outside retention. |
| `CommitResult::Conflicted` | Refresh the table snapshot and check for the original publication before constructing a new transaction. A competing writer's table version is not our receipt. |
| Retryable I/O or a lost commit response | Keep the intent. Resolve durable evidence of success before a fresh append; if the result cannot be established, report it and keep the output pending. |
| Nonretryable schema, authorization or protocol error | Report the failed destination and reason; no successful ACK or raw-file fallback. |
| Restart after manifest commit but before the receipt | Recover the manifest reference by the stable ID and return the same receipt without a second logical publication. |

## Feasibility gate

The [upstream project] describes its write support as experimental blind
append. Start with a released `delta_kernel` and verify the chosen engine
against the workspace Arrow, Parquet, `object_store`, Rust and crypto-provider
features. [Kernel's commit outcomes] distinguish success, conflict and
retryable failure. Record the supported backend and table features from a
working round trip; do not infer row uniqueness, atomic multi-table commits
or compare-and-swap on a placement map from a successful blind append.

The acceptance case is a reader that reconstructs resource, scope, metric,
point attributes and revisions across a crash between payload and manifest
commits. A directory listing or a count of successfully closed files cannot
establish that property.

[Placement RFC]: ../../rfcs/0000-delta-ingest-placement.md
[Worklist]: ../delta-ingest-placement-worklist.md
[schema normalization]: ../../crates/core-nodes/src/exporters/parquet_exporter/schema.rs
[ID generator]: ../../crates/core-nodes/src/exporters/parquet_exporter/idgen.rs
[writer manager]: ../../crates/core-nodes/src/exporters/parquet_exporter/writer.rs
[upstream project]: https://github.com/delta-io/delta-kernel-rs
[Kernel time travel]: https://docs.rs/delta_kernel/0.31.0/delta_kernel/snapshot/struct.SnapshotBuilder.html#method.at_version
[Kernel file pruning]: https://docs.delta.io/kernel/rust/reading/building_a_scan.html
[Kernel transaction API]: https://docs.rs/delta_kernel/0.31.0/delta_kernel/transaction/struct.Transaction.html
[Kernel's commit outcomes]: https://docs.rs/delta_kernel/0.31.0/delta_kernel/transaction/enum.CommitResult.html
