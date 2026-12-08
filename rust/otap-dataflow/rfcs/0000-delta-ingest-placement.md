---
Proposal Name: delta-ingest-placement
Start Date: 2026-12-07
RFC PR: Pending
Tracking Issue: Pending
---

# RFC NNNN: Storage-backed placement for a self-hosted telemetry ingest queue

## Summary

Let any ingest agent receive telemetry, use OTAP to forward it to a preferred
writer, and use Delta Lake to publish immutable Parquet files for independent
query workers. Agents exchange membership, load, and placement through shared
storage. The placement algorithm runs in an agent; operators do not need to
deploy a separate Assigner service. **Placement chooses where the next batch
should go. A confirmed data commit determines what readers can see.**

## Motivation

The [durable buffer] already uses [Quiver] to absorb bursts, replay a local
write-ahead log (WAL) after a restart, and retry downstream delivery. The
[Parquet exporter] already writes OTAP payloads to object storage. A
self-hosted service needs a way to combine these capabilities across machines:
accept traffic at any healthy endpoint, form reasonably sized files even when
ingress is spread across agents, and add query capacity without moving data.

An exclusive writer per shard would make failover harder than this use case
requires. If two writers publish distinct batches for the same shard, both
belong in the query result. The initial contract is at-least-once ingestion
into an unordered collection, not a broker with ordered partition offsets.

## Guide-level explanation

Consider agents A and B receiving telemetry for the same tenant. Both run a
**router** (Dicer's Clerk role) and a **writer** (its Slicelet role). A
logical shard is a stable grouping of telemetry, for example a tenant plus a
fixed hash bucket; its identity does not include an agent or CPU core.

1. A receives a batch for shard 17. Its cached placement map names B, so A
   forwards the batch to B over OTAP. B would write locally if it had received
   the batch directly.
2. B stages the batch in local Quiver. The exporter writes Parquet files, and
   its commit coordinator publishes the batch to Delta. Once that publication
   is confirmed, B acknowledges A, and A can acknowledge the sender.
3. Placement changes to prefer A. A starts collecting new batches locally.
   B can finish publishing its backlog. Readers see the committed data from
   both writers; no files or open WALs move as part of the rebalance.
4. When query load rises, more query workers can read the same committed
   snapshot. A query worker needs neither a writer assignment nor access to
   either agent's disk.

A one-agent deployment follows the same path without the forwarding hop.
Placement is transparent to OTLP senders.

## Reference-level explanation

### Storage is the coordination protocol

| State | Where it lives | Who uses it |
| --- | --- | --- |
| Pending bundles, WAL, local replay progress | Quiver on the writer's disk | The writer and its local recovery path |
| Membership and load | Small control records in shared storage | Each agent publishes its endpoint, incarnation, readiness, and load, including an idle heartbeat |
| Preferred writers | A versioned shard map in a Delta control table | An embedded publisher proposes updates; agents cache committed maps |
| Published telemetry | Immutable Parquet files referenced by committed Delta state | Query workers and downstream consumers |

The publisher reads recent agent reports and the previous map. It keeps
healthy placements when possible and moves shards away from unavailable or
overloaded writers. A missing heartbeat makes a writer a candidate for
replacement; it does not prove that the writer has stopped. Reports and map
refreshes run off the ingest path. Agents do not scan telemetry files or
consult storage on every request.

An agent can take over publishing by deriving a proposal from the last
committed map. Publishing must conditionally replace that revision: if two
agents propose successors, one wins and the other rereads before proposing
again. Two blind Delta appends do not implement this check. The control-table
implementation must demonstrate conflict detection for the same map revision.
The map governs routing only, so a data commit needs no transaction spanning
the control and telemetry tables.

### Routing and publication

Ingress computes the shard within the authenticated tenant's namespace. A
request spanning shards is divided into independently publishable batches,
preserving OTAP parent/child relationships. Ingress acknowledges the request
only after all its parts commit. Forwarding is at most one hop: a writer
accepts a forwarded batch locally or returns a retryable failure, rather than
forwarding it again. With no usable map, an authorized, healthy local writer
can ingest directly. Normal capacity limits still apply.

The proposed [Delta Kernel Rust] integration has two responsibilities. A
Parquet writer produces files and their metadata. A transaction writer
publishes them and returns a commit receipt. These can live in a Delta
exporter or be split between the existing Parquet writer and a coordinator.
[RFC 0009] describes hosting a service across one node's per-core instances
and explicitly considers an exporter transaction writer. That is a useful
local boundary; cross-agent placement comes from shared storage, rather than
extending a local `WorkCoordinator` grant across machines. Only file and
commit metadata need cross the local coordinator boundary.

Readers select committed snapshots rather than listing a bucket. One OTAP
batch can produce several related payloads. A publication must make the
complete batch discoverable. A Delta commit is atomic **per table**. If the
payload layout uses separate tables, the writer must first commit the payloads
and then publish a manifest naming the required table versions; readers use
that manifest as their visibility boundary. Closing files or observing a
parent row alone is insufficient.

### Acknowledgement and recovery

The existing durable buffer acknowledges upstream after the local WAL write.
That remains useful for local durability, but placing it before a Delta
exporter does **not** make that acknowledgement remote-durable. This service
must preserve the association between the ingress request and its pending
bundles until the remote publication receipt arrives.

| Event | Required outcome |
| --- | --- |
| Writer restarts with its disk intact | Replay pending Quiver bundles, including shards now assigned elsewhere. |
| Writer and disk are lost before publication | No remote-durable success was returned. The sender can retry at any agent. |
| Files are uploaded but publication fails | Readers see no partial batch. Retry publication or reclaim unreferenced files after a safe retention interval. |
| Commit outcome or reply is lost | Resolve the publication by a stable ID recorded before the attempt. A fresh client retry can still duplicate telemetry; there is no end-to-end exactly-once promise. |
| Remote storage is unavailable or slow | Limit pending bytes, open files, outstanding commits, and ingress waiters. Apply backpressure or return a retryable failure; never report a local write as a remote success. |

Map staleness, forwarding failures, local spool usage, commit latency, and
the age of the oldest uncommitted batch should be observable separately. An
operator can then distinguish poor placement from a slow storage backend.

## Drawbacks

Remote acknowledgement adds file-flush and commit latency. Smaller files
reduce that wait but increase object and transaction costs. Polling controls
how quickly placement adapts and costs storage requests even when idle.
Advisory routing also allows short periods of fragmented writes during a move.

## Rationale and alternatives

- **Always write locally.** This is a useful baseline and the fallback. Add
  placement only where grouping a shard's traffic produces better file sizes
  or spreads ingest load enough to justify an extra hop.
- **Run the Dicer Assigner.** Its Scala service and Rust clients already
  distribute assignments. That is attractive for an existing Dicer deployment;
  it adds a service and a control RPC to a storage-backed installation.
- **Require an exclusive writer.** Ordered offsets or noncommutative updates
  would justify fencing. Checking a separate placement table before a blind
  data append leaves a race: the data commit itself must reject a superseded
  writer. This proposal avoids that requirement for unordered telemetry.

## Prior art

[Dicer] separates the placement algorithm from the libraries that route and
serve requests. This proposal borrows those roles, not its wire protocol or
its load-balancing algorithm. The [Delta transaction protocol] supplies the
other half: writers prepare immutable files, then atomically publish a table
version. Quiver supplies local replay while publication is pending.

## Unresolved questions

- Which tenant-scoped key and bucket count group typical ingest traffic
  well enough to beat always-local writes?
- Which OTAP table layout and publication ID let the Delta exporter recover
  an ambiguous commit and expose complete batches most economically?
- Which control-table operation provides the required revision check on
  supported backends? How frequently should agents report load, refresh maps,
  and expire old reports without growing the control log excessively?
- What batching delay and spool limits give operators a useful tradeoff
  between remote acknowledgement latency and Parquet file size?

## Future possibilities

Measured load could justify a more sophisticated placement algorithm without
changing the ingest or query protocol. Durable consumer offsets, exclusive
ordered writers, and serving queries over uncommitted local data would each
add a different correctness contract and are outside this proposal.

[durable buffer]: ../crates/core-nodes/src/processors/durable_buffer_processor/README.md
[Quiver]: ../crates/quiver/README.md
[Parquet exporter]: ../crates/core-nodes/src/exporters/parquet_exporter/README.md
[Delta Kernel Rust]: https://github.com/delta-io/delta-kernel-rs
[RFC 0009]: ./0009-work-coordinator.md
[Dicer]: https://github.com/databricks/dicer
[Delta transaction protocol]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md
