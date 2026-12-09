# Input affinity before journal admission

[Placement RFC] | [Worklist], A1-A2 and G1-G3 | [Two-core example]

**Decision:** assign a metric name to an input owner before the first
integrator journal write. A pod may receive successive cumulative readings on
different CPUs; the second reading must reach the CPU that holds the first
reading's baseline. The first milestone has one pod, a fixed map and one
durable integrator per slot. It does not need a publisher, Delta, or a peer
membership service.

## What the router owns

The router answers *where should this observation be admitted?* It does not
decide whether the observation is new, late, a correction, a reset, or even
compatible with a previous descriptor. The external [metrics integrator
design] defines writer identity, temporality, flags, aggregation, revisions
and snapshot reads. For example, two writers reporting the same value still
both count; a retry of one writer's contribution does not become a third
writer. A router must not implement either rule by comparing payloads.

| State | Owner and lifetime |
| --- | --- |
| Input key policy and shard-to-slot map | One pod-wide Assigner installs the same fixed revision for every ingress worker, including after restart. Routers read that map; they do not choose owners independently. |
| Parent request and pending fragments | Bounded, in-flight completion state at ingress. This is not a deduplication log or a recovery cursor. |
| Accepted fragments, checkpoint and replay bookmark | The slot's integrator and its persistent volume. Many names and series share this journal. Tenant namespaces remain distinct in recovered state as well as live state. |
| Published snapshot and output progress | The integrator publishes a cut. Each output reader tracks its own delivery progress, independently of input admission and the integrator's private replay bookmark. |

### A versioned key and a fixed map

The v1 input key is `(verified tenant, exact input metric name)`. Take the
tenant identifier from the authenticator's authorized identity, never from a
resource attribute, header supplied by the caller, or default tenant. Take
the name from the metric root row, not a point attribute or output rule.
Require a single nonempty tenant and a nonempty name. Compare their UTF-8
bytes unchanged: no case folding, Unicode normalization, or concatenation
with a printable separator.

Use the following concrete v1 mapping for the example. This is a proposed
local key calculation, not an OTLP header or a new config API:

1. Encode byte `0x01`, then the tenant's byte length as an unsigned 32-bit
   big-endian integer, then the tenant bytes. Append the name's byte length
   in the same format, then its bytes. Reject fields outside the encoding
   and configured input limits.
2. Take the first byte of SHA-256 of that sequence as a logical shard
   (0-255). This is a placement bucket, **not** an identity: two tenants
   can land on the same shard and still must not share metric state.
3. Look up the shard in the configured map revision. For the two-core
   fixture, map 0-127 to slot 0 and 128-255 to slot 1. The vectors
   `("acme", "requests") -> 0x06 -> 0` and
   `("acme", "errors") -> 0xd0 -> 1` hold on every worker and restart.
   `("acme", "Requests")` hashes to `0x6f`: it is a distinct name even
   though the map places it on slot 0.

Keep the key version, shard set, map revision and slot bindings with the
deployment and validate them against the retained owner state at startup.
The map revision is not hash input. Each slot binds one core, an isolated
journal/checkpoint path on persistent storage and one logical integrator
writer. Slots can share a pod's PVC, but never a journal path. Refuse
missing or conflicting bindings; do not take a modulus of the currently
healthy cores. Pin one map
for a request. G1 does not change it under accepted input. Changing key
encoding or redistributing a live shard is a migration, not a config reload.

## Split the OTAP relationships, not the points

1. Authenticate at the root receiver. Restrict this path to metrics and
   validate the root names before dispatch. An authenticated, genuinely
   empty metrics request can complete as a no-op; an absent name on a
   metric row is not an empty request.
2. Use the existing [partition processor] on the root `name` column. Each
   result contains only metric rows with that exact name. Preserve each
   row's resource and scope, descriptor (including unit, kind and
   temporality), metadata, points of all attribute sets, timestamps, values,
   flags, typed attributes and children such as exemplars. Copy shared
   ancestors where necessary. If splitting renumbers local IDs, rewrite the
   references as well: joining a fragment alone must recover exactly its
   original observation subtrees, without dangling or borrowed children.
3. From each resulting fragment compute the key, resolve the owner and
   stamp the internal slot. Carry the verified tenant and exact name through
   dispatch. At the owner, check the received tenant, fragment name and slot
   against the map and the bound journal. Persist the fragment with enough
   trusted context to restore the same tenant namespace on replay. A shared
   disk queue that forgets tenant context does not satisfy this contract.
4. Report a fragment's successful admission only after the owner's Quiver
   durable write boundary. The owner evaluates its recoverable input and
   publishes snapshots separately; its private replay bookmark may advance
   only after the corresponding snapshot is durable. Enqueueing on an
   in-memory topic, scheduling evaluation, or closing an output file is not
   input admission.

Distinct resources, scopes, descriptors and point attribute sets under
`requests` all take the **same route**, not a common series identity. Preserve
conflicting descriptors by default. If a deployment requires validation,
compare the kind under `(tenant, resource, scope, metric name)`. Report a
known conflict to the sender; on a cache miss the owner must look up or
durably establish the declaration before promising conformance. Two first
writers cannot each declare a different kind successfully. This admission
policy changes neither the placement key nor the default pass-through.
Do not open one journal per series or split a hot metric by `service` or a
point attribute. Such a split requires a new versioned policy, a point-level
split with child joins, and an ownership transition. It is not v1.

## Completion, failure and retry

Join the outcomes of **all fragments of the request**, including multiple
fragments for one slot. Subscribe to downstream outcomes before dispatch;
track which fragments remain, not just how many replies arrived. A repeated
reply must not satisfy a sibling. The parent gets one durable ACK only when
every fragment has a durable admission ACK. Any refused, unsent or unresolved
fragment precludes that ACK. Cap fan-out, pending bytes, outcomes and waiters.
Backpressure on capacity; at the deadline return a retryable failure, not
partial success. Invalid identity or malformed metadata is a rejection, not
a request to try another slot.

For example, slot 0 persists `requests` while slot 1 cannot append `errors`.
The parent must not get success. Slot 0 does **not** undo the write. A
client timeout (even after both writes) leaves the outcome ambiguous; the
client can retry the original mixed request. Route it to the same journals
and preserve writer, interval, revision, value and flags. The `requests`
journal may contain a second admission. Only the integrator can determine
that a repeated contribution has no second metric effect. There is no
cross-journal transaction, exactly-once transport or global ordering claim.

If an owner is offline, full, or missing its volume, stop or backpressure
that route. A different healthy core is not an ingest fallback. Recover the
original owner from its durable checkpoint and retained journal tail. G3
adds a peer lookup *before* this local slot lookup; live reassignment needs
a fenced old owner and a successor able to recover all accepted input and
state. Changing a preferred Parquet publisher transfers neither. See
[routing and handoff].

## Functional acceptance

- Send two names under the same resource/scope; attach different point
  attributes and an exemplar. Before evaluation, join each journal fragment
  back to its parents and compare the multiset of typed observations to
  the originals. No `errors` observation may appear on slot 0 and no
  `requests` on slot 1. Repeat with another ingress worker and reordered
  rows. Check both the hash vectors above and tenant isolation: even when
  two tenants share an owner, a snapshot for one cannot contain the other's
  contribution.
- Hold slot 1 immediately before its durable append; observe slot 0's
  admission and a still-pending parent. Release slot 1: one parent ACK.
  Repeat with refusal instead: no success, slot 0's admission survives,
  and a retry routes identically. Remove the verified tenant before
  partitioning: reject with **zero** journal writes, even if a caller sends
  a header called `tenant`.
- In the [two-core example], read the same minute of `requests` after A=4
  and B=3, after B revises to 5, and after replaying that revision. The
  expected snapshot values are **7, 9, 9**, not sums of the deliveries.
  Restart on the same volumes and verify the next cumulative reading uses
  the previous baseline. Losing the owner must produce no new baseline.

Quiver and the partition processor are building blocks in this tree. The
integrator, fixed-map binding, owner validation, trusted topic transfer and
end-to-end admission demonstration are integration work. G1 ends at the
integrator snapshot. On the independent output path, shard the **output**
name within its tenant and use the rule grid/generation and aligned window
end to resolve the logical destination. Choosing a publishing peer does not
confer input ownership or add a metric label. Withholding a [publication
receipt] must not revoke an already successful input ACK.

[Placement RFC]: ../../rfcs/0000-delta-ingest-placement.md
[Worklist]: ../delta-ingest-placement-worklist.md
[Two-core example]: multi-core-pipeline.md
[metrics integrator design]: https://github.com/jmacd/otel-arrow/blob/527f58dfa2404138c8d2380730fa0be4c37d3312/rust/otap-dataflow/rfcs/0000-metrics-integrator.md
[partition processor]: ../../crates/core-nodes/src/processors/partition_processor/README.md
[routing and handoff]: routing-and-handoff.md
[publication receipt]: receipts-and-replay.md
