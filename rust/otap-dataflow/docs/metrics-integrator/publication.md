# Publishing committed metrics to another stage

[Worklist](../metrics-integrator-worklist.md) | Work items: E4-E5

For the [regional example](examples.md#f2-did-retrying-a-minute-count-it-twice),
the edge sends ordinary OTAP metric points. The region journals the inputs it
receives and runs the same integrator over a coarser grid. `__spatial`
identifies the writer; `__temporal` distinguishes revisions of its point.
Retries retain those attributes even if batching changes. Arrival order is
local to each collector; event time determines which window changes.

A missing expected interval is a gap in that series. Keep its earlier
contributions and apply any late observations within the acceptance window.
The [proposed point flags][ends] distinguish an inferred gap, a point's last
revision and the writer's explicit series end. No edge commit sequence,
digest chain, empty seal or proof of fleet completeness is needed for this path.

The [regional retry fixture](fixtures.md#region-retry) compares a direct
sum with a staged sum, including a retry after the region reopens its WAL.

## Optional design: following every publication

The remaining protocol sketch concerns a different requirement: a follower
explicitly requesting every whole edge publication, including empty ones.
It is not a prerequisite for regional aggregation or SDK export.

### Frame a logical commit, not a transport attempt

Negotiate the capability, version, representation, required tables and bounds
before sending extensions. Use the existing per-batch HPACK
[`BatchArrowRecords.headers`][wire] for the proposed commit/part header.
`batch_id` and [`BatchStatus`][exporter] correlate attempts on one gRPC stream;
neither they nor static stream headers survive a reconnect as commit identity.
Do not pass extension data through a path that drops its association: use the
ordinary sealed projection if explicitly allowed, otherwise refuse the link.

The logical header binds writer/incarnation, `P`, predecessor digest (or
agreed starting anchor), logical content digest, changed group generations,
seal decisions, public coverage frontiers and representation. B does not need
A's raw disk positions. Cells use the [rule, generation, output series and
boundary](identity.md), with phase and encoding where applicable. Protocol
metadata is not a grouping attribute.
Bind all dependent tables, including any negotiated public accumulator
partials or sampling tables, to the same commit and stable cell keys. Hash
the predecessor digest and canonical logical contents, including progress
and table associations, not Arrow dictionary IDs, compression, transport
layout or private host baselines.
A retry reproduces the agreed projection and digest. Negotiate one feed per
contribution: reject an overlapping second delta/cumulative view, even though
independent [local readers](readers.md) can ask for both.

Carry `P` even when no metric rows changed. A complete **seal-only** commit
certifies the declared empty window only with the verified prefix through
that commit; silence, the largest `P` seen and a zero-valued series do not.
Give an empty projection a self-contained header with an explicit empty
payload. For split commits identify parts (index/count and their covered
payloads); validate consistent headers, lengths, limits, matching duplicates
and complete logical content before acceptance. Reject conflicting parts;
isolate attempts if rebatched, never splice unrelated layouts. Bound counts,
bytes, reordering distance, concurrent writers/assemblies and lifetime
**before allocation**. A missing part or predecessor gets no success ACK;
on limits/timeouts backpressure or discard staging and request retry of the
missing prefix. Incomplete staging may be lost on restart, never counted.

### B's durable acceptance frontier

For each admitted child writer/incarnation `w`, `H[w]` is the highest
**contiguously and durably accepted** child `P`, not the highest received or
already evaluated by B. Negotiate an initial anchor/coverage. Serialize these
checks with B's ordinary [D1 raw admission](runtime.md):

1. For `P = H[w]+1` require a complete, validated projection and the expected
   predecessor digest. Admit identity, digest, contribution(s) and coverage as
   one logical record (or atomic accepted group) in `quiver_ingest`. Only
   after B's acceptance barrier covers all of it may `H[w]` advance and B ACK
   the whole commit. B's evaluator later consumes that record once in local
   ordinal order. Queuing a batch, receiving one part or setting
   [`wait_for_result`][receiver] alone is insufficient.
2. For `P > H[w]+1`, request the missing prefix; bounded out-of-order staging
   is optional and cannot advance `H[w]`, effect or seal. For `P <= H[w]`,
   **never reapply**. With retained evidence for that `P`, ACK a matching
   retry without another effect; NACK a demonstrated conflict and count it.
   The last digest verifies `H[w]`, **not** arbitrary old commits. A stale
   unknown retry gets a diagnostic and no success ACK on guesswork. Reconcile
   the cursor at a mutually verified retained anchor/proven prefix, or stop
   for explicit resynchronization at a non-overlapping cut. Never skip a gap
   merely to unblock the sender.
3. Checkpoint the child index through B's processed cut `C` in B's private
   [state](commits.md); replay B's accepted tail `(C,A]` to rebuild it through
   the durable frontier before accepting anything new. There is no separate
   regional store to keep in sync. Bound retained digest evidence and
   negotiated retry/reconciliation history; do not expire `H[w]` into a
   fresh writer. Fence retired incarnations durably. After state loss a new
   incarnation requires agreed non-overlapping coverage, not just fresh IDs.

The sender's [follow cursor](readers.md) advances on the whole-commit durable
receipt, not per-part transport success. A restarted sender uses the same `P`
and digest. Keep distinct child writers distinct until resolution: the
designated upstream writer attribute and child output series identify the
contributor; the publication key serves delivery, not series grouping.

### Refinement on a whole-publication feed

Phase (`provisional`, `sealed`, `late`) is **independent** of encoding
(`delta` correction to the previous cell value, or `full` replacement).
Neither encoding is reader temporality. `P` orders changes even when this
cell did not change at every intervening `P`; no dense per-cell revision
counter or new point-flag bit is required. A sealed change can be only a
correction. Keep child contributions in the [private ledger](resolution.md);
replace a full child value rather than adding it twice. Apply an invertible
change or recompute from retained children per the [accumulator
contract](accumulators.md). If a minimum of 2 becomes 8 while another child
has 5, the new minimum is 5. A histogram bucket falling from 4 to 3 needs a
full replacement or an unsupported result, never an unsigned `-1`.

On this feed a missing commit is a delivery gap. It does not erase
earlier accepted measurements or establish when a writer stopped measuring.
Apply the region's ordinary event-time and lateness policy to the points
it has accepted. Keep whole-publication receipts separate from point flags.

## What an ordinary peer sees

Project only ordinary **full values as originally sealed** into the reader's
chosen temporality. Withhold provisional data; withhold and count post-seal
corrections or replacements. Do **not** fold them into a later delta **or a
subsequent cumulative projection**: cumulative output for that path is based
on its sealed-only history, including after restart. No private state,
protocol markers or implied merge/sampling capabilities travel on that path.
At-least-once delivery advances on the exporter pipeline ACK; it does not
prove remote durable acceptance. Prefer cumulative to avoid adding a retried
delta twice. If delta is chosen, increment a possible-duplicate-delivery
counter per retried commit. This counts exposure to duplicates, not evidence
that a remote peer applied a delta twice.

## Acceptance and open choices

- If implementing the optional whole-publication feed, exercise a multipart
  commit and an empty successor separately. Omit a part, restart both sides, then
  retransmit with different batching. The receiver can certify the empty
  window only after completing the prefix. Exercise both demonstrable
  conflicts and retries too old to verify.
- Run the [refinement fixture](fixtures.md#refinement) for both capability
  profiles, with a cutoff between the two commits. Compare the next
  cumulative point as well as the revised window: this catches corrections
  accidentally folded forward into ordinary output.

Specify the versioned negotiation, canonical digest/part encoding, receipt
and reconciliation exchange, evidence horizon and resource defaults before
declaring interoperability. The exact granularity and representation of an
incomplete subtotal on formats without coverage metadata also need agreement:
withhold or explicitly fail an affected ordinary export/read rather than
silently present it as complete. No extension header, side table or flag here
is an assigned OTLP standard.

[wire]: ../../../../proto/opentelemetry/proto/experimental/arrow/v1/arrow_service.proto
[exporter]: ../../crates/core-nodes/src/exporters/otap_exporter/mod.rs
[receiver]: ../../crates/core-nodes/src/receivers/otap_receiver/mod.rs
[ends]: ../../rfcs/0000-metrics-integrator.md#two-ways-a-writer-can-finish
