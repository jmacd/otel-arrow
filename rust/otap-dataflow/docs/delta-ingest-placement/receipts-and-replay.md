# Output receipts and replay

[Placement RFC] | [Worklist] C1-C2 | [Parquet publication]

**Contract:** a successful output receipt identifies **which fragments became
visible** and **in which committed manifest**. An integrator can release
replayable output only when every required fragment has such a receipt.
This design covers output delivery. Raw input admission, metric revision
resolution and the integrator's private journal bookmark have other owners.

## What survives a restart

The integrator's output reader owns a durable cursor and a retained public
projection (or a durable spool containing that projection). A cursor identifies
the writer, incarnation, reader projection and source commit. The integrator
may advance its private raw-input bookmark independently if it still has
everything required by that public reader. The existing [durable buffer]
acknowledges local admission; its ACK alone does not provide this output
contract.

| Identity | Owner and lifetime | What it proves |
| --- | --- | --- |
| Delivery and fragment | Sender, stable across reconnects. Record the source cut, destination and covered subset before sending. | Which part of the reader's output is still owed. Neither an Arrow row ID nor an OTAP stream batch number is a durable fragment ID. |
| Publication | Publisher, durable before any external write. Binds an ID to a fixed logical group of fragments, source coverage and contents. | Which ambiguous attempt to resolve. Grouping fragments from several deliveries does not merge their completion obligations. |
| Receipt | Published evidence, retained through the retry horizon. Identifies publication and coverage, manifest table identity and committed version. | The group's complete output is visible. A receipt is not a metric point or evidence that unrelated shards have sealed. |

A group can carry progress with no metric rows. Represent that obligation
explicitly and require its manifest receipt, just as for nonempty output.
The [snapshot reader] needs the difference between sealed empty and delayed.
Group only fragments for the same authenticated namespace and logical
destination. A seal proves coverage for a named source and rule group;
receiving it before an earlier fragment completes cannot make a gap disappear.

## Sender and publisher decisions

1. **Split and retain.** Split a snapshot delivery by stable logical
   destination. Retain the delivery and its expected fragments (or a
   deterministic split plan tied to this projection). On restart the sender
   must produce the same obligations even if the preferred peer has changed.
2. **Prepare an intent.** The publisher records which fragments belong to
   its publication, an identity for their contents, and where to recover the
   staged files or input. Persist file descriptors and each confirmed payload
   commit before using them to resume. Never reuse an ID to describe a new
   group. Per-core files and tables can complete in different orders.
3. **Confirm remote visibility.** Only a confirmed manifest commit creates a
   successful receipt. On an uncertain reply, resolve the exact intent in
   committed storage; return the original receipt for a match. A known
   conflict is an error. If history or storage cannot establish the outcome,
   keep the intent pending and surface the reason. A check followed by a
   blind append from two independent peers cannot enforce idempotency.
4. **Complete and release.** Correlate a receipt to the covered fragments
   and expected tenant/destination. Durably record completion before release.
   Repeated or out-of-order receipts can satisfy an obligation only once.
   Advance a sequential reader cursor through the **contiguous completed
   prefix**, even if a later commit finished first. Only then reclaim the
   no-longer-referenced output. Preserve in-flight evidence during shutdown.

One implementation may hold the tracked topic/OTAP response until commit;
another may return a structured receipt. The former still needs a durable
way to recover the association after its stream disappears. Exchanges must
be authenticated: a caller-supplied header or an ACK from an unrelated
publication cannot release another sender's output.

## Failure boundaries

| Failure | Required behavior |
| --- | --- |
| Crash before publication | A missing manifest keeps the delivery pending. Reconcile any committed payload files before retrying. Staged files alone give no success. |
| Manifest committed; publisher missed the reply | Look up this publication and verify its contents. Return the original version and coverage; do not make a second logical publication. |
| Receipt reached sender; sender crashed before saving progress | Reconcile the same outstanding fragment after restart. A second receipt may advance the cursor; it cannot reapply a metric contribution. |
| A preferred publisher is lost with its disk | Retain the sender's output. Retry at an authorized peer only after resolving the original outcome or establishing that the same intent can safely be repeated. Otherwise keep it pending. A new transport attempt is not proof of noncommit. |
| Permanent rejection, lost history or retention exhaustion | Report a failed or unresolved delivery with the affected cut. Never advance on timeout, a high-water mark with holes, or a guessed outcome. Backpressure before pending work exceeds its budget. |

**Idempotency boundary.** Physical exactly-once delivery across independently
formed publications is not promised. A fresh client request can also repeat
input. Preserve metric coordinates, values and flags across either retry;
the integrator defines what counts as a repeated contribution or a revision.
For Kernel, loss of a receipt is a storage question: prove that the configured
committer can reconcile its stable ID despite interleaving writers. Expiring
intent evidence while senders may still retry violates the contract.

For example, after a restart an authoritative manifest read may return:

- **A matching ID and intent:** reconstruct the receipt, including its
  original manifest version. A match on table version alone is insufficient.
- **The ID with different coverage or content:** stop the affected stream
  and preserve both descriptions for diagnosis.
- **No matching ID:** reissue the *same* intent only if the previous attempt
  is known not to have committed, or the backend can safely serialize a
  repeat against it. An in-flight write, a stale snapshot and expired proof
  can all look like absence. None justifies minting a new ID and claiming
  the original attempt failed.

## Worked acceptance case

Let source commit 41 contain fragments `x` and `y`, and 42 contain `z`.
Publisher B commits `{x,z}` at manifest version 90. Its reply is lost. C has
staged `y` but has not published it.

- Restart the sender and B. B recovers version 90 for `{x,z}`. The sender
  may record `x` and `z`, but its cursor must stay before 41. A reader at 90
  sees no `y`.
- Let C publish `y` at 93. After recording that receipt, the cursor can
  advance through 42. A delayed duplicate of B's reply changes nothing.
- Repeat with an unavailable manifest store and then a nonmatching receipt.
  The first case remains retryable; the second surfaces an integrity error.
  In neither case may the sender infer success or silently discard data.

Track pending bytes, oldest unconfirmed delivery, unresolved intents and
receipt timeouts independently of local WAL depth. See [operations] for
inspection and the limits on diagnostic dimensions.

[Placement RFC]: ../../rfcs/0000-delta-ingest-placement.md
[Worklist]: ../delta-ingest-placement-worklist.md
[Parquet publication]: parquet-publication.md
[snapshot reader]: snapshot-queries.md
[operations]: operations.md
[durable buffer]: ../../crates/core-nodes/src/processors/durable_buffer_processor/README.md
