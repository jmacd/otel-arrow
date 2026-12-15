# Parquet exporter and transactional publication

The proposed archive consumes committed [integrator](metrics-integrator.md)
and [recording-rule](recording-rules.md) output. Use the [placement RFC][rfc]
Parquet committer to make the same batches available for restart, historical
queries and alert replay. Scheduled rules read committed memory; they do not
wait for files to close. A live commit and its archive receipt are different
events.

## What one publication contains

Follow the public output, including commits with no rows. Start with one
writer commit per publication. A roster close and open belong in one commit,
as do **all** changes from one corrected rule evaluation. The sender retains
the replayable batch and a deterministic list of required fragments.
A fragment identifies a logical destination from
[placement history](shard-placement.md), not a particular exporter pod.
All fragments of the change must share one tenant manifest.

| Record | Required fields |
| --- | --- |
| Source commit | Verified tenant, projection, writer, incarnation, commit position `P`, predecessor digest or starting anchor, affected generations, fragment IDs, original windows, placement revision and any cross-owner dependencies. |
| OTAP payload | Resource, scope, descriptor, typed attributes including subject and epoch, points, flags and children. Keep exact start/end nanoseconds, `__spatial` and `__temporal`. |
| Rule result | Rule ID and generation, evaluation boundary, changed cells including explicit withdrawals. Keep input token and coverage as provenance, not series labels. |
| Coverage | Source scope, shard, generation, event-time interval, covered cut, seal status and evidence of coverage, covered absence or gap with reason. |
| Publication intent | Stable ID, source commit, destinations, digest of the canonical contents including coverage (not compression or transport IDs), and references to replayable input or staged files. |
| File member | Fragment, OTAP role, join namespace (`_part_id`), table identity and committed version, exact relative file path, partition values, size and checksum. |

Store full replacements, not signed adjustments to the next interval. A
publication ID resolves a storage retry; it does not identify a contribution.
The [snapshot reader](snapshot-reader.md) resolves point revisions. Archive
the subject-level inputs as well as the team totals when the rule permits
reattribution: the totals alone cannot recover which seven errors moved.

## From commit to receipt

1. **Prepare.** Persist the intent before remote writes. Validate authorized
   destinations, schemas and partition values against the original window.
   Write immutable files for one publication, preserving parent/child
   namespaces. Record closed file descriptors and each confirmed payload
   table commit durably. A Delta commit is atomic only within its table.
2. **Publish.** Once all fragments are ready, use one fenced manifest writer
   to check the ID and predecessor against committed state. Stage out-of-order
   work but publish only the next contiguous source commit. Append one
   manifest transaction with the intent ID and digest, source commit,
   immutable layout reference, rule provenance, coverage and exact members.
   Other groups can have files in the same payload table version.
3. **Reconcile.** On conflict, restart or lost reply, look up the intent
   in committed storage. A match returns the original receipt; different
   contents stop the stream. Resume missing writes under the same intent
   only after establishing noncommit. Keep uncertain attempts pending.
   Blind appends cannot enforce this contract.
4. **Complete.** The receipt names the tenant, publication ID, digest,
   manifest identity and version, source cut and covered fragments.
   Return it only after manifest confirmation. The sender verifies and
   durably records matching receipts before advancing its archive cursor
   through the completed prefix. Duplicate receipts have no further effect.
   Input admission, local spooling and file close cannot satisfy this ACK.

## What the manifest proves

At `M = (manifest table identity, Delta version)`, resolve the immutable
layout history, expected shards and source generations, including periods
before a move. Fold committed entries into the archived prefix `H[w,i]` for
each writer `w` and incarnation `i` of the projection. Carry unchanged
positions forward. A new incarnation needs its own starting state; do not
compare its commit numbers to the old one's.

`H` says which commits are readable, not how far discovery or reporting is
covered. A seal can advance coverage without any files, but only when all
commits it covers are visible at or before `M`. An empty reporting interval
has no samples; it is not a measured zero. A stalled watch leaves a gap.
A correction must replace or invalidate the affected coverage in the same
transaction. It cannot rewrite the evidence at an earlier `M`.

Distinguish **files for one writer commit** from **related inputs on separate
owners**. In a [split roster update](shard-placement.md#route-a-point), each
owner publishes its part with the same roster sequence and expected part set.
The manifest can contain just one part at a given version. The reader must
withhold that change and flag the affected scope incomplete until all parts
are present. One recording-rule writer then publishes both team replacements
as a single result; these never require a cross-writer transaction.

## Bounds and failures

Limit open files, queued groups, unconfirmed bytes, waiters and commit time.
Flush idle writers on a deadline. Backpressure before exceeding the spool
budget; keep unresolved intents across shutdown. Surface pending bytes,
oldest unconfirmed age and failures by stage. Reject unsupported schemas or
authorization failures without falling back to plain Parquet.

Protect manifest and payload log versions, layout, files and receipt evidence
through the promised replay and retry horizons. Compaction and cleanup must
also respect active read leases and pending intents. Report expiry rather
than substituting a newer view or guessing whether an old intent committed.

## Deterministic publication fixture

Use a local store and stop the committer at explicit transaction boundaries.
For the [late team change](README.md#a-late-team-change), let rule writer
`d`, incarnation `2`, commit `41` publish the result of input token A.

| Controlled step | Independent archive reader |
| --- | --- |
| Pin manifest `M90`, `H[d,2]=41`. | Blue 12, green 6, fleet 18. |
| Stage commit `42` for B. Commit blue's file, interrupt green and interleave an unrelated payload write. | Still 12/6. No receipt for `42`. |
| Finish both replacements and commit `M91`. Lose the reply and restart. | 5/13, fleet 18. Every retry returns the same `M91` receipt; `M90` still gives 12/6. |
| Reuse the ID with a different digest. | Conflict; no new visible result. |
| Commit a seal-only group for an idle reporting shard. | Coverage advances with no invented heartbeat. |

[rfc]: https://github.com/open-telemetry/otel-arrow/pull/5088
