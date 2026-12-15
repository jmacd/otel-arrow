# Metrics integrator for push-based `up`

This proposed profile of the [integrator RFC][rfc] preserves what a rule
needs to answer two questions at time `t`: who was selected, and what did
each SDK actually report? The integrator resolves one input writer at a time.
[Recording rules](recording-rules.md) join the inputs, decide freshness and
count distinct subjects. No application sample is required to open a slot.

## Input records and keys

Bind each selected instrument to a role, descriptor and identity mapping in
a versioned plan. Preserve typed OTAP resource, scope and point attributes,
start if known, end, flags and value. The following are logical records, not
new OTLP fields:

| Input | Retain for the rule |
| --- | --- |
| [Roster](roster-publisher.md) | Scope, authority epoch, sequence, config generation, source, job/target selection, subject, descriptions, effective time and presence level. |
| [SDK](sdk-conventions.md) | Subject, process identity and epoch, observation time, heartbeat or uptime value. Keep requests and errors with their original intervals and dimensions. |
| Coverage | Source and scope, covered interval or gap, reason and progress. Associate inventory completion with its exact membership set, including the empty set. |

The subject is `(verified tenant, cluster, pod UID, slot)`. Use a declared
singleton slot for one SDK per pod. Keep separate selections of that subject
by different jobs. Diagnose an unresolved mapping in the affected scope;
never match missing keys to one another or substitute IP, team or pod name.

Key the resolver by designated producer identity, scoped metric descriptor
and typed point attributes. Track measurement epochs within that key. A
restarted SDK can serve the same slot without inheriting its predecessor's
uptime. A roster authority is a writer, not one SDK per target. A relabel
can change the selected series without resetting an SDK counter.

## Resolve before projecting

Use aligned UTC windows `(start, end]`. Keep exact transition and observation
times inside a window: two changes in a minute can matter even if the closing
level did not change. Resolve by event time, not receipt or flush order.

- **Presence.** Interpret the cumulative non-monotonic Sum as a `0` or `1`
  level. The first `1` applies immediately, even without a known zero start.
  Use the last effective step at or before `t` while covered. Preserve the
  original selection time across unchanged refreshes. Presence `0` closes a
  selection. Stop carry on a no-value marker or series end.
- **Recorded `up`.** Preserve each subject's `0` or `1` at its evaluation
  boundary. Here `0` describes a selected, non-reporting subject. The cluster
  rollup is an integer level that can exceed one. Neither series accumulates
  across ticks. A missed tick is a gap; a reader requesting a different
  instant must reevaluate from the underlying evidence.
- **Liveness.** Retain real heartbeat timestamps and ordered uptime samples
  with epoch boundaries. Supply the predecessor needed to test advancement
  within one epoch. Never turn a carried value, a repeated export or a new
  baseline into another advancing pair. A late sample can change past
  freshness, not its own observation time.
- **Counters.** Keep reported deltas or difference adjacent cumulative
  readings within a writer epoch. A genuine zero start permits the first
  increment; an unknown start establishes only a baseline. Resolve resets
  before grouping. Insertions replace the affected edges on both sides.
  Preserve source endpoints, subject and split policy so a later team change
  can reallocate the same errors. Mark estimated splits or report a gap
  under a strict policy. Do not apply the indicator exception to other Sums.

## Progress without points

Schedule a seal for each grid boundary after the allowed delay, even for a
configured input with no series. Journal the boundary, accepted input cut
and coverage decision. Replay the decision, not the restart clock. A seal
says what the owner processed, not that discovery or the reporting path
was healthy.

Apply both sides of a relabel and its coverage together. Detect duplicates
by `(scope, authority epoch, sequence)` and, across a move, the declared
part. Ignore identical retries and reject conflicting reuse. For a batch
split across owners, retain the expected parts and predecessor information
with each local commit. The reader verifies completeness across owners
before exposing the change. Never advance coverage across a sequence hole.

Track discovery continuity separately from reporting-path coverage. Start
roster carry at a complete inventory; a watch gap interrupts it until a
new inventory establishes current state. Do not backfill the gap. Require
progress from all declared [input owners](shard-placement.md) and surface
known intake loss, lag or unresolved identity for the affected selection.
An empty covered interval differs from both a missing owner and a zero.

For example, a heartbeat owner can certify that it processed its journal
through the tick's intake position, even when no SDK sent a heartbeat.
The configured receivers must also report their progress or a gap for that
scope. This measures what reached the monitored intake by the decision cut;
it cannot distinguish a stopped SDK from a broken path upstream of intake.
Late evidence can revise that decision. Do not infer receiver health from
the presence of an unrelated SDK's traffic.

The rule clock advances through initial grace and allowed silence even if
no data changes. Give it selection starts, observation times and coverage
for the required lookback. Only the rule can conclude `up=0` at a deadline;
without coverage it cannot infer failure from silence.

## Commit and repair

Expose one immutable cut `(writer, incarnation, P)` per integrator writer.
`P` orders commits within that incarnation, not events or SDK restarts. A
commit binds plan generation, seals, coverage and all related OTAP tables,
including closures and any empty progress. Give the [live reader][reader]
and [archive](parquet-publication.md) the same committed projection.

For a given series, epoch and original interval, `__spatial` distinguishes
writer contributions and `__temporal` orders revisions of one contribution.
Neither is a subject label. Accept a newer full replacement, ignore older
replays and matching retries, and reject conflicting contents at the same
revision. A repair that removes a row needs an explicit retraction. Publish
all affected replacements at a new `P`, including changed carry through the
next step or dependent lookback. Do not mutate the old cut or charge the
change to the arrival minute.

Set allowed lateness, post-seal correction horizon and read retention
independently. Retain recoverable per-writer observations, closures and
revision evidence through the repair and retry horizons, plus rule lookback
and the predecessor at the left edge. Preserve active levels across idle
windows. Beyond the advertised repair range, reject and count the correction
with the earliest repairable boundary; do not apply only part of it.

Cap contributors, observations per writer, affected windows and retained
bytes per tenant and instance. Reserve space for a whole repair and its
commit before changing state. Backpressure on temporary exhaustion; reject
an oversized update explicitly. Never evict the only baseline to admit it.

## Acceptance fixtures

Drive a virtual clock and capture commits. Compare rows, timestamps and
coverage at the same cuts live and after archive replay.

- Open at 12:00 and close at 12:04. Read `1` at 12:02 and closed at 12:04.
  Insert a discovery gap at 12:02: the level there becomes unknown, not `0`.
- Run the [three-slot example][examples] with coverage through second 50.
  Pin those commits. At 29, `c` is pending; at 30 it is `0`. At 50 both
  heartbeats expire without a new commit. Repeat with missing reporting
  coverage: silence is now unknown.
- Insert `903` between unknown-start `900` and `907`: replace `7` by `3`
  and `4`. Restart the SDK under the same slot; no cross-epoch difference.
  Replay a team correction twice: the rule can move seven errors once,
  preserve the fleet total of 18 and still read the original cut.
- Expire the repair horizon and submit a new revision for that minute.
  Expect a range error and no changes to either attribution or coverage.

[examples]: README.md#shared-examples
[reader]: snapshot-reader.md
[rfc]: https://github.com/open-telemetry/otel-arrow/pull/5087
