# Operating and qualifying the metrics integrator

[Worklist](../metrics-integrator-worklist.md) | [Examples](examples.md)

This is the F3 release checklist for `processor:metrics_integrator`
(`urn:otel:processor:metrics_integrator`). Record the build's node and codec
inventory, platforms, feature gates, configured limits and recovery actions.
Separate what is enabled from planned capabilities: the sealed counter path
does not require a StatsD exporter, refinement, richer accumulator types or
sampling. Ship user-facing changelog entries when the components ship.

## Evidence at a common cut

Reuse the [fixture corpus](fixtures.md), its independent expected results and
its restrictions on topology and representation. Drive input time, controls,
durability barriers, ACK loss and restart explicitly; wait on those events,
not sleeps. Compare the descriptor, labels, values, epochs, seal, completeness
and per-writer progress, not Arrow row order or scrape wall time.

- Use [edge-count](fixtures.md#edge-count) for direct, replayed and first
  equivalent OPL output; use [resolver](fixtures.md#resolver) for unknown
  starts, resets, signed changes and no-data followed by late history. The
  retired series must not become live. For supported gauge and histogram
  paths check weighting of unequal populations and diagnostics for
  incompatible bucket layouts.
- Use [window-split](fixtures.md#window-split) at the declared generation
  and split policy. Distinguish mass-conserving estimates from strict rejection
  with incomplete coverage; a receipt-time counter cell on an aligned rule
  grid needs no interpolation.
- For [region-retry](fixtures.md#region-retry), lose an ACK on each side of
  restart, retain the accepted cut, and compare direct with staged output.
  At a snapshot-to-follow handoff, publish the next commit before the
  notification is consumed. A valid registered cursor sees it once logically;
  a request for expired history reports a gap.
- For gated [refinement](fixtures.md#refinement), reorder deliveries around
  the seal. A later seal is not proof of a missing earlier commit. Check
  post-seal behavior separately for capable and unaware destinations.
  For gated [sampling](fixtures.md#sampling), compare each sampler with its
  own population and caps; enabling one cannot change the exact total.

## Capacity and failure drills

For a stated input rate, active series, periods, lateness, history horizon
and allowed follower outage, measure the following together. Report high
water marks and configured ceilings, not just averages.

| Observation | Drill and pass condition |
| --- | --- |
| Resident bytes, live contributors before projection, output groups, open cells and queued work | Increase cardinality and stall seals independently. [Limits](limits.md) still hold; refusals and loss are visible. Retired populations leave no unbounded in-memory history. |
| Physical raw and checkpoint bytes, temporary commit/rotation space and protected reserve | Fill raw admission to its ceiling. A bounded commit, ACK/cursor update and cleanup can still progress. Physical I/O failure is reported; no pinned data is reclaimed to fake progress. |
| Commit latency, replay time, accepted vs. processed input positions, raw segment lag behind the tail at bookmark `K` | Crash before and after each [commit barrier](commits.md). A reader sees the old or the new whole commit. Recover from the retained input, and verify another seal after the fault clears. |
| Head `P`, per-group seal and generation, follower ACK lag, oldest retained `P`, lease age | Stall one destination while reading another. Bound retained history, concurrent leases and pinned bytes. Retained work resumes from its own cursor; expired history reports a gap. |

Report under the primary metric set `processor.metrics_integrator` where the
processor owns the measurement. Count admission refusals/overflows, late
rejections, duplicates suppressed, withheld corrections and incomplete
cutoffs. Distinguish these from [UDP](statsd.md) truncations and receiver
drops, which precede durable admission. Attribute failures to a writer,
instance, reader and position in bounded diagnostics; do not label telemetry
metrics with arbitrary peer addresses, series attributes or commit IDs.

## Runbook

- **A follower is behind.** Compare its durable cursor with the retained
  head and floor. If the suffix is available, restore the link and let it
  retry. The ordinary edge push reader advances on the **exporter pipeline
  ACK**; if a regional admission succeeded but the ACK was lost, retry the
  same stamped points. A contiguous writer position applies only to the
  optional whole-publication feed. An unaware push destination is at-least-once.
  Prefer cumulative output there; if
  delta is chosen, count possible duplicate delivery for each retried commit.
  With refinement, withhold and count post-seal corrections to unaware peers;
  do not fold them into later windows.
- **Retention is under pressure.** Check the instance's `K` (the earliest
  raw segment any group still needs), publication reserve, oldest reader
  pin and unacknowledged suffix. Restore the lagging consumer or free physical
  capacity; keep [retention protection](retention.md) and checkpoint reserve
  intact. Do not advance `K` or a reader cursor by hand to clear an alarm.
- **History expired or a series missed an interval.** A [reader gap](readers.md)
  identifies the requested position, earliest retained position and head;
  resnapshot at an explicitly agreed cut and report the gap. A measurement
  gap instead concerns one series: inspect its cadence, epoch, flags and
  acceptance window. An explicit series end explains later silence. A missed
  interval leaves earlier accepted contributions in the aggregate.
- **Recovery stopped.** An invalid head, a corrupt required group section,
  or a missing required object stops the **whole instance**. Preserve both
  stores and diagnostics; repair the storage fault and restore a consistent
  namespace from known-good state. Never start the damaged section at zero
  or silently choose a fresh namespace. If durable state is deliberately
  abandoned, fence the old incarnation and agree on non-overlapping coverage
  before resuming [publication](publication.md).

### Reclaim a closed service epoch

The [strict service writer][service-run] automatically releases eligible
state when its timer closes a rolling epoch after `lateness`. No command
or second grace period is needed. If the checkpoint is too large,
`metrics_integrator.service_reclamation_deferred` reports that the raw
history is still pinned. Acceptance through the boundary stays closed.
See [automatic release][auto-release] for recovery and capacity behavior.

Use the commands below to inspect a stopped writer or explicitly release
a manually submitted rollover. Back up the store before the first release,
including before upgrading a rolling pipeline to automatic release. Use the
original provisioning values, including the initial epoch, not the
latest start returned by a GET. This example uses a 30-second inactivity
timeout and a one-hour output epoch age, both expressed in nanoseconds:

```sh
service_epoch() {
  action=$1; shift
  "$snapshot" "$action" "$INTEGRATOR_STATE_DIR" 44 services \
    "$INTEGRATOR_EPOCH_NS" 268435456 calls 1 30000000000 3600000000000 "$@"
}
service_epoch service-status
```

The status identifies the latest commit, its boundary in nanoseconds
and whether it closed an epoch. `reclaimed_through` identifies the last
release, or zero before the first. If it equals `commit`, the release
is already complete. For a manual `rollover=true` cut, confirm that **no
correction, replay or retry still needs the input through that boundary**.
The writer cannot establish that for external consumers. Only after that
confirmation, pass the inspected commit number, for example:

```sh
service_epoch service-reclaim 17
```

This is an irreversible release of private history. It takes the writer
lock, checks the token and refuses a non-rollover head, any later admitted
record, or an observation beyond the boundary. If a later cut is needed,
resume normally and wait for an eligible rollover. A timeout or pressure
alarm alone never authorizes deletion.

`released_contributors` counts reusable identities, not bytes. The raw
segment containing the rollover stays pinned. Older whole segments become
eligible for cleanup. Repeating the release at the same unchanged head
reports zero. On an interrupted write, reopen with `service-status`
before retrying. Do not edit files or the replay bookmark. Use the same
pipeline configuration to restart. Batches containing a selected point at
or before the released boundary are now refused, including old retries.
Older binaries cannot open a compacted service head.

[service-run]: examples.md#run-the-strict-service-pipeline
[auto-release]: commits.md#automatic-release-at-the-acceptance-cutoff

### Manage an edge push reader

Stop the edge pipeline. Use the `metrics_integrator_snapshot` binary from
the [walkthrough](examples.md#run-the-registered-writer) on Linux with the
same state root, incarnation, instance, epoch and `raw_capacity_bytes` as the
writer. Each command reopens the existing store under its exclusive writer
lock. A mistyped root or instance is an error.

```sh
edge_push() {
  action=$1; shift
  "$snapshot" "$action" "$INTEGRATOR_STATE_DIR" 42 edge \
    "$INTEGRATOR_EPOCH_NS" 268435456 "$@"
}
edge_push push-status
```

Status prints the output name, state, last agreed `baseline`, consumed
`through`, published `head`, and each retained cut's end time and point
identity. `guard` identifies the observed incarnation, reader generation,
consumed position and head. Copy it from this edge for **one** edit.
If it is stale or a write reports an uncertain outcome, inspect again
before deciding whether any action is still necessary.

| Action after `edge_push` | Effect |
| --- | --- |
| `push-register OUTPUT GUARD CUT` | Start an unregistered or retired reader **after** the selected retained, stamped cut. Use `genesis` to send from commit one if the complete stamped suffix remains. |
| `push-resync OUTPUT GUARD CUT` | Advance an active reader to a newer retained, stamped cut after agreeing on coverage with the destination. The next send is `CUT+1`. |
| `push-retire OUTPUT GUARD` | Retire a caught-up reader. If `through < head`, restore the link and drain it first. |
| `push-abandon-unread OUTPUT GUARD` | Retire while deliberately giving up the entire inspected interval `(through, head]`. Status preserves `through` and reports the head at retirement. |

For example, suppose an unregistered edge retains cuts 20 and 21 and the
destination already covers through 20. With the guard printed by
`push-status`, use `edge_push push-register region "$guard" 20`, configure
`push_reader.output: region` and start the pipeline. It sends 21 first.
The baseline records an operator agreement, not a transfer or a remote ACK.
If the destination still needs expired windows, restore that history or
explicitly account for the gap before choosing a baseline.

After retirement, remove `push_reader`, its output port and the connection
before starting a terminal edge. Retirement releases the pending windows
without changing scrape values. Reusing the name requires explicit
registration; an old completion cannot acknowledge the new registration.
Back up the stopped store before a lifecycle edit if you need to downgrade.
