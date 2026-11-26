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
  retry. For a capable region compare its durable contiguous writer position
  to the edge cursor: an ACK may have been lost. Keep the same publication
  identity. An unaware push destination instead advances on the **exporter
  pipeline ACK** and is at-least-once. Prefer cumulative output there; if
  delta is chosen, count possible duplicate delivery for each retried commit.
  With refinement, withhold and count post-seal corrections to unaware peers;
  do not fold them into later windows.
- **Retention is under pressure.** Check the instance's `K` (the earliest
  raw segment any group still needs), publication reserve, oldest reader
  pin and unacknowledged suffix. Restore the lagging consumer or free physical
  capacity; keep [retention protection](retention.md) and checkpoint reserve
  intact. Do not advance `K` or a reader cursor by hand to clear an alarm.
- **History expired or a writer is missing at cutoff.** A [reader gap](readers.md)
  identifies the requested position, earliest retained position and head;
  resnapshot at an explicitly agreed cut and report the gap. A cutoff instead
  commits an incomplete result: inspect its missing writers/windows and
  generation. Do not call a missing contribution zero or silently replace a
  sealed result. A normal scrape is not a completeness diagnostic.
- **Recovery stopped.** An invalid head, a corrupt required group section,
  or a missing required object stops the **whole instance**. Preserve both
  stores and diagnostics; repair the storage fault and restore a consistent
  namespace from known-good state. Never start the damaged section at zero
  or silently choose a fresh namespace. If durable state is deliberately
  abandoned, fence the old incarnation and agree on non-overlapping coverage
  before resuming [publication](publication.md).
