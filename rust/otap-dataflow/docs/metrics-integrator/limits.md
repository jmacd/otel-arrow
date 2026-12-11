# Bound state before and after projection

[Worklist](../metrics-integrator-worklist.md) (C5) |
[Resolver ledger](resolution.md) |
[Runtime admission](runtime.md)

A rule can discard `host` and have one output group but a million independent
cumulative baselines. Conversely, a long range can have one input series
and many open cells. Neither output cardinality nor the number of Arrow rows
is a memory bound. Each rule group needs independent limits, backed by an
instance byte limit, even if its seal never moves.

## What an update must reserve

| Resource | What counts | Behavior at the limit |
| --- | --- | --- |
| Input series | Full typed keys, epochs, baselines, membership and reverse indexes | Reclaim recoverable cold state or pause new keys. Never pool unrelated predecessors in an overflow series. |
| Output groups and cells | Projected keys, groups per pane, output epochs, working partials | Cap independently of input series. Pause rather than redirecting to an overflow group or sealing early. |
| Time and history | Open panes, lookback/range, correction horizon, observations **and bytes** per contributor, closure and edge predecessor | Recover cold rows from a checkpoint or pinned raw range. If no such copy exists, backpressure rather than evicting the oldest value. |
| Histograms | Buckets per point and aggregate, expanded span between exponential offsets, arrays and merge scratch | Validate length, offsets and combined span before allocation. Use an admitted exact layout coarsening or reject the layout. |
| Regional and query state | Retained child cells per parent, pending commits/gaps and bytes, provisional updates, plan size/depth and `Combine` fan-out | Require a bounded strategy at bind. Bound waiting and publication under the [publication policy](publication.md); no unlimited join, reorder buffer or late history. |
| Staged bytes | Key/attribute storage, backing Arrow buffers and their retained capacity, pending batches, dedup records, rebuild/commit scratch | Reserve for the whole update before mutating any cell; reject an update too large ever to fit, otherwise pause. |
| Optional sampling | Separate slot and byte limits for [series attribution](series-attribution.md) and [trace links](trace-links.md), including candidate keys, representatives and rebuilds | Reserve independently. Report which sample is unavailable rather than truncating winners, borrowing the other mode's space or changing the exact metric. |

[Accumulator layouts](accumulators.md) specify what can be coarsened or
replaced without loss; pressure cannot change their meaning. The existing
[temporal processor][temporal] can flush on cardinality pressure. Doing so
here would change which accepted events form a pane. A failed update must
not leave a partial retraction, cell, membership or cursor advance.

Reserve progress headroom separately: [runtime](runtime.md) bounds work per
turn and reserves physical disk for WAL rotation/finalization, checkpoints
and control traffic alongside retained input and output. Pinning a raw range
instead of holding a row in RAM still consumes a [retention budget](retention.md).
Bound simultaneous scratch/replay work, not just the size of the finished
result. Pause data, not controls needed to seal, checkpoint or release pins.
Record any capacity decision affecting the result at its input cut; replay
that decision rather than inspecting today's free memory.
Surface the limiting budget, high-water mark, pause/rejection and resumption
without using raw series keys as diagnostic labels; a UDP drop before durable
acceptance is not an admitted observation. See the [runbook](operations.md).

## Retire by event time, not by scrape activity

Record a closure's event time, epoch and input cut in [recoverable
state](commits.md) or pin exactly the input that reconstructs them. Unlink
the contributor from live membership and reverse indexes. A late observation
before closure can revise an eligible historical pane, not revive the
contributor. Its accepted counter contributions stay in the output prefix.
Keep the closure and any evidence still needed for correction, replay or
retry; once those obligations pass, enforce older-input policy from the
durable cutoffs rather than an immortal set of retired names.

A timed-out contributor has **no confirmed closure**. Keep its membership
in the output epoch's accounting, its input start, last accounted value
and time, and unresolved gaps. Reclaiming RAM is safe if a checkpoint or
pinned input can reconstruct that evidence. Forgetting it is safe only
after a durable new output start and completion of the old epoch's
correction, replay and retry obligations. Preserve the baselines of
continuing contributors across that start.

If progress stops, state must stay bounded. Do not delete the only
predecessor, accept a fresh lifetime total in its place or claim a missing
child is complete. If neither RAM nor pinned storage can advance, propagate
backpressure and expose the cause.

## Pressure case

Keep one service open with a stable writer contributing zero. Under a hard
16-contributor limit, admit 15 other hosts, each adding 1 then timing out.
Their contributions still total `15` after restart. A seventeenth identity
cannot displace one of them just because its marker is no longer visible.
If the limit is on resident memory alone, spill recoverable evidence and
charge the storage; at a hard logical limit, refuse or backpressure.
After a planned output rollover, release eligible disappeared contributors
and carry the stable writer's baseline. Check the old total and the new
epoch independently, as in the [fixture corpus](fixtures.md).

[temporal]: ../../crates/core-nodes/src/processors/temporal_reaggregation_processor/README.md
