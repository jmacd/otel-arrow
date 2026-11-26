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
contributor. Keep only the baseline, tombstone, child partial or retry state
still needed by a retained horizon. Once closure is sealed and replay and
retry cutoffs pass, discard the rows **and** index keys. Enforce older-input
policy from the durable cutoffs rather than an immortal set of retired
names. Reclaim closed output groups by the same rule.

If progress stops, state must stay bounded. Do not delete the only
predecessor, accept a fresh lifetime total in its place or claim a missing
child is complete. If neither RAM nor pinned storage can advance, propagate
backpressure and expose the cause.

## Pressure case

Keep one service open with a stable writer contributing zero. Under a
16-writer cap, admit waves of 15 distinct hosts, each adding 1 then going
absent. After seal and retry cutoffs only the stable writer remains live;
retained RAM does not grow with wave count. Wave `n`'s sealed cumulative
total is `15*n`, including after restart. In a separate run, freeze the seal
and exceed a cap. The pressure outcome leaves prior sealed totals and hard
bounds intact. Drive progress explicitly as in the [fixture corpus](fixtures.md).

[temporal]: ../../crates/core-nodes/src/processors/temporal_reaggregation_processor/README.md
