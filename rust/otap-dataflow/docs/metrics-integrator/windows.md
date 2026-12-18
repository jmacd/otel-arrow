# Event-time windows and conservation of interval totals

[Worklist](../metrics-integrator-worklist.md) (A2).

A pane ending at boundary `b` covers `(b - period, b]` on the rule's UTC
grid. A window may cover multiple panes. An instant exactly at `b` belongs
to the pane ending there. Cadence, range, cumulative start time and when a
reader asks for data are independent. Align the 10-second StatsD grid, the
one-minute edge grid and the five-minute regional grid at the same origin.

## What goes into a pane

For gauges, take the last eligible observation per contributor at the
boundary, respecting absence and lookback. A gauge is a sampled level; its
value is never divided among panes. For sums and ordinary histograms, first
[resolve](resolution.md) reset-aware changes per contributor. Assign a whole
interval that fits a pane unchanged. **If an interval straddles a boundary,
conserve its total and estimate the split by elapsed time.** Knowing that
five requests occurred in 20 seconds does not tell us how many occurred in
the first ten.

For an integral contribution `v` on `(s,e]` with `e > s`, let `x(b)` be
the fraction of that interval at or before `b`, clipped to `[0,1]`.
Choose one uniform offset `u` in `[0,1)` for this contributor and source
interval. At every boundary of interest evaluate the *same* prefix:

```text
F(b) = floor(v * x(b) + u)
allocation to (left,right] = F(right) - F(left)
```

Derive `u` reproducibly from a persisted seed, a versioned allocation
domain, canonical contributor identity, input epoch and source interval;
never from the destination pane, batch ordering or processing clock. Use
the same allocation profile and seed for direct/staged comparison, separate
from either sampler's randomness. Use checked, sufficiently wide arithmetic
on integer durations and a specified fixed-point draw. Set both endpoints
exactly: `F(s)=0` and
`F(e)=v`. This also works for negative UpDownCounter changes using
mathematical floor, not truncation toward zero. Under the uniform-draw
model a pane's expected share is proportional to duration. On any draw
the parts telescope to the original integer exactly. No unit scaling.

For floating-point sums, distribute proportionally in their original unit
without rounding to an integer. Assign the numerical remainder deterministically
and document the floating-point tolerance. For histograms, apply the integer
rule separately per aligned bucket, including zero and overflow buckets, with
a distinct stable draw per bucket. Derive each output count from its buckets;
never round count independently. Split a known sum linearly and omit extrema
on split parts. A missing sum remains missing. Do not emit a numeric optional
field when the wire type cannot represent a valid part (for example a
nonzero sum for zero observations); retain the known whole-interval sum for
reads that can represent it.

Record the allocation policy in the plan and coverage metadata. `reject` is
the strict option: reject/report the straddling contribution and flag missing
coverage. A valid cumulative observation may still establish the next
predecessor. A policy change starts a new generation. Bound fan-out for
long intervals; report an unallocatable interval before partially applying
it. A direct and nested rollup agree when they use the same source interval,
draw and boundaries: adjacent prefix differences cancel. A parent merging
whole child panes must not re-randomize those counts.

## Progress and finality

| Horizon | What it controls |
| --- | --- |
| Contributor inactivity timeout | Time since the integrator last received a point for that series. Expiry publishes a gap for an unterminated series; it neither locates a reset in event time nor releases counter history. |
| Gauge lookback | Which observations are eligible at the evaluation boundary. |
| Allowed lateness | How long an event-time window remains open for late observations before the recorded cutoff. |
| Restatement horizon | How long a negotiated refinement can revise an already sealed cell. |
| Reader retention | How long results remain available at a particular commit. It never advances an event-time boundary. |

The evaluator records the boundary and accepted input cut for each seal.
Use the observations at that cut, including gaps in previously active
series; no fleet-wide signal is needed to advance. An idle window with no
observations has no measured zero. A local cutoff also makes no claim that
an upstream writer has ended its series. The sealed-only policy rejects
and counts post-seal arrivals. A refinement policy can instead publish a
new revision within its horizon; an earlier as-of read remains intact.
Replay consumes recorded decisions, not today's clock. See the [fixtures]
and the [regional example](examples.md#f2-did-retrying-a-minute-count-it-twice).

For a rolling strict service, a timer cutoff at `B` becomes eligible
when the receipt clock reaches `B + lateness`. At rollover it also
[closes acceptance](commits.md#automatic-release-at-the-acceptance-cutoff)
through `B`. Ordinary intermediate snapshots within the epoch still
allow later evidence to affect the next full evaluation.

[fixtures]: fixtures.md#window-split
