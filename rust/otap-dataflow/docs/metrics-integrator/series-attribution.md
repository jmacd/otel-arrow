# Series attribution: estimate contributions from discarded dimensions

[Worklist](../metrics-integrator-worklist.md) (G1, G3, G4) |
[Reference fixtures](fixtures.md#sampling)

After projecting `host` out of a service counter, how much of its increase
came from a given set of hosts? Sample **series**, not measurements or
traces. This design applies to additive Counter and UpDownCounter changes.
A rule can enable series attribution, [trace drill-down](trace-links.md),
both, or neither. The recorded metric, including its start time and value,
must be identical.

## One item per original series

For each projected group and aligned interval `(start, end]`, first resolve
accepted inputs at the [designated contributor identity](identity.md).
Use the [ledger's reset-aware changes](resolution.md):
an unknown first cumulative value establishes a baseline, not an increase;
a change from 7 to 4 in one UpDownCounter epoch contributes -3. A no-data
marker is not a measurement. Sum resolved changes per identity, across any
resolved epoch breaks, **before** ranking. If a predicate uses a descriptive
dimension that can vary within a pane, preserve disjoint contributions for
that dimension value or reject the predicate; never label a whole-pane sum
with the last observed value. One hundred reports
from one series still make one item, even if none carried an exemplar.

For item `i` let `v_i` be that signed interval sum, `w_i = abs(v_i)` its
selection weight. The exact metric delta is `D = sum(v_i)`. The optional
exact total selection weight is `W = sum(w_i)`, not `abs(D)`. Compute the
magnitude after summation; `+4,-4` contributes zero, not weight 8. Omit
zero-weight items: they cannot change any **sum** estimate. This sample
cannot estimate their count. Reject unsupported/non-finite weights or
arithmetic overflow as a sampling error; never coerce them into ranks.

## Rank law and subset estimate

Use the exponential-rank design of [Cohen and Kaplan][bottom-k]. Draw
independent `U_i ~ Uniform(0,1)` for distinct full series identities, once
per compatible sampling generation. Keep each draw stable across panes,
revisions, replay and partitions: derive it from a common persisted seed,
sampling domain and canonical series key, not arrival order, window, value,
trace ID or the projected group. The statistical model treats the draws as
independent of the inputs and the subset predicate.

1. Compute `r_i = -ln(U_i) / w_i` for positive weights. Keep the `k >= 1`
   smallest ranks and `tau`, the first excluded rank (the `(k+1)`st). A
   bounded max-heap suffices when feeding finalized per-series items. If
   there are at most `k`, set `tau = infinity`; empty is a valid result.
2. Store each winner's series key, allowed dimensions, original signed
   value, weight and rank, **not** an adjusted value masquerading as an
   observation. This is a series-derived interval exemplar, not an OTLP
   measurement; it has no fabricated measurement timestamp or trace link.
3. For a fixed predicate `P` on retained dimensions, sum `v_i / p_i` over
   matching winners. Conditional on all **other** ranks, inclusion means
   beating their `k`th rank. For a winner this threshold is exactly `tau`,
   so `p_i = 1 - exp(-w_i * tau)` (`1` in keep-all). Use `-expm1` for
   small arguments. Nonwinners contribute zero. This rank-conditioned
   estimate has expectation `sum(v_i where P(i))` under the stated law;
   it is not exact on a particular draw. Reject unsupported predicates.

## Merging and persistence

For the same interval and disjoint original series, merge compatible
bottom-k lists in original rank order. Each child must be keep-all or
retain at least the parent's `k`; include each child's first excluded
rank when finding the global `tau`. Add exact child `W` only for unchanged
weights and disjoint ownership. Two time intervals being disjoint does
not make the *series* disjoint. A series discarded in every small pane
can become the winner after summing values over a longer interval.

To reproduce the direct regional sketch, retain bounded full-identity
per-series interval partials (or replay their source) and rank once at the
target interval. Alternatively sum the estimates for a fixed subset over
accepted nonoverlapping panes. This estimates the subset's total change;
it does not recover the regional winners. Stable draws correlate errors
across panes, although linearity of expectation still applies. Never
difference unrelated sampled cumulative series.

Attach a versioned support table to the public `(P, cell)` on capable
links. Include the rank law/seed-domain ID, capacity, retained predicate
fields, `tau` and tie key, winner identities, signed values, weights
and optional exact `W`. An adjusted estimate is not a trace exemplar.
The [instance commit](commits.md) holds recovery state or references for
the same cut. A changed winner or rank can require rebuilding from the
bounded contributor ledger; replay never redraws. Budget source identity,
attributes and scratch in bytes as well as slots. A failure reports the
sketch unavailable, without changing the recorded metric or borrowing the
trace sampler's budget.

For the small [sampling fixture](fixtures.md#sampling), compare rank
conditioning with subset conditioning when the true `W` is available. For
a winning set `S`, let `L = W - sum(w in S)`. Enumerate the exponential
race: `h(empty) = 1`, and `h(A)` is the sum over `j in A` of
`w_j / (L + sum(w in A)) * h(A without j)`. The adjusted signed value
of winner `i` is `v_i * h(S without i) / h(S)`. In the fixture,
`S={A,B}` has probability `64/99` and B's estimate is `-11/4`.
Enumerating every winning set must give mean `-2`. This is a finite
reference calculation, not a production algorithm or a guarantee of
smaller error on every draw.

## Scope and implementation decisions

The continuous law has no ties almost surely. A deployed rank format must
version its seed derivation, numeric precision, comparison and stable tie
key; arrival order is not a tie break. A finite grid with ties does not
have the continuous CDF above. Require its own inclusion law (including
ties and positive inclusion chances) or label its estimates approximate.
The portable numeric profile is open, not permission to mix rank laws.

Gauges describe a population at a boundary, not additive changes. Reject
this mode for gauges. A separate policy could sample one last live reading
per series with unit weight and estimate a population sum and count; it
would need its own staleness and mean contract. Do not rank gauge values,
histogram buckets or trace measurements by `abs(value)` under this rule.

[bottom-k]: https://www.vldb.org/pvldb/vol1/1453884.pdf
