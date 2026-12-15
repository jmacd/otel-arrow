# Recording rules and the `up` join

A standing rule turns committed measurements into a derived OTAP metric.
For `up`, start with the roster, even when the liveness selection returns
no rows. For team attribution, reverse the join: every observed error must
survive, including those whose owners are still unknown.

## Install a rule generation

Use the [typed plan in the integrator worklist][plan]. A fixed rule can
construct the plan directly. This example describes the plan, not a proposed
configuration syntax or an existing OPL command.

```text
rule sdk_reporting, generation 3, grid every 10s from Unix epoch
  Select    verified tenant + cluster, presence and heartbeat
  Resolve   memberships as of t; latest eligible heartbeat per subject
  Window    heartbeat in (t-30s,t]; keep membership start for grace
  Combine   subjects LEFT JOIN evidence ON subject, at most one match
  Map       classify using deadline, evidence and input coverage
  Emit      up: cumulative non-monotonic integer Sum per subject

rule reporting_by_cluster, same group and grid
  Select    sdk_reporting at this boundary and input token
  Aggregate sum current levels by cluster; propagate incomplete coverage
  Emit      reporting population: cumulative non-monotonic integer Sum
```

At installation, resolve resource and point attribute keys by scope. Check
types, units, metric kinds, lookbacks, dimensions and output identity. Reject
missing join keys in the schema, unbounded fan-out, cyclic dependencies and
plans requiring finer history than the reader retains. Keep the previous
generation running if validation fails. Changing the join key, evidence
policy, grid or allocation policy starts a new generation at a declared
boundary; do not reuse prior cells under the new meaning.

## Schedule one evaluation

Assign the complete rule group to one worker. For each due boundary `t`,
pin a [snapshot](snapshot-reader.md) across its inputs. Evaluate dependencies
in order against that token. A dependent rule uses the upstream result for
this evaluation, not whichever output happened to arrive most recently.
The same evaluation function serves previews and alerts without publishing
recorded metrics as a side effect.

Two events can make work due:

- A timer advances the evaluation boundary. This must run even if no SDK
  has ever exported a batch. Advance the clock in a fixture to exercise it.
- An accepted revision invalidates retained boundaries. A heartbeat at `s`
  can affect freshness on `[s,s+D)`; a roster change can affect membership,
  description and grace until the next applicable transition. Include
  dependent windows, such as a trailing five-minute sum over revised minutes.
  Use the plan's actual lookback for uptime pairs or other evidence.

Coalesce duplicate work by rule generation and boundary. At each tick,
take the latest eligible inputs for a provisional result. For rules requiring
sealed input, wait for the selected writers' progress through `t` or report
a gap at the deadline. Sealing records a decision at a cut; revising it
requires an explicit restatement horizon and a revision-aware consumer.

Serialize publication for the same cell. Record the last evaluated positions
with the output. If a competing attempt has advanced any input, discard the
stale attempt and read a cut that includes both advances. Replay of an
explicitly requested historical token is a read, never a new publication.

## Availability: expected subjects drive the join

Build one row per [subject](sdk-conventions.md) from memberships with level
`1` at `t`. Collapse job selections **before** counting. Track the start of
continuous selection: adding a job or changing team does not reset the grace
period. Removing the final selection closes the subject; a later reselection
opens a new interval. For a job-specific view apply the job filter first.

Index eligible evidence by subject. For heartbeat mode use the latest
observation in `(t-D,t]` at or after continuous selection began. A retry or
a future-dated point cannot extend this window. For uptime mode use the
configured progress test within one incarnation. Reject ambiguous matches;
do not choose an arbitrary writer. Probe the index once per expected subject.
An unmatched SDK contributes no `up` to that scope. Establish selection and
coverage before treating missing evidence as a failed report. Here `D` is
the allowed silence, including the initial reporting grace period.

| Roster and reporting evidence at the pinned token | Result for this subject |
| --- | --- |
| Selected, with qualifying fresh evidence | `1` |
| Selected, `t >= selected_since + D`, reporting path covered, no qualifying evidence | `0`, including a subject that has never reported |
| Newly selected and still within its initial grace period, without evidence | Pending; no measured zero |
| No longer selected | End membership; no continuing `up=0` series |
| Coverage missing or identity ambiguous | Unknown with a diagnostic |

Store measured `0` and `1` as levels. Pending and unknown are result states,
not additional numeric values. If a formerly positive cell becomes unknown,
invalidate the old reading rather than letting a reader carry it forward.
Count distinct selected subjects for the expected line, including pending
ones. Sum known `up` levels across subjects at the same instant and report
pending and missing coverage alongside that subtotal. An explicitly covered
empty population has count zero; an unavailable partition does not.

When overlapping jobs disagree on team, retain the subject once in the
cluster total and surface the attribution conflict. Count it as unattributed
in the team view unless an explicit authority resolves the conflict.

## Enrichment: observed telemetry drives the join

Resolve counter changes per writer before grouping. For each subject, index
the roster as ordered, non-overlapping description intervals. An instantaneous
observation takes the description effective at that instant. Copy only the
configured descriptive fields; preserve original identity and keep unmatched
contributions in an unattributed group. Liveness does not filter errors.

For an interval change spanning descriptions, use exact finer contributions
when available. Otherwise the plan must select an [allocation policy][windows]:
estimate by elapsed time with a conserved total, or report the unsplittable
amount as unattributed and mark team coverage incomplete. Preserve estimate
status. A recorded team total alone cannot support subsequent reassignment.

## Replace a result, including a disappearing group

Keep the previous result per `(rule, generation, output series, boundary)`
and enough per-subject input to recompute open windows, locally or by replay.
Recompute the affected window at the new token and compare the **union** of
old and new keys. Emit full replacements for changed values and explicit
withdrawals for keys no longer present. A withdrawal removes a cell; a
measured zero keeps it. Include coverage changes even if the value is equal.

For the [team example](README.md#a-late-team-change), publish blue `5` and
green `13` together in one [logical commit](parquet-publication.md). The
seven removed from blue are not a negative request measurement. Give the
output writer its own revision order; keep the input token as provenance.
Persist delivery identity with the result so a retry reuses the publication.
Only send revisable results to consumers that can replace or withdraw cells.

## Limits and diagnostics

Budget active subjects, history bytes, affected windows and queued evaluations
per tenant. A liveness pass needs one membership and one evidence lookup per
subject after indexing. Reject plans that exceed configured limits. On
runtime exhaustion, report delayed or incomplete evaluation; never silently
discard subjects or publish half a replacement. Expose evaluation lag, input
gaps, ambiguous matches, late revisions outside retention and retry failures
without using individual pod IDs as diagnostic metric dimensions.

## Acceptance

Run the [shared examples](README.md#shared-examples) with a fixture reader
and a sink that records commits. Compare a full replay to incremental results
at each token. Also move the **only** member out of a team: the prior cell
must disappear. Retry after losing the commit response and confirm one
replacement, including in a dependent rule.

[plan]: https://github.com/jmacd/otel-arrow/blob/527f58dfa2404138c8d2380730fa0be4c37d3312/rust/otap-dataflow/docs/metrics-integrator/queries.md
[windows]: https://github.com/jmacd/otel-arrow/blob/527f58dfa2404138c8d2380730fa0be4c37d3312/rust/otap-dataflow/docs/metrics-integrator/windows.md
