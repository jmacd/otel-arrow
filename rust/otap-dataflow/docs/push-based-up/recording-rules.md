# Recording rules and the `up` join

A standing rule evaluates a window or instant at a specified read token and
emits a derived OTAP metric. Give the rule a stable identity and generation;
record the input token as provenance, not a metric label. Whole rules can run
independently. The first deliverable is the following join, not a general
distributed query language.

## Availability: expected subjects drive the join

At evaluation time `t`, select distinct expected subjects from the relabeled
roster, then **left join liveness** by the [subject key](sdk-conventions.md).
An effective transition applies at its timestamp. Project the applicable
Kubernetes descriptions onto the result.

| Roster and reporting evidence at the pinned token | Result for this subject |
| --- | --- |
| Selected, with qualifying fresh evidence | `1` |
| Selected, deadline passed, reporting path covered, no qualifying evidence | `0`, including a subject that has never reported |
| Newly selected and still within its initial grace period, without evidence | Pending; no measured zero |
| No longer selected | End membership; no continuing `up=0` series |
| Coverage missing or identity ambiguous | Unknown with a diagnostic |

Record `up` as an OTel UpDownCounter (cumulative non-monotonic Sum). Add
**levels across distinct subjects at the same time**, not successive levels
over time. Job views may overlap; for a cluster count deduplicate by subject
before summing. Output known values with their coverage; never claim an exact
total for an incomplete scope. Here `up` measures reporting through the push
path, rather than successful scraping of an endpoint.

## Enrichment: observed telemetry drives the join

Left join telemetry to the roster description at the telemetry's event time.
Keep unmatched telemetry unattributed and preserve its writer identity. Apply
declared descriptive fields without fanning a request out across matching
jobs. For an interval that straddles a label change, the rule must declare
its allocation policy; an interval total alone cannot give an exact split.

A correction replaces the contributing subject's prior attribution within
the same window. Publish revised cells together, retaining other contributors.
Moving seven errors is not a negative request measurement in a later minute.
Downstream rules must replace the prior result rather than add both revisions.

## Acceptance

Use both [shared examples](README.md#shared-examples). Advance the clock with
no application input to exercise the deadline. Then hold the clock fixed and
reevaluate a corrected minute: the two team totals change together, their sum
is conserved, and retrying the evaluation does not change it.
