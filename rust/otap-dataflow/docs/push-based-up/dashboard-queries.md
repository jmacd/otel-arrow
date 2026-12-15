# Dashboard range queries

**Proposal:** plot the number of expected SDK subjects beside `sum(up)` at
each requested instant. An interactive query changes which instants and
groups to display, not how [recording rules](recording-rules.md) count them.

## Request and result

Authorize the requested scope within the verified tenant. Resolve a named
rule or compile an ad hoc expression to an immutable rule generation. Include
filters, grouping keys, lookbacks, coverage policy and reporting convention
in that generation. Accept these additional parameters:

| Field | Meaning |
| --- | --- |
| Time | One instant, or UTC `start`, `end`, `step` with `start <= end` and `step > 0` |
| Source | Committed memory, archive, or archive plus committed live tail |
| As of | A retained read token, or latest for the requested source |

Resolve latest once. Share the [pinned token](snapshot-reader.md) across all
operands, groups and steps, including both lines of the primary chart.
Evaluate `(rule generation, t, pinned read token)` for every
`t = start + n * step <= end`, starting with `n = 0`. Do not round the end
up or silently change the step. An instant is the one-step case.

Return the generation, token, grid and cells keyed by time, metric and group.
Each cell carries a value if known, coverage and a reason for any gap. Include
scope coverage even when no rows match. Distinguish a covered empty cluster
(`expected = 0`, `reporting = 0`) from lost discovery (unknown). Show known
subtotals as partial, with pending and unknown counts where known. Do not
connect points across gaps or keep a departed subject at zero.

## Physical read and cache

1. Expand the scan for lookbacks, initial membership, writer baselines and
   other predecessors. Ask the reader for all required owners, including
   pre-move windows. Serve recent covered selections from committed memory;
   use [published Parquet](parquet-publication.md) for historical inputs.
2. Prune by manifest, tenant, metric, event range and row-group statistics.
   Project required columns and their OTAP relationships. For combined reads
   apply commits after each archived writer position through its pinned live
   position. Never split at the newest archived event time: a later commit
   can replace an older contribution. Apply complete revisions before
   aggregation, not an independent sum of archive and live results.
3. Return explicit coverage gaps for missing inputs. Reject an expired or
   incompatible token; never substitute a newer cut. Releasing a pin after
   the query does not extend the advertised replay horizon.

Use two byte-bounded caches with per-tenant quotas and eviction:

- **Input cache:** key immutable bytes by authorized storage scope, object
  identity and version or digest, and byte range. Include projection and
  schema version for decoded batches. Consult only objects referenced by
  the pinned manifest; a cached path alone is not evidence of visibility.
- **Result cache:** key by tenant and authorization scope, canonical query
  and generation, exact evaluation grid, source and full token including
  live positions. Resolve latest and check access and token retention before
  lookup. Cache complete responses with coverage, not transient failures.
  A correction makes a new key; it must not overwrite the old view. Even
  at an unchanged token, moving `t` can expire a heartbeat.

## Long-range arithmetic

For `up`, deduplicate `(verified tenant, cluster, pod UID, slot)` before
grouping by cluster, namespace or team at `t`. Job counts can overlap. Sum
subject levels **across subjects at one instant**, never across steps. A
coarser grid samples fewer instants and may miss a short outage. Label it as
such, not as an interval average or an availability percentage.

Use recorded aggregates only when their generation, dimensions, coverage,
input revisions and time boundaries preserve the requested operation. Use
base data for misaligned edges or corrected buckets with stale aggregates.
If the needed detail is unavailable, report the gap instead of prorating.

For a monthly error fraction, sum non-overlapping, reset-resolved interval
counts separately and divide once: `sum(errors) / sum(requests)`. Two hours
with `1/2` and `9/98` give `10/100 = 10%`, not the roughly `29.6%` mean of
their percentages. Require matching populations and covered intervals.
A zero denominator is undefined, not a measured zero error rate.

## Admission and scaling

Start with one worker scanning projected batches and reusing a time-ordered
selection across steps. Reserve separate CPU, memory, I/O and concurrency
for [scheduled evaluations](alert-evaluation.md). Limit interactive queues
per tenant. Before admitting a scan, check the range, step count, projected
series count, shard and object fan-out, and estimated bytes against limits.
Use checked arithmetic for `1 + floor((end - start) / step)` and cell counts.

Enforce actual bytes read, intermediate groups and memory, result size and
deadline during execution. On cancellation or overflow, stop workers, release
pins and buffers, and return a typed error naming the exceeded limit. Do not
cache a truncated result or borrow the alert budget. Suggest a narrower
scope, shorter range or coarser step as appropriate.

For parallel execution, partition by disjoint step ranges with the necessary
lookback on each worker; emit only the assigned steps. For a wide population,
partition both sides of the join by subject before reducing disjoint counts.
Pass the same generation and token to all workers. Merge coverage with the
results; a missing partition cannot certify an exact total. A PromQL frontend
or DataFusion plan must preserve these semantics, not define another join.

## Independent acceptance fixtures

Give each fixture its own scripted reader, immutable objects and empty caches.
Compare cells and coverage, not physical scan order.

- **Archive and live tail.** Select `a`, `b`, `c` at second 0 with `a` in
  two jobs. Archive through second 15. Add heartbeats from `a` and `b` at
  20 in memory. With covered inputs and allowed silence `D = 30s`, query
  10 through 50 by 1s. Expected is always 3. At 29, `c` is in grace and 2
  are known up. At `selected_since + D = 30`, reporting is exactly 2. At
  50 the observations at 20 are outside `(t-D,t]`: reporting is 0. Compare
  each step with the in-memory rule at the same cut. Remove discovery
  coverage at 50 and require a gap instead of zero.
- **Late ownership change.** Warm the cache at A with one archived minute:
  blue 12 errors, green 6. At B a live correction moves seven to green.
  Require `5, 13` together, fleet 18. Read A again for `12, 6`; after A
  expires require an expiry error even on a cache hit.
- **Isolation.** With one interactive slot, pause a scan at its memory cap.
  Run a scheduled `up` tick using its reservation. Request another scan
  with the queue full and require an admission error. Exceed the first
  scan's cap and verify cancellation releases its pin and slot.
