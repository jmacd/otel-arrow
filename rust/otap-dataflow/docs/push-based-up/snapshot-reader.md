# Snapshot reader and memory recovery

The proposed reader serves [rules](recording-rules.md), alerts and dashboards
from the same committed OTAP inputs. It answers **what was true at event
time `t`, given these commits?** Changing `t` can age out a heartbeat without
a write. Changing the read token can revise an old answer without advancing
`t`.

## Pin once, then select

```text
pin(verified tenant, selectors, time bounds, source) -> token T
read(selection, t | (start,end], T) -> OTAP rows, context, coverage, T
release(T)
```

Plan all operands, lookbacks and range steps before pinning. A selection
names a metric descriptor, typed attribute matchers and required fields.
Reject a different tenant or a selection outside the pin. Resolve "latest"
once; pass the same immutable token to every worker, retry and join branch.

| Token field | Meaning |
| --- | --- |
| Scope | Tenant, planned inputs, time bounds and immutable [layout history](shard-placement.md) with expected owners and generations by period. |
| `P[w,i]` | Last included commit per writer `w` and incarnation `i` of each input projection. Record a missing source explicitly. Positions are comparable only within one such stream. |
| Archive base, when used | [Manifest](parquet-publication.md) identity and version `M`, resolving archived positions `H[w,i]`. Archive-only reads use `P = H`. |

`P` is a vector of independently committed prefixes, not a global clock,
event-time watermark or proof of coverage. Include unchanged writers. Pin
each writer once even when it serves several selectors. A read lease protects
the selected views; releasing it does not acknowledge a delivery.

Check dependencies in the pinned prefixes before serving rows. For a roster
sequence split across owners, require the complete declared set of parts.
Across a move, compare the old owner's handoff version to the successor's
applied version. Withhold an incomplete change and mark the affected scope
and windows unknown. A later commit can repair a new read, not the pinned
one. This check also applies to recovered memory and archive-only reads.

Return coverage per required source, scope and interval from evidence
visible at `P`. Distinguish sealed empty, observed zero, unsealed and explicit
gaps. The rule needs both discovery and reporting coverage to infer a missed
deadline. A missing owner or interrupted watch cannot prove an SDK is down.
Waiting for a new seal requires a **new** token.

## Live memory is the normal path

Subscribe to committed [integrator](metrics-integrator.md) and rule batches.
Index by tenant, stream, series and event time. Stage a whole commit against
its predecessor, including coverage, then swap the immutable index root and
position together. A pin holds references to those roots. A reader sees both
sides of a relabel or neither. No object-store request is needed on a tick.

Retain active rule lookbacks plus the open correction horizon, including
subject contributions, writer epochs and the predecessor state at the left
edge. Preserve continuous selection start across job or team changes so a
restart does not restart the grace period. A subject selected long ago may
still be present even when the current window has no roster events.

## One interpretation on every path

1. Resolve [ownership](shard-placement.md) by original window, including
   both periods across a move. Select whole commits through `P`. Verify
   continuity from the retained baseline; a retry with the same position
   and digest is a no-op. A conflicting retry is an error.
2. Reconstruct OTAP relationships within group, payload role and `_part_id`.
   Match each child to its parent before filtering on attributes. Preserve
   points without optional children and never multiply a point by its
   children. Reject broken references.
3. For each tenant, writer identity, scope, descriptor, typed attributes,
   `__spatial` and original start/end nanoseconds, choose the greatest
   visible `__temporal` full revision. Reject conflicting equal revisions.
   Resolve result cells by rule, generation, output series and boundary.
   Honor withdrawals and no-value flags before filtering resolved values;
   never resurrect an older value or collapse two equal-valued writers.
4. At `t` return events or window ends at `t` and the last applicable roster
   transition at or before `t` while covered. A close applies immediately.
   For `(start,end]` return events and aligned window ends strictly after
   `start` through `end`. Supply opening levels and same-epoch baselines
   as context, not extra observations. Keep observation times so the rule
   can test freshness; the reader neither interpolates nor fills zeros.

## Parquet boot and archive/live reconciliation

For history, open each payload table at the version named by `M`. Read only
its exact manifest members with the table's logical column mappings. Prune
files by scope and time, then apply exact tenant, membership and nanosecond
predicates. Include earlier context even if its file predates the range.

Boot restores the reader's working set, not private integrator state.
For a cold start or a combined read:

1. Pin `M` and resolve `H`. At each live writer, atomically check retention,
   reserve replay **after** `H[w,i]` and capture target `P[w,i]` before
   loading files. This closes the scan/subscription race. Require the
   same projection and compatible placement history, with `H <= P` in
   each shared stream. Keep retired periods; start a new incarnation only
   from a verified baseline and handoff, never the old commit number.
2. Restore the needed prefix into a private index. Start from a retained
   inventory or checkpoint and replay through `H`, including descriptions,
   liveness observations, open levels, revisions, coverage and baselines.
   If an opening state is missing, fetch earlier history or report the gap.
3. Apply `(H[w,i], P[w,i]]` in commit order per stream. Skip verified
   overlap, stop at a hole and request replay. Never split on the largest
   archived timestamp: a new commit can replace an archived minute. Merge
   revisions before projecting away subjects or summing teams.
4. On boot, expose restored roots and positions together, then continue
   following the stream after `P`. Until caught up, mark affected inputs
   incomplete. A combined query stops at `P` even if newer commits arrive.

## Limits and failures

Budget retained bytes, pins and lease duration per tenant. Cap lookback,
fan-out, replay backlog, scan bytes, rows and elapsed work. Reserve memory
and concurrency for scheduled evaluations separately from dashboard scans.
On overflow cancel the read, release leases and return a limit error, not
a truncated count. Track replay lag, missing intervals and pin expiry.

Incomplete evidence returns scoped gaps with known data; a sealed rule
cannot finalize it. Fail a broken reference or incompatible generation.
Retry a transient storage failure at the same pin. If required versions,
live history or the lease have expired, report expiry. Do not silently
switch tokens. A live-only pin is replayable only while its exact prefixes
can be recovered.

## Deterministic reader fixture

Use the [shared examples](README.md#shared-examples), an in-memory commit
feed and a local archive. Drive commits and evaluation times explicitly.

- Hold `P` fixed and read at seconds 29, 30 and 50. The rule sees `c` go
  from pending to zero; the observations at 20 leave `(20,50]` exactly at
  50. Boot with a range starting after roster selection and reproduce all
  three subjects. Remove discovery coverage and expect an unknown total.
- Load [`M90`](parquet-publication.md#deterministic-publication-fixture)
  with `H[d,2]=41`. Pin before and after applying commit `42` twice.
  At the same minute the pair changes atomically from 12/6 to 5/13; both
  sum to 18. Read the old pin again. Boot from `M91` and compare rows and
  coverage to the combined and memory-only reads at `P[d,2]=42`.
- Withhold `42` but offer its successor. No complete read can cross the
  hole. Restore `42` and replay, then expire the old pin and require an
  explicit error rather than the corrected result.
