# Alert evaluator

**Proposal:** evaluate a predicate on [recording-rule](recording-rules.md)
results, then decide whether to notify. Keep the evidence that justified each
decision even if a later read changes the answer for the same minute.

## Decision contract

An immutable alert generation specifies the metric rule generation, predicate,
identity labels, routing labels, coverage policy, schedule and hold duration
`for`. Key state by verified tenant, alert rule ID, generation and canonical
identity labels. A new generation starts with no pending time. Retire the old
generation explicitly; a configuration change is not evidence of recovery.

1. Pin a [snapshot](snapshot-reader.md) for the tenant. Call the shared
   evaluator with `(rule generation, evaluation time t, pinned read token)`.
   It returns cells with group or subject keys, values or absence reasons,
   and explicit coverage. Use the same token for every operand and route.
2. Match cells to identities, including previously active identities. Record
   `true`, `false`, `ended` or `unknown` per identity. A covered end of
   selection is `ended`; an omitted row alone does not prove an end. Reject
   ambiguous mappings rather than choosing one row.
3. Persist the key, `t`, token, operand values, coverage and reasons, verdict,
   route, prior and resulting state. A read failure records an unknown
   outcome with the failure reason, not a successful empty evaluation.

By default require covered inputs. For example, `sum(up) < expected` requires
both counts to be exact. An opt-in policy may act on available data when it
proves the predicate: ten distinct, confirmed failures suffice for `>= 10`
even if another shard is missing. Nine do not prove `false`. Preserve the
partial coverage in the decision. Missing routing metadata uses a configured
fallback route, not a different alert identity.

## Scheduling and transitions

Schedule UTC boundaries `t = origin + n * period` on a timer, optionally
waiting a fixed ingestion delay before reading. The delay does not move `t`.
Read committed memory on every normal tick, even without a new commit. Use
one fenced owner per rule generation and serialize decisions in boundary
order. Reject stale owner writes and results from an older input cut.

Reserve worker slots, queue space and memory for scheduled rules apart from
[interactive scans](dashboard-queries.md). Limit catch-up work and per-tick
runtime. Mark unprocessed boundaries as gaps, report scheduler
lag and resume at the next due boundary. Never count a gap as a run of true
evaluations. A missed deadline is not a missing SDK.

| Verdict | Inactive or pending | Firing |
| --- | --- | --- |
| True | Start or continue pending; fire when `t - pending_since >= for` | Keep the incident open |
| False | Clear pending | Resolve once |
| Ended | Drop state | Close once with reason `selection_ended` |
| Unknown or gap | Break the pending run | Hold open, flag uncertainty, do not resolve |

Use the first true boundary as `pending_since`; `for = 0` fires immediately.
Only a new firing starts a new incident. A pending SDK in its initial grace
period is not a pending alert: there is no confirmed failure yet.

## Corrected history versus delivered notifications

Index retained windows by input dependency. For an accepted change, include
every affected lookback and both old and new groups. Coalesce overlapping
corrections and reevaluate those boundaries at one newer token. Replay from
the last valid checkpoint before the change through the current boundary:
even unchanged later verdicts can gain or lose pending time. Store revised
decisions alongside the originals. If required history is unavailable, mark
the affected span unknown; do not infer continuous failure across it.

Do not send notifications while replaying. Reconcile once at the current
boundary against the actual open incidents. Open a newly eligible incident;
close an open one only on a current `false` or `ended`. If it is still true
but replay shortened its pending run, keep the open incident. A route-only
change updates the destination for future messages on that incident. A
historical query at an older token never changes live state.

Atomically commit decisions, the state checkpoint and notification intents
to a durable store, conditional on the previous checkpoint version. Allocate
a persistent incident sequence per identity on opening. Key the outbox by
identity, incident sequence and transition, not by input token. Deliver in
incident order, record acknowledgements and retry unacknowledged intents
with the same key. A crash after send but before acknowledgement requires
receiver deduplication for exactly-once effects. Never retract a delivery.

## Restart

Restore the generation, last boundary and input positions, pending starts,
open incidents, sequence numbers and outbox. Rebuild the reader's working
set from committed Parquet and subsequent live commits, including membership
predecessors and lookbacks. Treat unrestored inputs as unknown. Replay
recoverable missed ticks in order within the catch-up budget, mark the rest
as gaps and reconcile only at the current boundary. Do not start the hold
clock at process startup or issue pages for expired outages.

## Independent acceptance fixtures

Run the [shared examples](README.md#shared-examples) with a virtual clock,
scripted reader and idempotent notification sink. Start each with empty state.

- **Silent slot and restart.** Select `a`, `b`, `c` at second 0, with `a` in
  two jobs. Count distinct `(verified tenant, cluster, pod UID, slot)` keys.
  With allowed silence `D = 30s`, only `a` and `b` report at 20. Coverage
  holds. At 20, `c` is in grace. At `selected_since + D = 30`, with no new
  SDK input, the levels are `1, 1, 0`: reporting 2 of 3. Check
  `sum(up) < expected` every 10s with `for = 20s`. Checkpoint at 40 and
  restart. At 50 the observations at 20 fall outside `(t-D,t]`; reporting
  is zero. Fire once at 50, even if the sink loses its first acknowledgement.
  Lose discovery coverage at 60: hold the incident as unknown.
- **Corrected minute.** With `errors >= 10` per team and no hold, token A
  gives blue 12 (fire), green 6 (inactive). At B, seven errors move: blue 5,
  green 13, still 18 total. If this is the current minute, resolve blue and
  fire green once; replay B without another delivery. If a later minute
  still has blue at 12, correcting the old minute does not resolve blue.
  For a separate `errors >= 5` rule keyed by subject `p`, the count stays
  seven. Keep its incident ID and change only the route from blue to green.
