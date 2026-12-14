# Shard placement requirements for rule inputs

Reuse the [sharded ingestion design][rfc]. Its initial input key is verified
tenant and metric name. It is normal for roster, uptime and request counts
for one pod to land on different shards. Their join belongs to the evaluator.

## Ownership contract

Resolve input ownership by the original event-time window and placement
history. A move changes who owns subsequent windows. An admissible correction
to an older window still targets that window's logical owner. Preserve the
writer predecessor or baseline needed at cutover so moving a shard does not
look like a process restart.

Expose enough placement history and per-owner progress for a reader to find
every required input for its selection, including across a move. A missing
shard makes coverage incomplete; a healthy empty shard can explicitly report
coverage. Physical replicas do not contribute additional expected subjects.

## Acceptance

Move the roster shard at a window boundary while uptime stays in place. Retry
a pre-move correction after the move. A query spanning the boundary sees the
old window revised once and the new one owned once. Making either required
owner unavailable must not turn a partial roster into a complete cluster count.

[rfc]: https://github.com/open-telemetry/otel-arrow/pull/5088
