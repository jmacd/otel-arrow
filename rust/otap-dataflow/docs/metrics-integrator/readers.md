# Reading snapshots, history and committed changes

[Worklist](../metrics-integrator-worklist.md) | Work item: D4

The reader, not the rule, selects output temporality. A cumulative pull and a
delta follower can run **simultaneously** on the same commits. Both read the
[public catalog](commits.md) without consuming input, driving the evaluator
or resetting a window. An as-of token identifies an instance, writer,
incarnation and `P`; it survives a rule edit, but not a change of incarnation.
Each returned group carries its own generation, sealed boundary and coverage.

For the [embedded fixed counter](commits.md#local-minute-checkpoints),
`checkpoint_at(P)` selects one of the two retained commits in the open
incarnation. `point(service, temporality)` returns the interval and count
for that commit. An observed zero is a point; a missing delta is `None`.
`snapshot(None, temporality)` selects the latest commit and returns an owned
native OTAP projection. Pass its `CounterCommit` token back to
`snapshot(Some(token), temporality)` to read that same cut in either
temporality, including after reopening the instance. A future sequence or
genesis returns no snapshot; an expired sequence or another incarnation
returns an error.

Nonempty projections contain one monotonic integer Sum named `requests`,
unit `1`, in the `metrics_integrator` instrumentation scope. On a final
reader each point has only the string `service` attribute. Delta uses the
minute start; cumulative uses the output epoch start. Both end at the
selected seal. A seal with no points still returns its token and boundary,
with an empty metrics payload. Tokens and raw journal positions are not
metric labels. The owned tables can be encoded after the writer advances or
closes without pinning a journal segment.

For a downstream integrator, set `intermediate: true` in the route's `source`
or call `lease.intermediate_snapshot(temporality)`. Each point also carries
`__spatial` (string) and `__temporal` (int64). Choose a unique processor
`spatial_id` before its first stamped publication, or let the writer assign
a UUID. The writer persists both attributes when publishing, even if no
reader is connected. Retrying a retained cut after restart returns the
same values. The demo's `/snapshot/forward` offers this delta projection
as OTLP protobuf; the text scrape and existing protobuf routes stay final.
Use a codec that preserves typed point attributes for intermediate output.
A latest-only GET does not install a follower or reserve history.

An embedder can call `bind_reader(max_leases)` and give the returned
`CounterReader` to a route instead of sharing the writer. `try_pin(None)`
selects the latest confirmed commit once; `try_pin(Some(token))` selects
that retained commit. All routes and handle clones for one writer share
the same nonzero lease limit. At the limit the call returns `ReadLimit`
without queuing. Hold the lease through the response and drop it on
completion, error or cancellation.

For direct Arrow access, `lease.service_ranges()` iterates the selected
cut's public batches in service order. A null delta means no observation
in that minute; an observed zero is a valid zero. The batches own their
buffers and need neither the writer lock nor a fresh filesystem lookup.

An acquired lease still projects its original commit after history eviction
or writer shutdown. While the next head is staged, new reads select the
previous head. An unresolved publication fences new pins. Once the head is
durable it is readable even if raw bookmark reconciliation fails. Closing
the writer revokes its handles; reopening requires binding a new handle.
The cap limits pinned checkpoints per writer, not response buffers or
request duration. The [embedded HTTP handler](http-pull.md#embedded-response-handler)
holds this lease in the encoded body and checks a per-response byte limit.
The [loopback listener](http-pull.md#loopback-listener) holds it through
the socket write and releases it on completion, disconnect or deadline.

## Reading committed service coverage

For the [strict service publisher][service-head], select the latest or a
retained token with `snapshot(at)`, then borrow `service_rows()` from that
commit. Cloning the Arrow batch shares its immutable buffers. It still
describes the selected cut after eviction, writer shutdown or restart.
No reader replays inputs or rebuilds the service map.

The public schema metadata carries `metrics_integrator.service_rows.version`
(`1`), `incarnation`, `commit_sequence`, `metric_name`, `unit`,
`start_time_unix_nano` and `time_unix_nano`; numeric coordinates are
decimal strings. The sorted rows contain `service`, nullable `int_value`
and `double_value`, `uncertain` and `unallocated_intervals`. Both numeric
columns null means no measured number; a valid zero is a measurement.
For example, `double_value=123` with `uncertain=true` is a valued,
incomplete subtotal. Preserve both fields. This is a typed Arrow read,
not an OTLP encoding or a new flag assignment.

On the closing cut of a rolling output epoch, optional schema metadata
`next_start_time_unix_nano` equals `time_unix_nano`. Read this cut using
its original `start_time_unix_nano`. The following commit uses the
announced boundary as its start; never difference cumulative values
across that change. Reader pins and GETs do not trigger the handoff.

For a running writer, `publisher.bind_reader(max_leases)` returns a
read-only handle. `try_pin(None)` or `try_pin(Some(token))` selects a
single cut under the shared slot limit. A lease exposes `service_rows()`
and a size-limited `ipc_stream(max_bytes)`, independently of subsequent
commits or writer shutdown. The [live Arrow route][coverage-route] holds
the lease until the transport releases the response.

[service-head]: commits.md#embedded-service-counter-publication
[coverage-route]: http-pull.md#live-service-coverage-over-arrow-ipc

## Embedded timeout markers

The writer calls `InputJournal::evaluate_counter_timeouts(cut, name, unit)`
once at a retained, receipt-clocked input cut. The resulting immutable view
contains inferred `UNCERTAIN | NO_RECORDED_VALUE` transitions, each with
its full contributor identity and **no numeric value**. The deadline and
detection time are receipt-clock evidence, not sampled counter timestamps.
This view can outlive the writer. Reading it never scans or flushes the WAL.

- **Pull:** `visible(visibility_nanos)` shows each still-missing contributor
  from detection until the visibility duration elapses. For example, a
  deadline of 110 detected at 115 with visibility 5 remains visible at
  119 and expires at 120. A valued return supersedes the marker in later
  views. Two readers at the same cut see the same markers. Idle cutoffs
  advance the live view's clock; a GET does not.
- **Push:** `next_batch(saved_cursor)` selects the oldest unacknowledged
  decision; `None` starts at genesis. All contributors that expired at the
  same decision form one batch. Persist `batch.cursor()` for that store
  and destination only after **all** markers are acknowledged. A lost ACK
  retries the same payload after replay, even after visibility expires or
  a contributor returns. If a late receipt both detects the timeout and
  rearms the contributor, push still owes the transition.

The cursor names an input decision in one incarnation and metric selector,
not a published commit. The embedder owns durable ACK storage. This
projection reserves no OTLP flag bits and does not change the registered
HTTP routes or edge push feed.

## Pin for a read, register for delivery

- **Snapshot/range.** Resolve `latest` once, acquire a bounded lease on that
  immutable public view under the writer, then read the latest sealed values
  or a range of event-time window ends as of `P`. Return the token, relevant
  seals, per-series gaps and epochs. Delta uses recorded interval contributions;
  cumulative uses recorded starts, closures and a cumulative base retained
  at the history floor. Evicting old deltas does not reset a continuing epoch.
  A no-data marker denotes absence, not zero. Keep earlier views unchanged
  when a capable reader opts into [refinements](publication.md).
- **HTTP pull.** A [GET](http-pull.md) pins that one `P` across lookup,
  encoding and response; a concurrent commit cannot change its final rows.
  Release on completion, cancellation or deadline. Refuse an over-budget
  response rather than truncate it. Neither a GET nor a range read registers
  a durable follower, advances a cursor, flushes or seals.
- **Optional whole-publication follow after `P`.** Atomically check retention
  and install a named durable cursor at `P`. To follow history without a race,
  register the cursor **while acquiring** the as-of token and read lease.
  Notifications wake the reader; commit positions determine what to send.
  Deliver `P+1` onward, including empty seal/progress commits on capable
  links. One cursor per reader, across all groups, tracks the highest
  contiguous commit meeting that destination's ACK contract. Persist it
  only after the whole projected commit qualifies; retry the same position
  on a lost ACK or restart. One reader's ACK cannot acknowledge another's.

Use the [same registry primitive](retention.md) for monotonic cursor updates,
reattachment and explicit retirement. The cursor pins public work **strictly
after** its position (and the bases it depends on), not the raw segment at
`K`. A read lease pins a particular public view only for the request. Neither
is a [Quiver subscriber][registry]: activation enrolls available segments,
not commits after an as-of cut; delivery bitmaps cannot ACK a whole commit.

## Edge push delivery

The one-minute edge rule supports one named push port. At publication or
restart it selects the oldest unread sealed delta and emits ordinary OTAP
points. The port sends at most one batch at a time. Its correlation data
is local to the pipeline; the region sees the original point timestamps,
`__spatial` and `__temporal`. A GET can pin either retained cut without
affecting delivery or waiting for the exporter.

The edge records the reader name and consumed position in the same atomic
head as the retained cuts. A channel send leaves the position unchanged.
An exporter ACK advances it; a sealed delta with no points advances
locally without emitting a zero. The [regional configuration][regional]
uses `wait_for_result: true` so an OTAP success follows raw admission.
On a lost ACK, reopen the same edge: repeating the point has no second
numeric effect at the region.

A full output or transient NACK schedules a retry. A permanent NACK,
closed output or missing completion at the ACK deadline stops the writer
with its cursor retained. Fix the destination and restart. With two
unconsumed windows, the edge pauses intake and publication before it can
evict an owed delta; local scrapes still serve the last published cut.
UDP delivery during a pause is not guaranteed. First registration from
pipeline configuration starts at commit one and requires its history.
On a mature edge, [register offline at an agreed retained cut][lifecycle]
to send only the following windows. The same tool can resync or retire
the named reader. Dropping or changing an active name in configuration
fails startup; a retired name stays retired until explicitly registered.
Back up the stopped store before enabling push if you need to downgrade.

[regional]: ../../configs/otap-regional-integrator.yaml
[lifecycle]: operations.md#manage-an-edge-push-reader

## Limits, gaps and acknowledgement

Keep the configured recent commit history plus pinned public objects. Bound
history, number and bytes of active leases, response sizes, follower count,
lag and outstanding attempts. Budget for retained bounded commits **and** the
next commit's working space. At a durable follower's lag/space limit, pause
publication and backpressure admission; continue ACKs, catch-up and eligible
retained reads. A disconnect or expired worker lease drops temporary resources,
not its durable cursor. Only explicit retirement can abandon undelivered
work. For an expired token/range report a gap with requested and earliest
available position/window and current head. Never silently shorten the range,
advance to latest, or resnapshot on the caller's behalf.

For the optional whole-publication feed the ACK proves [durable contiguous
acceptance](publication.md); a transport ACK does not. For an ordinary push
peer, advance on the **exporter pipeline ACK** for all emitted data:
at-least-once, cumulative recommended, delta allowed with a possible-duplicate
delivery counter per retried commit. An empty seal or an intentionally
withheld refinement can advance locally in order after the projection
decision; never invent a zero or wait for an ACK to a point not sent. A
failed send is not an empty projection.

## Acceptance

In one epoch, commits 20 and 21 contain deltas 3 and 4. Pin `P=21` and
register follower X there. Two pulls at 21 return 7 even after 22 publishes
delta 2; X follows with 2. Y at 20 independently receives 4 then 2. Restart
before X's ACK is durable: X retries 22, Y does not rewind. Hold a slow GET
across the update and cancel it: its public lease releases without moving
either cursor. A disconnected X at its limit stalls publication, not
catch-up; after retirement and expiry a request for 20 is a gap, not 9.

[registry]: ../../crates/quiver/src/subscriber/registry.rs
