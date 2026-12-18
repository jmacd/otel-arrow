# Metrics integrator: design and implementation worklist

The proposed `processor:metrics_integrator` records selected metrics at
aligned event-time boundaries. A local scrape, a historical read and a
regional follower read the same committed evaluations. A reader chooses
delta or cumulative output without changing the rule or resetting another
reader. This is a design worklist, not an inventory of shipped components.

```text
StatsD / DogStatsD --UDP--> receiver:statsd --10 s OTAP cells--> edge A
    A: 1 min rules ---- committed snapshot ---- HTTP GET /metrics
                   \--- committed changes ----- OTAP ----> region B
    B: 5 min rules ---- committed snapshot ---- HTTP GET /metrics
```

**Why "integrator"?** Adding successive deltas is discrete integration;
differencing cumulative observations within an epoch recovers deltas. For
aligned sums, the useful DSP analogy is a first-order cascaded integrator-comb
(CIC) decimator: integrate at the input rate, sample on the coarser grid,
then difference successive sampled totals. Summing a pane and resetting is
the equivalent *integrate-and-dump* operation. An edge and a region can apply
these operations in succession. A gauge instead behaves like sample-and-hold
within its lookback. Unaligned interval splitting estimates the timing of
events; it is a separate policy, not a property of the CIC filter.

Proposed node URN: `urn:otel:processor:metrics_integrator`. Primary telemetry
metric set: `processor.metrics_integrator`.

## Design decisions

1. **StatsD ingress:** UDP only. Parse at receipt into native OTAP Arrow
   metrics and aggregate per sender and series on a UTC grid (default 10 s).
   Bind integrator rule periods to whole receiver cells on that grid.
2. **StatsD egress:** ship `exporter:statsd` and the plain StatsD and
   DogStatsD v1.1 encode-only codecs after F1. Round trips preserve metric
   meaning; ingress does not promise to retain the original wire bytes.
3. **Window boundaries:** sample gauges at the boundary. Prorate straddling
   sums and histogram buckets by overlap, using reproducible stochastic
   rounding for counts. Totals are conserved; time attribution is estimated.
   Strict rules may reject a straddle. Keep the original units.
4. **Metric identity and temporality:** designate the writer by entity and
   configured resource or scope attributes. Accept mixed input temporality;
   each reader chooses its own output temporality.
5. **Commit scope:** one sequence per instance incarnation survives rule
   edits. Each changed rule group publishes its own generation and seal
   under that head; one bookmark protects the oldest required input.
6. **Regional input:** use ordinary OTAP points. Reconcile writer identity
   and point revisions before aggregation. Gaps concern observed series;
   whole-publication delivery is a separate, optional contract.
7. **Component name:** use **metrics integrator** for the operator and its
   documentation. The architecture below describes the proposed component.
8. **Gaps and closure:** the integrator owns per-contributor reset validation,
   inactivity timeouts and aggregate uncertainty. The Prometheus receiver
   forwards start evidence statelessly. A received `END_OF_SERIES` explains
   later silence; a timeout records missing coverage. See the [RFC][gaps].

## Design map

Each contract has one owner. The original work-item IDs below still identify
the same deliverables; a chapter may cover several related items.

| Work items | Design | What it owns |
| --- | --- | --- |
| A1 | [Identity and coordinates](metrics-integrator/identity.md) | Writer entities, contributors, rule generations, cells and progress positions. |
| A2 | [Windows and finality](metrics-integrator/windows.md) | Boundaries, split arithmetic, late input and durable seal decisions. |
| A3, F3, G4 | [Reference fixtures](metrics-integrator/fixtures.md) | Independent expected results shared by all implementations and demos. |
| B1-B3 | [Retention](metrics-integrator/retention.md) | Quiver bookmarks, deletion gates, old-segment and crash fixtures. |
| C1-C2, E3 | [Contributor resolution](metrics-integrator/resolution.md) | One ledger for epochs, baselines, resets, relative changes and source staleness. |
| C2-C4, E6a | [Accumulator contracts](metrics-integrator/accumulators.md) | Partial state, spatial and temporal merge, replacement and rebuild. |
| C5 | [State limits](metrics-integrator/limits.md) | Admission, eviction and retaining enough state for exact recovery. |
| D1 | [Instance runtime](metrics-integrator/runtime.md) | Single writer, two stores, durable admission and working-space reserves. |
| D2-D3 | [Commit and recovery](metrics-integrator/commits.md) | One instance head, public results and private recovery state. |
| D4 | [Readers](metrics-integrator/readers.md) | As-of snapshots, history, durable follow cursors and temporality. |
| E1 | [StatsD ingress and egress](metrics-integrator/statsd.md) | UDP ingestion into aligned Arrow metrics; paired exporter after F1. |
| E2 | [HTTP pull](metrics-integrator/http-pull.md) | Read-only codec-aware serving, including Prometheus and OpenMetrics. |
| E4-E5 | [Publishing to another stage](metrics-integrator/publication.md) | Regional OTAP input, point revisions and optional whole-publication delivery. |
| E6, E6a-E6d | [Query-defined rules](metrics-integrator/queries.md) | One typed plan, OPL, PromQL/KQL semantics and verification boundaries. |
| G1, G3-G4 | [Series attribution](metrics-integrator/series-attribution.md) | Weighted original-series samples and valid subset estimates. |
| G2-G4 | [Trace links](metrics-integrator/trace-links.md) | Independent bounded selection of genuine trace-linked exemplars. |
| F1-F2 | [Local and regional examples](metrics-integrator/examples.md) | Runnable topologies and operator procedures at a known commit. |
| F3 | [Operations](metrics-integrator/operations.md) | Capacity, fault injection, progress diagnostics and recovery actions. |

## Delivery order

- [ ] **Define the rule and its oracle (A).** Start with a fixed service
  counter. Bind writer identity and window policy before dropping dimensions.
  Drive development with timestamped inputs and recorded seal decisions.
- [ ] **Protect replayable input (B), independently of metrics.** Reopen a
  store under expiry and pressure; a pinned segment must still be readable.
- [ ] **Record and recover sums (C1-C2, C5, D).** Keep one contributor ledger
  and one commit stream per instance. Prove a checkpoint can complete under
  pressure and readers see either side of a commit, never part of it.
  The [packed-file retention fixture](metrics-integrator/fixtures.md#how-much-space-does-a-pinned-cut-retain)
  separates bytes held by a reader from unused patches in a still-live file.
- [ ] **Ship F1 (E1 ingress, E2).** Parse UDP StatsD into Arrow at receipt;
  start with counters. Scrape 7 twice and again after restart. Run the same
  fixture with a fixed rule and then an OPL aggregate as the first query
  milestone. The [counter output codecs](metrics-integrator/statsd.md#counter-output-codecs)
  have a loopback fixture for both dialects: a fresh receiver sees the same
  increments and tags at its own receipt time. The [UDP relay](../configs/statsd-relay.yaml)
  sends whole counter lines and acknowledges local transmission.
  [Named gauge input](metrics-integrator/statsd.md#named-gauge-input) handles
  absolute and relative observations. The [gauge output fixture](metrics-integrator/statsd.md#absolute-gauge-output)
  delivers a negative absolute level to a receiver with a different base
  and refuses a one-byte-short packet before sending any prefix.
- [ ] **Ship F2 (E4).** Feed edge OTAP points to the same integrator on a
  coarser grid. Compare direct and staged results at the same input cut,
  including a lost ACK, a late revision and a gap versus an explicit series end.
  The [regional fixture](metrics-integrator/fixtures.md#region-retry) covers
  the registered five-minute rule's storage and fold using real edge reader
  projections. The [push walkthrough](metrics-integrator/examples.md#f2-did-retrying-a-minute-count-it-twice)
  connects each edge to the OTAP receiver. The loopback fixture drops an
  exporter ACK before the edge cursor is durable and repeats the point after restart.
  The [offline reader runbook](metrics-integrator/operations.md#manage-an-edge-push-reader)
  covers registration at a retained cut, forward resync and retirement.
  The lifecycle fixture reuses a retired name and rejects its old ACK.
- [x] **Preserve source evidence (E3).** The Prometheus scraper forwards
  reported `_created` times and leaves unreported starts absent. Its
  loopback fixture covers mixed starts, a falling counter and disappearing
  series in both whole and chunked scrapes.
- [ ] **Resolve and publish gaps (C1-C2, D2-D4).** Before grouping, validate
  counter epochs in event time. The [embedded resolver][resolver] recovers
  baselines, intervals and gaps at a retained journal cut; the existing
  edge and regional rules still consume deltas. The clocked journal reproduces
  per-series receipt-time expiry and returns at the same input cut.
  [Embedded marker readers][marker-readers] share a non-consuming pull view
  and a retryable batch per timeout decision. The [embedded service
  subtotal][service-total] retains a timed-out writer's contribution
  and reports uncertainty where the gap affects the result. A direct
  cumulative accumulator must pass the same [fixture][timeout-fixture]
  within the same state limits. The [embedded service head][service-head]
  durably publishes the subtotal and its coverage together. Its [Arrow
  reader](metrics-integrator/readers.md#reading-committed-service-coverage)
  preserves them at one commit. An embedded [live loopback route][coverage-route]
  serves that cut as Arrow IPC and refuses ordinary metric encodings.
  The [configured service pipeline][service-pipeline] now recovers this
  publisher and binds the route by reader name. Durable push delivery for
  service coverage remains open. Defer resource-wide
  `up` propagation and wire assignments for the proposed flags.
- [x] **Publish durable output-epoch rollover for strict service counters
  (D2-D3, F3).** The optional maximum epoch age selects an actual cutoff.
  The WAL records the handoff and the atomic head preserves the old
  result and identifies the next start. The [rollover fixture][timeout-fixture]
  covers queued handoffs, failed publication, restart and a continuing
  writer contributing only its new change.
- [x] **Reclaim a quiescent strict service rollover (C5, F3).** The
  [offline release][reclaim] requires the owner to confirm completion of
  old correction, replay and retry obligations. It saves continuing
  predecessors before advancing the bookmark and freeing inactive slots.
  The [recovery cases][timeout-fixture] cover slot reuse, a returning
  writer, interrupted staging and a lagging pin.
- [x] **Reclaim automatically at strict service timer rollovers (C5, F3).**
  The [lateness allowance][auto-release] closes acceptance once. The same
  durable commit saves continuing baselines, early next-epoch observations
  and their gaps. Recovery finishes a pending handoff before taking input.
  An oversized checkpoint leaves the earlier replay pin in place.
- [ ] **Extend release to other delivery contracts.** Require explicit
  progress from any future correction or push reader that still needs raw
  history. The current automatic path serves full, immutable pull results.
- [ ] **Extend by capability.** Add gauge and ordinary histogram recording
  rules and broader [recording-rule front ends][rfc]. Negotiate progressive
  refinement, gauge histograms and both sampling modes separately.
  An ad hoc query service, multi-core routing and Parquet export are outside
  the first delivery.

[rfc]: ../rfcs/0000-query-defined-metric-rules.md
[gaps]: ../rfcs/0000-metrics-integrator.md#gaps-and-start-time
[timeout-fixture]: metrics-integrator/fixtures.md#contributor-timeout-and-output-epoch
[reclaim]: metrics-integrator/operations.md#reclaim-a-closed-service-epoch
[auto-release]: metrics-integrator/commits.md#automatic-release-at-the-acceptance-cutoff
[resolver]: metrics-integrator/resolution.md#embedded-cumulative-counter-resolver
[marker-readers]: metrics-integrator/readers.md#embedded-timeout-markers
[service-total]: metrics-integrator/accumulators.md#embedded-service-counter-totals
[service-head]: metrics-integrator/commits.md#embedded-service-counter-publication
[coverage-route]: metrics-integrator/http-pull.md#live-service-coverage-over-arrow-ipc
[service-pipeline]: metrics-integrator/examples.md#run-the-strict-service-pipeline
