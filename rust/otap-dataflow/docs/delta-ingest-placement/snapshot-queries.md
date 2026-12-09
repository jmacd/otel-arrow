# Reading a cluster snapshot and recording an error ratio

[Placement RFC] | [Worklist], H1-H2 | [Publication] | [Operations]

One question has two parts: *which rows were visible*, and *did every
expected input shard publish through this window*? A manifest snapshot
answers the first; evidence in that same snapshot must answer the second.
This is a proposed reader contract. Its first client can use recorded
publications and a local Delta store without a running ingestor or Assigner.

## H1: Pin the manifest, not the publishers

The read token is `(manifest table identity, Delta version)`. A version
number alone is ambiguous if a table is replaced at the same path. A caller
may ask the coordinator to choose the latest manifest **once**. Every scan,
join branch and worker gets the resulting token. Retrying an explicit token
never means choosing another one.

Build a read plan for the authorized tenant, metric selectors, rule grid and
event-time range, including any predecessor needed for a counter baseline:

1. At the pinned manifest, resolve the **expected input name shards** and
   source generations for each selector and period. The manifest must contain
   the effective layout history or name its immutable version. Intersect the
   requested boundaries with those periods to find the logical output
   destinations. For a move *after* 12:05, the minute ending at 12:05
   still uses the old period, including its late revisions. Neither today's
   peer map nor the set of shards that happened to publish is this inventory.
2. For each required shard and period, resolve the published source cut
   `(integrator writer, incarnation, commit)` and its rule generation,
   event-time seals and explicit gaps. Keep a vector of cuts; commits from
   different writers are not comparable. A seal certifies only its declared
   coverage at that cut. All groups it covers must already be visible.
   Neither the largest commit number nor the last nonempty file proves that
   an intervening window is complete.
3. For each selected publication group, enumerate **all** required payload
   table identities, their individual Delta versions, exact member files
   (or a group key carried on each row of a shared file), payload roles and
   join namespaces. A seal-only entry can name no files. Carry this manifest
   selection into the scan; an interleaved publisher can have unrelated
   files in the *same* payload table version.

Return the token and per-shard coverage with a read. A sealed rule can
proceed only if every required interval is covered, including explicitly
sealed empty intervals. Missing source cuts, gaps and unsealed intervals
are **incomplete**, not zero. A scheduler may wait for publication and
start a new evaluation at a new token; waiting cannot change an old one.
An accepted late revision changes a later cut, not what the old seal said.

### From Delta Kernel to a logical point relation

Open each distinct `(table identity, version)` in Delta Kernel. Restrict
its active scan files to the manifest members. Use Kernel's scan metadata
to apply row selection (including deletions if supported), partition values
and physical-to-logical column mappings. Fail on unsupported features rather
than reading raw Parquet. Feed DataFusion logical Arrow batches; do not
register a directory listing or let providers open their own latest snapshots.

Push projections and safe predicates into the scan. Partitions, file stats
and row-group pruning eliminate candidates; they do not prove a row matches.
Keep the columns needed for joins, revision selection and exact residual
filters. Enforce tenant and group membership on every payload. Apply name,
typed attribute and nanosecond interval predicates where their owning rows
are available, not as point predicates on a child table lacking those fields.
Apply predicates on the resolved value or flags *after* revision selection;
filtering out the newest revision could resurrect its predecessor.

Reconstruct resource, scope, metric, point and requested children with the
OTAP parent relationship for each payload role. Match `parent_id` to `id`
within the selected group and `_part_id` namespace, never on a bare integer.
Collect child attributes or exemplars per parent before combining child
relations; two children must not turn one point into two contributions.
Preserve points with no optional children. Reject an ambiguous parent or a
dangling required reference. ID rollover and two publishers can both reuse
small integers; none of those IDs identify a metric series.

Resolve logical contributions only after these physical joins. Compare the
full tenant, resource and scope identity, metric descriptor (name, kind,
unit, temporality and monotonicity as applicable), retained typed attributes,
`__spatial` writer, and original start/end nanoseconds. Canonicalize attribute
order and compare full typed keys on hash matches; `1` and `"1"` are not
equal. Use a lossless representation for both OTLP timestamps, not a Delta
microsecond timestamp as the point key.
For full-value publications select the highest `__temporal` revision of each
such contribution at the cut. Equal revisions with equal values and flags
are retries; conflicting contents are an error. Two writers with equal
values both count. Neither a publication ID nor `DISTINCT(value)` implements
this rule. Do not mix full values with incremental correction encodings.

### Retention and failure

A supported pin must protect the manifest, layout and seal history, payload
log versions and member files for the advertised read lifetime. Coordinate
bounded read leases with compaction and vacuum, or restrict query duration
to a guaranteed retention interval. A group ID is not a replacement for a
vacuumed file. Reject an expired pin, changed table identity, missing
reference or lost lease explicitly; distinguish a retryable storage outage.
Do not silently re-pin, skip a child or record a partial result. Bound files,
scan bytes, working memory and evaluation time; a limit failure has no
recording side effect.

An independent reader must recover the same single series at the same token
after a competing payload commit and `_part_id` rollover. Include two points
one nanosecond apart, differently typed attributes, two equal-valued writers,
and a corrected contribution resent in a different batch. For A=4 and B=3,
then B=5 and a retry, the logical totals are 7, 9 and 9.
Then select two names over the minutes ending at 12:05 and 12:06 across a
publisher move. Both periods must be discoverable without contacting either
publisher; a newer payload version alone must not change either branch.

## H2: A typed OTel interval rule, not general PromQL

Start with one recorded expression over two monotonic count metrics. Bind
the exact descriptors, string grouping dimension `service` at its declared
attribute level, one-minute grid `(start, end]`, coverage policy and limits
in the rule generation, following the integrator's [query-rule design].
The following is a logical plan, not parser syntax:

```text
errors   -> resolve writer revisions -> interval count -> sum by service, end
requests -> resolve writer revisions -> interval count -> sum by service, end
         -> match the two sums on tenant, service, end -> errors / requests
```

`interval count` accepts a full delta count for the aligned interval. For a
cumulative input it needs the two exact boundary readings of the same
contributor and epoch, or an explicit known zero start at the left boundary.
Subtract per contributor **before** projecting away the writer. A missing
baseline, unaccounted reset or overlapping interval is not a measured zero;
report unsupported or incomplete input rather than extrapolating. Honor
no-recorded-value flags as absence. Reject incompatible kinds, units and
representations at planning or validation. This dialect has no scrape
lookback, PromQL `rate` extrapolation or implicit filling of missing series.

Reduce each side to at most one count per match key before an inner join.
Check uniqueness, cap groups and output rows per window, and reject a plan
requiring many-to-many matching. Matched finite counts with a positive
denominator yield a unitless floating-point gauge; a zero denominator emits
no sample and an undefined-ratio diagnostic. Pass only the declared output
dimensions to the result, not writer, publisher or storage metadata.

For `service=api`, place `requests` and `errors` on separate input shards.
Keep the 100-request minute ending at 12:05 fixed:

| Errors evidence at the pinned token | Expected result |
| --- | --- |
| Delayed shard, no seal | Wait for a new token or report incomplete; record nothing. |
| Explicit empty seal | Complete evaluation, no matching errors series; no sample. |
| An observed zero instead of empty | Both series match; `0 / 100 = 0`. |
| Accepted late full count of 2 after the empty seal, with updated coverage | At the new token, `2 / 100 = 0.02`. |
| Replay the earlier empty-seal token | Still complete, still no sample. |

Record a whole evaluation under `(tenant, rule ID, rule generation, grid
boundary, input token)`. Its durable result manifest binds that key to the
output groups (possibly empty), their digest and the source cuts and
coverage used. This is provenance, not metric labels. Serialize or
conditionally commit by that key: retry or concurrent evaluation of the
same inputs returns the same committed result; conflicting content fails.
An unchecked Delta append cannot enforce that invariant.
A corrected token creates a revision of the same rule window. Serving the
newest result must not sum the two versions or let replay of an older token
replace a newer one. A pinned result and its inputs remain reproducible
within retention.

[Placement RFC]: ../../rfcs/0000-delta-ingest-placement.md
[Worklist]: ../delta-ingest-placement-worklist.md
[Publication]: parquet-publication.md
[Operations]: operations.md
[query-rule design]: https://github.com/jmacd/otel-arrow/blob/527f58dfa2404138c8d2380730fa0be4c37d3312/rust/otap-dataflow/rfcs/0000-query-defined-metric-rules.md
