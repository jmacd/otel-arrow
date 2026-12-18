# Reference evaluator and shared acceptance fixtures

[Worklist](../metrics-integrator-worklist.md) (A3, F3, G4).

Use one finite script of observations, explicit clock and seal events,
durability barriers, delivery operations and reader requests. Record the
input descriptor, designated writer, start (possibly absent), end, value or
no-data marker, and original source ordering separately from delivery order.
A small in-memory reference interpreter can sort these scripts and recompute
from first principles without sockets or storage. The expected answers below
are specified independently of production code. Replaying a production
executor proves reproducibility, not correctness.

Compare commits at the same accepted input and seal, not at roughly the same
scrape time. Check logical series, epochs, completeness, duplicate handling
and rejections as well as values. Match integer totals and bucket counts
exactly; declare tolerances for floating reductions. Row order is immaterial.
Use observable barriers to drive the [examples](examples.md).

The [first executable oracle][counter-oracle] covers the fixed integer
counter rule for whole-pane contributions. It accepts logical observations
after ingress, without starting a pipeline. In two consecutive minutes, two
senders contribute a combined 7 and then 2: the delta reader sees **7, 2**,
the cumulative reader **7, 9**, and reading the first seal again still gives
7. Its mixed-temporality case exercises the resolver examples below. Window
splitting, durability and transport are later fixtures.

[counter-oracle]: ../../crates/core-nodes/tests/metrics_integrator_reference.rs

## Large snapshot layout experiment

The [layout example][layout] exercises the public side of one fixed rule,
`requests` by `service`, independently of the input journal. From the Rust
workspace, run:

```sh
cargo run --locked -p otel-arrow-dfe-core-nodes --no-default-features \
  --features durable-buffer --example metrics_snapshot_layout
```

Each run starts with the same 100,000 cumulative series in a fresh
temporary directory. The experiment varies the maximum rows per immutable
Quiver IPC segment (1,024, 4,096, or 16,384) and the update pattern
(single, clustered, or dispersed). Each row contains
`service: Utf8` and `cumulative_requests: Int64`. The JSON head records the
common epoch and sealed boundary and names one segment per sorted key range.
Pin the head, add seven to each selected series, stage one replacement
per touched segment, then publish one new head. The single-key case
selects `svc-065536`.
The same service has value `65537` in the old cut and `65544` in the new
one. Neither a batch row number nor a dictionary index is a series ID.

Direct Arrow scans and DataFusion scans check every service and value at
both cuts. An equality lookup selects its range from the manifest, then
binary-searches the sorted service column for the requested row. A
fixture-only HTTP/1 `GET /metrics` streams the latest cut through an 8 KiB
in-process transport. The client checks the complete text against an
independently generated digest without collecting the response.

The report separates segment and head bytes written for each publication.
For the scrape it reports body bytes, largest source file mapped at once,
and peak simultaneously live text-buffer capacity, including frames still
held by HTTP. These are operation-scoped sizes, not process RSS or a measure
of filesystem write traffic. This experiment retains both cuts until exit;
it does not replace the live processor's checkpoint, retention policy, or
HTTP codec.

**Measured on Linux (WSL2, debug build).** In all three layouts, the point
lookup opened one range and the complete HTTP body was 4,988,925 bytes.
Both publication columns below include all new segment bytes plus the head.

| Rows/segment | Segments | Initial bytes | One update (bytes) | Peak live text capacity (bytes) |
| ---: | ---: | ---: | ---: | ---: |
| 1,024 | 98 | 2,677,155 | 34,083 | 81,950 |
| 4,096 | 25 | 2,321,791 | 96,703 | 655,420 |
| 16,384 | 7 | 2,234,170 | 365,818 | 1,446,460 |

Relative to 4,096 rows, 1,024 rows cut the bytes written for a single
update by 65% but increased initial snapshot size by 15%. Peak text
capacity depends on when HTTP releases frames; it is an observation, not
a threshold for CI.

**Update locality.** Both batches change 64 distinct series by `+7` in
one commit (`+448` total). The clustered keys start at `svc-065536` and
fit in one range at each tested size. The dispersed keys are evenly
spaced from `svc-000000` to `svc-099999`, including both ends. The table
counts changed manifest ranges and bytes written, including the head.

| Rows/segment | Clustered ranges | Clustered bytes | Dispersed ranges | Dispersed bytes |
| ---: | ---: | ---: | ---: | ---: |
| 1,024 | 1 of 98 | 34,083 | 64 of 98 | 1,748,003 |
| 4,096 | 1 of 25 | 96,703 | 25 of 25 | 2,321,791 |
| 16,384 | 1 of 7 | 365,818 | 7 of 7 | 2,234,170 |

Coalescing 64 adjacent changes cost the same as changing one row in that
range. Spread across the key space, changing just 0.064% of the series
rewrote the entire snapshot at the two larger sizes. Smaller ranges
reduced sparse-update bytes but produced more files and a larger head.
These byte counts do not measure write latency.

### Sparse overlays: what should be configurable?

Run the same example with `-- --overlays` to compare a **maximum overlay
depth per range** of 0, 1, 3, or 7. Zero replaces the range on each write.
With a positive limit, a touched range gets an immutable Quiver segment
containing only its changed keys and their **new cumulative values**. If
another append would exceed the limit, that commit writes a new base for
the range instead. One head publishes all replacements and overlays.

This study fixes the base at 4,096 rows per segment (25 ranges). Each
policy sees eight successive 64-key updates, including the compactions.
One key is updated every time; most others alternate with neighbors in
the same ranges. After each commit, DataFusion looks up the hot key and
an untouched key in its range, and HTTP scrapes all 100,000 series. The
scrape is compared with independently accumulated totals and the expected
seal timestamp. Both Arrow and DataFusion reread the first update's pinned
cut after final compaction.

**Dispersed workload, measured on Linux (WSL2, debug build).** Averages
per commit or read, including the full compaction cycle. Writes include
the new head. Read KiB count the lengths of Quiver files actually mapped
and verified, excluding the head, not physical storage traffic.

| Max overlays | Written B/commit | Writer read KiB | Full scrape KiB | Files/full scrape | Files/hot lookup | Files/untouched lookup |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 2,321,791 | 2,265.6 | 2,265.6 | 25 | 1 | 1 |
| 1 | 1,223,579 | 2,325.8 | 2,325.8 | 37.5 | 1 | 1.5 |
| 3 | 674,510 | 1,879.7 | 2,446.1 | 62.5 | 1 | 2.5 |
| 7 | 400,050 | 1,120.3 | 2,686.7 | 112.5 | 1 | 4.5 |

Depth 7 cut average write bytes by 83% relative to depth 0, but did not
reduce the largest commit: all 25 ranges compacted together and wrote
2,321,791 bytes. A hot lookup can be cheaper *with* overlays: it stopped
at the newest value and mapped 15.8 KiB on average, versus 92.7 KiB at
depth 0. The untouched key had to reach the base and averaged 109.5 KiB.
For clustered changes only one range accrued overlays: depth 7 reduced
average writes from 96,703 to 19,105 bytes, and average files per full
scrape rose only from 25 to 28.5.

**Interpretation.** If the only reads are full scrapes and we give one
byte written the same weight as one byte mapped, compare
`write bytes + writer read bytes + scrapes per commit * full scrape bytes`.
For the dispersed stream, depth 7 wins over depth 3 below about 4.3 full
scrapes per commit; depth 3 wins over 1 below 8.2, and depth 1 over 0
below 16.8. These are byte-model crossovers, not latency thresholds.
File opens, the page cache, CPU merging rows, fsyncs, retained disk space
and the mix of hot and untouched lookups can change the choice.

The candidate knob is a **ceiling**, not a target depth or a production
default. At depth `D`, a lookup in a range needs at most `D + 1` segment
opens; a writer could compact earlier for dense changes. `--overlays`
uses one file per overlay per touched range and retains historical files
until exit. It does not expose a production setting.

### Packing patches for neighboring ranges

Run with `-- --packing` to repeat the same eight commits at depths 3 and
7. Leave base files, changed keys, reads and compaction policy unchanged.
Group neighboring ranges into stripes of 1, 4, 8 or 32 ranges. For each
commit, put the stripe's sparse patches in one Quiver file, one bundle per
touched range. The head records the file generation and bundle position.
A stripe with just one patch still writes a standalone file.

A writer transaction or scan starts with an empty FIFO cache of at most
seven packed readers; base files are never cached. Adjacent ranges can
reuse the same verified mapping. Independent lookups and scrapes pay for
their own opens. On a miss Quiver maps and verifies the **whole file**,
even for a point lookup that needs only one bundle.

**Dispersed workload, Linux (WSL2, debug build).** Averages over eight
commits, including compaction. Width 32 covers all 25 ranges in this
fixture. KiB refer to mapped file lengths, not physical disk traffic.

| Depth | Width | Written B/commit | Files/scrape | KiB/scrape | KiB/hot lookup | KiB/untouched lookup |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 1 | 674,510 | 62.5 | 2,446.1 | 26.8 | 99.9 |
| 3 | 4 | 615,848 | 35.5 | 2,328.6 | 27.8 | 102.0 |
| 3 | 8 | 605,816 | 31.0 | 2,309.0 | 29.2 | 104.7 |
| 3 | 32 | 596,198 | 26.5 | 2,290.1 | 35.4 | 117.2 |
| 7 | 1 | 400,050 | 112.5 | 2,686.7 | 15.8 | 109.5 |
| 7 | 4 | 333,354 | 49.5 | 2,412.6 | 17.0 | 114.4 |
| 7 | 8 | 321,643 | 39.0 | 2,366.9 | 18.6 | 120.8 |
| 7 | 32 | 310,506 | 28.5 | 2,322.7 | 25.9 | 149.8 |

At depth 7, width 32 stored 175 logical patches in seven files rather
than 175. Full scrapes benefited; hot lookups still opened one file but
mapped 64% more bytes on average. The peak retained scrape **pack cache**
was 116,928 bytes (excludes base mappings, decoded arrays and HTTP
buffers). Peak compaction reads fell from 3,182,400 to 2,436,928 bytes.
Peak compaction writes stayed at 2,321,791 bytes: all bases still needed
replacement in that commit. Clustered updates touched only one range and
produced identical costs at every width.

Packing and depth control different costs. Depth limits how many versions
a lookup may consult. Packing trades repeated file opens on scans for
more bytes per isolated lookup. Width 8 is a useful comparison point for
this workload, not a production default. A production pack should also
have a byte ceiling: eight large patches need not cost the same as eight
small ones.

### How much space does a pinned cut retain?

Run the layout example with `-- --retention`. Use the same 100,000 series
and 25 ranges. Pin cut 2, which patches one key in every range. At overlay
depth 1, the next update to a range compacts it. At cuts 3 and 4, update
the same 18 ranges twice; at cuts 5 and 6, update the other seven twice.
The seven later ranges are slots 0, 4, 8, 12, 16, 20 and 24, so **every
original stripe** still has a live patch at cut 4. Width 1 is the
one-file-per-patch control.

Count each `(file, bundle)` referenced by the latest **two** cuts once,
then repeat with cut 2 also pinned. `retained_file_bytes` counts whole
`.qseg` file lengths, including shared metadata. `live_only_bytes` measures
the same files with only the reachable bundles: for each partially live
pack, re-encode its surviving bundles into one temporary Quiver file.
The difference is what rewriting those packs could save. In contrast,
`pin_only_file_bytes` is what dropping the pin can release **without**
rewriting any file. These are encoded bytes, excluding the head, scratch
files and filesystem block rounding.

**Measured on Linux (WSL2, debug build), in bytes.** The first two size
columns use cuts 3 and 4 alone; the last two are the *additional* whole
files needed to keep cut 2 readable alongside recent history.

| Stripe width | Retained at cut 4 | Savable by repacking at cut 4 | Pin-only at cut 4 | Pin-only at cut 6 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 2,443,200 | 0 | 1,797,120 | 2,443,200 |
| 4 | 2,398,224 | 8,496 | 1,708,416 | 2,362,992 |
| 8 | 2,371,488 | 8,496 | 1,708,416 | 2,349,624 |
| 32 | 2,350,040 | 8,944 | 1,708,416 | 2,336,704 |

At width 32, cuts 3 and 4 still need seven of the first pack's 25
bundles. The other 18 occupy just **8,944 recoverable bytes** in this
one-row-per-patch workload. While cut 2 is pinned, all 25 remain live;
the extra **1,708,416 bytes** are the 18 superseded base files. The two
costs are alternatives, not additive. Here budgeting for old bases
matters more than repacking sparse patches. A production ceiling still
needs to account for encoded pack bytes and pin lifetime, not just width.

At cut 6 the two retained cuts use none of the original bases or patches.
The experiment drops the pin, unlinks just its exclusive files, checks the
remaining directory size, and reads all 100,000 values at cuts 5 and 6.
This models a reader that can reopen files lazily; the current processor's
[in-memory read leases](commits.md#local-minute-checkpoints) hold verified
Arrow buffers instead.

[layout]: ../../crates/core-nodes/examples/metrics_snapshot_layout/main.rs

## Edge count

On a DogStatsD v1.1 UDP listener send `requests:3:4|c|#service:api` inside
one 10-second UTC cell in a one-minute rule. The receiver emits a native
Arrow delta Sum of 7 for the sender. The integrator drops the sender from its
output and retains `service=api`. Once sealed, the delta reader sees one
change of 7 and the cumulative reader sees 7 from its output epoch start.
Two scrapes and a restart at that commit still return 7. Repeat in a fresh
namespace with two single-value lines in the same cell. The first OPL rule
must give the same result as the fixed rule. Reject a rule grid that cannot
contain whole receiver cells at bind time.

## Resolver

For two independently designated writers of `requests`, observe unknown
starts with values 900 and 10; these establish baselines, not an increase
of 910. Still in their respective epochs, they report 907 and 13.
Expect delta 10 for the service and 10 from a fresh output epoch. Change
only a descriptive resource attribute between observations: it must not lose
the baseline under the configured writer designation. A genuine known-zero
restart with value 2 contributes 2; an unchanged signed series moving from
7 to 4 contributes -3. Feed an independent delta series of +5 alongside the
two cumulative writers; both input temporalities contribute, giving 15 for
the original window. Reading it in two temporalities is not two admissions.

For scoped identity, designate a container by its name within its pod. Two
containers named `api` in different identified pods must retain independent
predecessors. Remove the scoping pod entity: keep each unresolved identity
local to its resource unless a single-scope assertion applies. In a separate
attribute-only designation, remove a required key and expect exclusion with
a diagnostic, not one shared baseline for all missing keys.

A spatial gauge mean at one boundary with edge populations `{2,4,6}` and
`{12}` is `24/4 = 6`, not `(4+12)/2 = 8`. A later no-data marker suppresses
that contributor; it cannot erase its earlier history. For a gauge histogram
with upper bound zero, contributors at -4 and 6 give buckets `[1,1]`.
Moving the second to -1 gives `[2,0]`; removing the first gives `[1,0]`.

### Contributor timeout and output epoch

The [marker reader fixture][marker-fixture] covers simultaneous timeouts,
independent pulls, a lost push ACK and restart. The [grouped counter
fixture][service-fixture] covers the timeout branch below, including a
return, duplicate and restart. The [publication fixture][service-head]
recovers both the uncertain and the repaired result from the atomic
head, including a cutoff accepted but not yet published at shutdown.
The [rollover fixture][rollover] reopens the writer before and after a
marked handoff. Explicit input closure remains planned.
Start with two cumulative counters with confirmed
starts: A has contributed `100`, B `20`.
Run both branches with the same receipt clock and event-time cutoffs:

| What the integrator observes | Expected result when A adds `3` |
| --- | --- |
| B's final `20` arrives with `END_OF_SERIES`. | Total `123`; later silence from B adds no uncertainty. |
| B sends `20` and disappears without an end. | At B's inactivity deadline publish a no-value marker for B. Total `123` has `UNCERTAIN`, not `NO_RECORDED_VALUE`. |

In the timeout branch, A's traffic cannot refresh B's deadline. Read both
views at the same cut: the per-writer view shows B's absence; the grouped
view shows the uncertain total. Lose the per-writer push ACK and retry
the same transition; two pulls during its visibility period see the same
marker. Restart the integrator. If B returns at `24`
with the **same confirmed epoch**, add `4` once: the total is `127`.
That recovers the change across the gap, not its exact rate in each
subinterval. Separately, deliver an end marker *after* a gap: expect no
new gaps after the end, but keep the earlier uncertainty unless evidence
repairs it. Exercise proposed flags symbolically until assigned.

Repeat with B still missing when the rollover policy selects a seal.
Interrupt publication before and after the new head becomes durable.
Before publication the old cut still reports `123` with uncertainty and
B's predecessor remains recoverable. After publication, restart uses the
recorded seal as the new output start, even with a different wall clock.
A continuing from `103` to `105` adds `2` to the new epoch. The older
cut remains unchanged and restart continues the same commit sequence.
With B's predecessor still retained, a return spanning the new opening
is reported as an unallocated interval under the strict policy. Neither a
pull nor marker expiry triggers rollover.

The [release fixture][reclaim] confirms that the old correction, replay
and retry horizons have passed before releasing B's evidence. A pinned
reader still sees the uncertain `123`. When B returns at `24` with its
old start, the strict writer cannot allocate the crossing interval. It
retains `24` as the predecessor; `27` adds only `3`. A separate capacity
case keeps all 256 identities charged across rollover until release, then
reuses one of the 255 freed slots after restart.

The [automatic release fixture][auto-reclaim] fills all 256 slots, then
admits a late reading of `103` exactly at `B` alongside a reading of
`105` after `B`. The closing total includes the 255 silent writers and
is `358` with uncertainty. After restart, the continuing writer adds `2`
and a new identity adds `5`. A mixed batch containing an old retry fails
without consuming an ordinal. The fixture also covers an early absence,
a timeout spanning the boundary, a failed head replacement and an
oversized checkpoint that defers reclamation.

[auto-reclaim]: ../../crates/core-nodes/src/processors/metrics_integrator/epochs/tests/service_head/automatic.rs
[marker-fixture]: ../../crates/core-nodes/src/processors/metrics_integrator/epochs/tests/timeout_view.rs
[service-fixture]: ../../crates/core-nodes/src/processors/metrics_integrator/epochs/tests/service.rs
[service-head]: ../../crates/core-nodes/src/processors/metrics_integrator/epochs/tests/service_head.rs
[rollover]: ../../crates/core-nodes/src/processors/metrics_integrator/epochs/tests/service_head/rollover.rs
[reclaim]: ../../crates/core-nodes/src/processors/metrics_integrator/epochs/tests/service_head/reclaim.rs

## Window split

Use one source interval `(0,20]`, boundaries at 5, 10 and 20 seconds, and a
pinned draw `u=1/4` in the [allocation law](windows.md). Integer `+5` yields
prefixes `0,1,2,5`: the three pieces are `1,1,3`. Combining the first two
gives 2, the same as splitting directly at 10. For signed `-5` with the same
draw, prefixes are `0,-1,-3,-5`: the pieces sum to -5. Replay must reproduce
the pieces, not merely the total. Halving an integral 5 does not imply the
true first-half count was 2; repeating over the two equal-measure halves of
the uniform draw gives 2 and 3 with equal probability.

For an ordinary histogram with bucket counts `[5,3]`, use draws `1/4` and
`3/4` respectively. The two ten-second panes get `[2,2]` and `[3,1]`;
each count is 4, and the merged buckets recover `[5,3]`. A known sum is
shared proportionally; split extrema are absent. An aligned whole cell
needs no draw. Under `reject`, the unaligned input is reported as incomplete,
not a recorded zero. A gauge sampled at 5 is held at 10 if still eligible;
its level is not halved.

## Region retry

West contributes `service=api, +7`; east contributes `+5` to the same
five-minute window. Deliver east first, then west within the acceptance
window. Expect **5, then 12**. Lose west's ACK after durable admission and
resend its identical OTAP point after restart: expect **12**, not 19.

Vary west's last report while east keeps reporting. With `END_OF_REVISIONS`
only, a later missed reporting interval is `UNCERTAIN | NO_RECORDED_VALUE`
for west. With `END_OF_SERIES`, later silence is expected; retain west's
earlier `7` in either case. Deliver a late point into the gap while the
window is open: it replaces the gap marker. An actual zero is a valued
observation, distinct from both silence and an end marker without a value.

The [regional reference fold][region] exercises the proposed end flags
symbolically. With `durable-buffer`, its [WAL fixture][region-wal] uses
intermediate reader snapshots from two real edge stores. Each edge reopens
and rereads its first cut behind a newer seal; both point attributes must
match the original publication. After regional recovery, a rebatched
retry still gives 12. A new delta revision of `+2` for west's original
interval gives 14 if accepted before the region's cutoff. Both cuts use
the production five-minute counter. The fixture reopens a WAL-only tail,
rejects a conflicting batch atomically, and distinguishes a future observed
zero from an explicit no-value report. Retained revision evidence and
per-writer gaps survive restart.

[region]: ../../crates/core-nodes/tests/region_retry/mod.rs
[region-wal]: ../../crates/core-nodes/tests/region_retry/wal.rs

## Refinement

A capable writer publishes a provisional 90 followed by a sealed correction
of +8. Deliver the later commit first: the region cannot certify 8 as the
sealed value. After both commits are durable the complete result is 98.
A late +2 makes a negotiated capable read return 100; an unaware projection
retains the originally sealed 98. If the next window adds 3, its unaware
cumulative output is **101**, not 103; count the withheld correction. Lose
an unaware delta exporter's ACK: retry may duplicate the delta remotely and
must increment the possible-duplicate-delivery counter. No exactly-once
claim can be inferred from a local exporter ACK.

## Sampling

Run both optional samplers on identical input in four modes (each, both,
neither). The recorded metric must not change.

- **Series.** Hosts A, B and C contribute `(+8,-2,+1)`. With `k=2` and
  draws `(1/4,1/2,1/2)`, keep A and B; the first excluded rank is `ln(2)`.
  The rank-conditioned estimate for B is `-8/3`; integrating over B's draw
  gives its true -2. `k=3` gives -2 on every draw. Repeat on split reports,
  net-zero changes and skew. When exact total weight 11 is available, check
  subset conditioning independently by enumerating the three possible
  winner sets, as described in [series attribution](series-attribution.md).
- **Temporal merge counterexample.** Use five minutes, `k=1`, all draws 1/2.
  In minute `j` (1 to 5), H contributes 4, and two single-minute hosts give
  `9+j` and `4+j`. H appears in neither the winners nor runner-up ranks. In
  five minutes H has weight 20, exceeding the largest competitor's 14.
  The exact total is 115 in both paths; claiming to recover the direct winner
  from the five sketches must fail.
- **Trace links.** Take three distinct valid trace IDs with fixed ordered
  prefixes `01,02,03` and 56-bit randomness values `0xf0000000000000`,
  `0x80000000000000`, `0x80000000000000`. With capacity 2, keep 01 then 02
  by the full-ID tiebreaker. Multiply 03's metric value by 100; the selected
  links stay unchanged. With a trusted explicit `rv` of `ff000000000000` for
  03, keep 03 and 01. Retry, restart and disjoint edge placement must not
  change the winners. An unverified source of randomness is ineligible.

## Durability and progress

At commit `P`, read a snapshot and register a follower; publish `P+1` during
handoff. The view remains at `P` and the follower sees `P+1`. Exercise the
[retention](retention.md) suffix fixture and [commit](commits.md) crash
matrix under pressure: an input budget at capacity must leave room for its
checkpoint; after a crash readers see either complete commit, never a mix.
Across a rule edit, `P` keeps increasing and a prior generation's cells
retain their original meanings. An invalid required group section prevents
the whole instance from silently resuming at a later cut.
