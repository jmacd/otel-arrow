# Target roster publisher

This proposal runs Prometheus discovery once per monitored scope, not in
every collector. It publishes who **should** report, even if no SDK ever
starts. It stops after target relabeling, before any scrape. The publisher
never evaluates SDK health; the [recording rule](recording-rules.md) does.

## From a scrape job to selections

Use a Go publisher pinned to one Prometheus version. Follow
[promtool's discovery check][check] for the integration points, not its
timeout-based collection loop.

1. Load the config with `config.LoadFile` and `GetScrapeConfigs`. For each
   chosen job, instantiate its `ServiceDiscoveryConfigs` with `NewDiscoverer`
   and run each [discoverer][sd] with a separate update channel. Give each
   provider a stable configured ID. Scope its output by verified tenant,
   cluster, configured job and provider ID; declare namespaces and selectors.
2. Index `targetgroup.Group` by `(scope, Source)`. An update replaces that
   source's targets, not the entire job. An empty group clears that source;
   omission from an update says nothing. Diff the old and new sets, not the
   positions of targets in a slice.
3. For each target call `scrape.PopulateDiscoveredLabels` with target, group
   and job defaults. Save the pod UID and container name from the Kubernetes
   `__meta_*` labels before they disappear. Call [scrape.PopulateLabels][lb]
   on the original inputs to apply `relabel_configs` once. Empty labels
   without error mean a drop. A validation error is not a drop: report the
   affected scope incomplete. Do not run `metric_relabel_configs`.
4. For a kept target, derive one [subject](sdk-conventions.md) per configured
   slot from the trusted scope and saved UID. Retain the final `job`,
   `instance` and allowlisted descriptions such as namespace and team. Do
   not export arbitrary annotations, query parameters or internal labels.
   Relabeling cannot change the trusted subject. Flag unmappable selections
   as unknown.

Start with `kubernetes_sd_configs` role `pod`. It can yield one target per
container port, a portless target, init containers or no target yet for a
pod without an IP. Select participating containers explicitly. This roster
counts selected slots, not all scheduled pods. Other providers need their own
identity and coverage mappings before they can support an exact count.

## Membership records

For pods, identify a target within its source by container, declared port
and protocol (use a distinct portless key). A membership binds that target
to a subject and its published labels. Emit `presence` (illustrative name)
as an OTel cumulative, non-monotonic Sum, unit `1`. Its integer **level**
is `1` for selected and `0` for an observed close, never a `-1` delta.
Preserve the cumulative start for a series within a publisher epoch.

Example handoff to the [integrator](metrics-integrator.md), with times in
seconds from a common origin. Identify the publishing scope on the Resource;
put source, target, subject and labels on the point. Keep epoch, sequence,
config generation and coverage in a separate publication envelope. Each row
gives the point's event time, team attribute and value.

```text
scope=(acme,west,apps,pods-default)  authority_epoch=7  config=4
source=pod/default/a  target=(api,8080,TCP)
subject=(acme,west,p7,api)  k8s.namespace.name=default
job=apps  instance=10.0.0.7:8080
seq=10 observed=00 inventory rows=[(00,blue,1)]                through=00
seq=11 observed=15 progress  rows=[]                           through=15
seq=12 observed=30 update    rows=[(30,blue,0),(30,green,1)]   through=30
seq=13 observed=45 update    rows=[(45,green,0)]               through=45
```

Apply each batch atomically. A label change closes the exact old series and
opens its replacement at the same instant. A drop at 45 ends this selection,
not necessarily the pod. Ports and overlapping jobs retain separate records;
the cluster view counts the union of subjects. Only a change from no active
selection to some selection starts `selected_since` for that view. Neither a
team change nor losing one of two ports restarts grace.

Use observation time unless the source supplies evidence for an earlier
effective time. Treat a Kubernetes resource version as an opaque resume
token, not a wall clock. Submit supported late corrections as revisions of
the affected history, not as a new transition at delivery time.

## Coverage and recovery

The Go update channel has no end-of-inventory marker or watch health proof.
Require a provider adapter with three additional signals:

- **Inventory:** for the first pod adapter, add a hook at the provider's
  [synced cache][pods]. This needs a provider change: the public update
  channel alone only supplies positive discovery evidence and explicit
  source updates. Take a complete cut of the selected pods, using the same
  target builder as live discovery. Serialize the cut with subsequent
  updates so none can overtake it. Publish only the completed inventory,
  including an explicit empty set. A quiet channel is not this signal.
- **Progress:** for example, every 15 seconds obtain a source checkpoint
  and drain all corresponding group updates before advancing `through`.
  Use watch progress with an ordered delivery barrier or reconcile a fresh
  list. An unchanged set advances coverage without rewriting every series.
  A publisher timer alone cannot advance it.
- **Gap:** on watch loss, expired source position, queue overflow or missing
  progress, stop extending coverage. Beyond the last confirmed cut the roster
  is unknown, not empty. Reconcile a complete relist against the last set.
  At relist time publish `1` for all current memberships and `0` for absent
  prior ones. Start a new coverage interval there; never fill the gap with
  those new values.

Fence a single active publisher per scope. Commit data and coverage together
under `(scope, authority_epoch, sequence)`; retry identical batches, reject
conflicting reuse and stale epochs. Checkpoint the accepted position and
source sets. On restart restore them and resume only with proven continuity;
otherwise require a new inventory. Stage a config reload against a complete
inventory, then swap generations and publish the diff together. A failed
reload leaves the prior configuration active, not an empty replacement.

Limit targets per scope, retained label bytes and queued update bytes.
When the sink stalls, retry the outstanding sequence before advancing the
checkpoint. If the queue fills, fail coverage for that scope and resync.
Expose the age of the last proven cut, suppressed selections, invalid targets
and resync counts per scope, without pod IDs as metric dimensions.

## Develop with a recording sink

Feed synthetic groups and adapter signals into the same relabel and diff
loop with a controlled clock. For example, give two groups distinct
`__meta_kubernetes_pod_uid` values, a valid `__address__` per target and
container names `api` and `debug`. Set the pod label `team` to `blue`.

```yaml
relabel_configs:
  - source_labels: [__meta_kubernetes_pod_container_name]
    regex: api
    action: keep
  - source_labels: [__meta_kubernetes_pod_label_team]
    target_label: team
```

Only `api` opens. Replay the first three batches above, including a duplicate
of sequence 12. Expect one uninterrupted subject, now green. Instead of the
drop at 45, interrupt the watch and relist empty at 60. Expect no close at
45, unknown coverage between 30 and 60, then a close and a covered empty set
at 60. This exercise needs neither Kubernetes nor an application endpoint.

[check]: https://github.com/prometheus/prometheus/blob/main/cmd/promtool/sd.go
[sd]: https://pkg.go.dev/github.com/prometheus/prometheus/discovery
[lb]: https://pkg.go.dev/github.com/prometheus/prometheus/scrape
[pods]: https://github.com/prometheus/prometheus/blob/main/discovery/kubernetes/pod.go
