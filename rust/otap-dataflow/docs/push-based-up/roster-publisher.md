# Target roster publisher

Turn Prometheus discovery into a producer of OpenTelemetry metrics. Reuse its
Go discovery providers and target `relabel_configs`: the cut is **after target
relabeling and before scraping**. [Promtool's discovery check][check] exercises
this boundary. Kubernetes is the first provider for which we require an SDK
identity mapping. Other providers can publish a roster when such a mapping
is available.

## Output contract

- Publish selected job/target identity, the [subject key](sdk-conventions.md)
  and explicitly selected descriptions. Capture required source identity before
  relabeling discards discovery metadata; honor target drops. A target address
  or mutable team label is not a substitute for pod identity.
- Report membership as a cumulative non-monotonic OTel Sum: `1` for present,
  `0` for an observed close. Start from a complete inventory of a declared
  scope. On a relabel, close the old membership and open the new membership
  at the same effective time. Dropping a target ends its selection by that
  job; it does not assert deletion of the Kubernetes object.
- State the time evidence. A plain target-group snapshot establishes what
  was observed at snapshot time. Backdate a transition only when the source
  supplies evidence of its effective time. A relist after a gap establishes
  current state; it cannot reconstruct unobserved transitions.
- Report coverage separately from changes. A healthy unchanged roster, an
  authoritative empty roster and a stalled watch are distinguishable. Use a
  single logical authority per scope, or reconcile equivalent replicas before
  counting. Restart, retry and configuration reload must preserve this rule.

## Acceptance

Replay target groups with a kept pod and a dropped pod; only the kept pod is
expected. Rename its team, interrupt discovery, and relist an empty scope.
Readers should see one change of description, an interval of unknown coverage,
and then a known empty roster. Neither the interruption nor duplicate delivery
creates a removal. No application endpoint is contacted.

[check]: https://github.com/prometheus/prometheus/blob/main/cmd/promtool/sd.go
