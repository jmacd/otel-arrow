# Metrics integrator requirements for push-based `up`

The integrator accepts roster observations and pushed SDK metrics, resolves
each writer's history, and publishes aligned OTAP batches. Its
[general design][rfc] also serves ordinary counters. This consumer requires
two distinct interpretations of a non-monotonic cumulative Sum.

## Temporal contract

- For roster and `up` indicators, retain the **level**. The first observed `1`
  establishes membership immediately. Carry a level forward only under the
  publisher's coverage contract. Transition by a step at the effective time;
  never interpolate half a pod or equate silence with a measured decrement.
  Bind this behavior to the indicator convention, not to all UpDownCounters.
- Resolve uptime epochs and counter resets per writer before grouping. Keep
  the join key and enough time detail to reattribute contributions during the
  accepted correction horizon. A team total alone cannot identify the seven
  errors to move. Beyond retention, report the limit on reconstruction.
- Publish aligned interval changes or levels, with their event timestamps,
  coverage and writer positions. The proposed `__spatial` identifies a writer
  contribution; `__temporal` orders its revisions. Neither is the subject key
  or a team grouping dimension.

## Acceptance

Given a `1` at 12:00 and an effective close at 12:04, an evaluation at 12:02
sees `1` while coverage holds. Given a later revision for one writer's 12:02
interval, replace only that contribution; redelivery leaves it unchanged. The
same result must be available to the live reader and in published OTAP data.

[rfc]: https://github.com/open-telemetry/otel-arrow/pull/5087
