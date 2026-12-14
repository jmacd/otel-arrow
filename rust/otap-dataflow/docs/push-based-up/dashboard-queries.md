# Dashboard range queries

Serve ad hoc instant and range queries over the same metrics used by
[recording rules](recording-rules.md). The primary chart plots expected SDK
subjects beside `sum(up)` by cluster, with optional Kubernetes dimensions.
Show partial coverage or missing intervals distinctly from a measured zero.

## Read and aggregation contract

- Pin one [read token](snapshot-reader.md) for all operands and steps.
  For a long range, prune and cache immutable Parquet inputs and consult the
  committed live tail when requested. A result cache must distinguish tenant,
  query, evaluation times and input token.
- Use recorded aggregates when they preserve the operation. For example, a
  monthly error ratio can use hourly error and request counts; averaging
  hourly ratios gives a different answer. A wider time range of `up` is a
  sequence of population levels, not a sum of the levels over time.
- Give ad hoc scans separate concurrency and memory budgets from alert
  evaluation. Limit range, fan-out and intermediate result size; surface
  limit failures. A single query worker over cached Parquet is a valid
  starting point. A PromQL frontend, DataFusion plan, or distributed execution
  strategy must preserve the same read and aggregation semantics.

## Acceptance

A chart spanning the archive/live boundary agrees with the in-memory rule at
each common time and input cut. Selecting an older token reproduces the chart
before a team correction. A long dashboard scan cannot consume the resources
reserved for a scheduled `up` evaluation.
