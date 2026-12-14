# Snapshot reader and memory recovery

Give rule and dashboard evaluators one logical operation: read a tenant's
metric selection and event-time range at a pinned read token, returning OTAP
data **and coverage**. Acquire the token once per evaluation, not once per
selector or range step. The token must identify which input commits the result
includes. Report gaps and expired tokens explicitly.

## Three ways to serve the same selection

- **Live:** serve recurring rules from committed integrator state in memory.
  Retain the active rules' lookbacks, open correction intervals, and any
  predecessor needed for a rate or a level at the start of the range.
- **Historical:** read the pinned [Parquet manifest](parquet-publication.md).
  On startup, load the working set, including subjects present before the
  first requested window; then resume the committed input stream. Report
  incomplete coverage until the required positions have been restored.
- **Combined:** take the archived position per writer and apply its subsequent
  live commits through a pinned live position. Use commit order for the
  handoff, not the greatest archived event timestamp: a new commit can revise
  an old minute. A missing predecessor must trigger recovery or a coverage
  gap. Advertise reproducibility only while the selected inputs are retained.

## Acceptance

Read a window live, archive it, and restart from Parquet. Holding input
positions and evaluation time fixed gives identical values and coverage on
all paths. A relabel received after recovery can correct an already archived
minute without applying either the original or replacement twice.
