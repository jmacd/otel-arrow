# Alert evaluator

Use the [recording-rule evaluator's](recording-rules.md) metric semantics and
the same [snapshot reader](snapshot-reader.md). The output here is an alert
decision, not a second interpretation of presence or an OTAP counter delta.

## Decision contract

Schedule evaluation even when no new commit arrives. Crossing the reporting
deadline for a selected subject with no SDK evidence must be observable.
Allow rules to act on available data with explicit coverage or require covered
inputs. Missing roster or unreadable input is not proof that a subject is down.

Record rule generation, alert identity, evaluation boundary, input token,
coverage and decision. Persist or reconstruct pending durations, firing state
and notification progress on restart. Reevaluating the same evidence must not
create a second notification. A notification already delivered remains a fact.

An accepted correction can change an earlier decision. Reevaluate dependent
windows and determine whether the **current** alert state transitions. Treat a
team label used as alert identity differently from a team used only to route
notifications: an ownership correction can move the route of one incident.

## Acceptance

At a threshold of ten errors in the [team example](README.md#shared-examples),
blue originally qualified and green qualifies in the corrected minute. Show
the evidence for both decisions. Replaying a token does not page twice, and
correcting an old minute does not blindly resolve a currently firing alert.
Restart halfway through a pending duration without restarting its clock.
