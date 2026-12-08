# Identity, rules and progress positions

[Worklist](../metrics-integrator-worklist.md) (A1).

Two hosts can report the same counter for `service=api`. Determine which host
produced each observation before differencing; discard `host` only when
forming the output. Conversely, a descriptive attribute changing on one host
need not make it a new writer. These are separate decisions.

## Identifying the writer

Each rule group designates a writer entity and its identifying resource
and/or instrumentation-scope attributes. Qualify names by level; compare
typed values rather than formatted strings. The default attribute
designation uses all resource attributes. Instrumentation scope remains
part of the metric namespace: two instruments with the same name in
different scopes must not accidentally share a baseline.

For entities carrying scope information, follow the proposed [OTel entity
identity-scope model][entities]. Resolve the designated entity, not an
arbitrary entity on the resource. A global ID stands alone; a local ID
combines with the ID of its designated scoping entity on that resource.
Walk to a global root. An unspecified scope, missing parent or cycle makes
the identity unresolved. Keep that identity local to the full resource;
only an explicit single-scope assertion permits correlation across resources
in that case. Do not invent scope information for another producer's entity.
When those entity fields are unavailable, use the configured attribute
designation. A missing required identifying attribute excludes the point and
increments a diagnostic; missing is not an empty string shared by all hosts.

StatsD designates the received `network.peer.address` resource attribute by
default. A Prometheus target uses its mapped resource; an OTLP input uses
the supplied resource and scope. A regional edge emits and designates its
writer attribute. That writer participates in ordinary entity resolution;
the publication stream's incarnation fences stale state, not metric labels.
When addresses do not uniquely identify senders, the deployment must supply
a suitable writer designation or acknowledge the resulting ambiguity.

## Rule and cell keys

| Term | Definition |
| --- | --- |
| Contributor key | Designated writer identity, scoped metric descriptor (name, kind, unit, temporality and monotonicity where applicable), and typed point attributes. No separate transport `SourceId`. |
| Input epoch | One contributor's unbroken measurement sequence. A reset changes the epoch, not necessarily its contributor key. |
| Output series | Output resource, scope, descriptor and retained dimensions after projection. Use the descriptive attributes carried by the observation for grouping. |
| Cell | `(rule ID, rule generation, output series, evaluation boundary)`. Range and alignment come from the rule; a sample may describe an instant rather than an interval. |
| Output epoch | The interval over which the integrator's own cumulative representation shares a start. Its start need not be any source's start. |

Use the existing [metric identity helpers][helpers] as a guide to the OTAP
hierarchy, not as persistent keys. Canonicalize attribute ordering and
compare full typed keys on hash matches. Neither Arrow row IDs nor transport
request IDs identify a series. A metric description, numeric representation
and a histogram point's bucket layout are not identity fields. Validate
arithmetic and layout compatibility explicitly.

Accept mixed delta and cumulative streams; their descriptors distinguish
input representations and [Resolve](resolution.md) normalizes both. On
capable links, sending two representations of the *same* coverage is not
permission to count it twice. Output temporality belongs to a [reader]:
two readers may produce cumulative and delta output from the same commit.

A versioned rule binds selection, output descriptor, grouping keys, natural
or explicit aggregation, clock grid, boundary/late policy and limits.
Persist its effective meaning. Changing writer designation, projection or
allocation policy requires a new rule generation or an explicit migration.
A reader's temporality choice does not start a generation.

## Coordinates: similar names, different promises

| Coordinate | Meaning |
| --- | --- |
| `A`, `C` | Instance input ordinals. `A` is durably accepted through; `C <= A` is incorporated in the published evaluation. The decision marker itself has an ordinal. |
| `K` | First raw **segment** still needed by any rule group for recovery. One instance bookmark, inclusive. |
| `P` | Instance commit sequence within `(writer, incarnation)`. One head and one publication stream; a reader token adds writer and incarnation. Rule edits do not reset `P`. |
| `S` | Event-time sealed-through boundary per rule group. Each seal records its local input cut; expected intervals can have gaps. |
| Optional publication frontier | For a follower of whole publications only, the highest contiguous durably accepted upstream `P` per writer/incarnation at local cut `C`. Ordinary regional OTAP input needs no such frontier. |

A new writer incarnation is needed when durable identity/state is lost.
The [commit](commits.md) atomically names group generations and their seals;
the [publication protocol](publication.md) projects its public contents
without exposing local disk positions or private state.

[entities]: https://github.com/open-telemetry/opentelemetry-specification/pull/5361
[helpers]: ../../crates/core-nodes/src/processors/temporal_reaggregation_processor/identity.rs
[reader]: readers.md
