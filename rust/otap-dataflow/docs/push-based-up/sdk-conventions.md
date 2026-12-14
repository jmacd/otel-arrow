# SDK identity and liveness conventions

Participating applications use standard OTel SDKs and OTLP export. The
application supplies identity and periodic evidence; discovery supplies the
descriptions. This is a proposed producer convention, not a requirement that
all existing SDKs emit a heartbeat by default.

## Identity contract

The **expected subject** is an SDK slot that the roster can name even before
its process starts. In a one-SDK-per-pod job, match within the trusted tenant
and cluster by `k8s.pod.uid`. Where multiple SDKs are expected per pod, declare
a discriminator visible to both sides, such as container name for one SDK per
container. If a provider cannot distinguish slots, report the unsupported
mapping rather than claiming an SDK count at that granularity.

The **writer** identifies a running incarnation of the subject. Preserve the
identity and epoch needed to distinguish a restart from a second contribution.
Carry identifying resource attributes on metrics, traces and logs so their
readers can use the same roster. A job name, IP, mutable resource description,
or SDK-generated identifier unknown to discovery cannot alone identify an
expected slot. Scope matches by authenticated tenant.

## Reporting contract

Declare a periodic liveness instrument (heartbeat or uptime), its cadence and
the rule's allowed silence. A fresh heartbeat qualifies directly. An uptime
policy uses advancing observations from the same incarnation; configure the
observation window and tolerance instead of testing a rate for exact equality.
Evaluate freshness using observation time. An idle tracer owes no spans, and
an old buffered export arriving now is not proof of life now.

## Acceptance

Two instrumented containers in one pod can contribute two when both slots are
declared. Restart one container under the same slot: old and new processes do
not count twice and uptime is not differenced across the restart. Reuse the
pod name with a new UID: old evidence cannot satisfy the new pod's deadline.
