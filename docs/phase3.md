# OTel-Arrow Phase 3

Status: DRAFT 12/16/2026

## Background

In Phase 1 of the project, we developed the OTAP protocol and built
the OTel-Arrow Exporter and Receiver components in the OpenTelemetry
Collector `-contrib` repo.

In Phase 2 of the project, we developed the OTel-Arrow Dataflow Engine (DFE)
with a new column-oriented architecture for data transport in
OpenTelemetry. We committed not to refer to this project as a "Rust
Collector."

## Goals

In Phase 3 of the project, our goals for the protocols are to:

- Stabilize the OTAP specification for specific OTLP versions
- Establish field-for-field compatibility with OTLP
- Formalize a process for OTAP to track future OTLP releases
- Establish conventions for using OTLP and OTAP together in receivers and exporters
- Establish conventions for sending OTAP over non-gRPC HTTP connections
- Establish conventions for sending OTAP as Parquet files

For the OTel-Arrow Dataflow Engine, our goals are to:

- Reach a minimum level of completeness for core components (T.B.D.)
- Define stability requirements for configuration structs and select APIs
- Enable OTel-Arrow DFE to run Go processors compiled to WebAssembly
- Release v1.0 of OTel-Arrow DFE with a major versioning policy (T.B.D.)

We propose a new side-by-side Collector build using Go, Rust, or both:

- Align the features of core components across both repos
- Preserve the OpenTelemetry Collector's "high-level" configuration model
- Preserve the DFE's "low-level" configuration model
- Update the Collector `ocb` tool to build combined images
- Enable `ocb` to package WebAssembly components
- Enable the Collector to translate its configuration to DFE's format
  when possible so users can run either engine with the same configuration
- Provide AI-assisted CLI tools for cases where automatic configuration
  translation is not possible

At last, we will be able to refer to OTel-Arrow DFE as OpenTelemetry's
Rust Collector.

## Outline

Here are our commitments for the protocol, the OTel-Arrow DFE, and the new
Collector partnership.

### OTel-Arrow acceptance (step 1)

We propose that the OpenTelemetry community formally accept the
OpenTelemetry Arrow Protocol (OTAP) as an officially supported
equivalent representation of its data model.

The [OTAP specification][OTAP_SPEC] will relocate alongside the OTLP
specification in OpenTelemetry's documentation. This proposal adds no
OpenTelemetry SDK requirements.

[OTAP_SPEC]: https://github.com/open-telemetry/otel-arrow/blob/main/docs/otap-spec.md

#### OTAP protocol stabilization

To stabilize OTAP, we will develop a repository of golden test data
with matching OTLP and OTAP representations in human-readable files.
We will use this data set to establish compliance for the two
`otel-arrow` reference implementations.

We will use a YAML representation for the golden data. Golden data may
include any of the OTAP, OTLP, and JSON representations for testing
round trips; including two or more representations will enforce
specific encodings.

#### Versioning the OTAP specification

The current OpenTelemetry Protocol version is 1.12. Not every
change in the specification adds new fields to the protocol, but many
do. OTAP development began in 2023 using OpenTelemetry
Protocol version 1.0 as its baseline.

To reach stability, the OTAP reference implementations must support
the full OTLP v1.12 feature set for logs, traces, and metrics. We will
use OTLP version numbers for OTAP versions, so the first stable OTAP
release will be v1.12.

OTAP implementations are required to correctly handle earlier versions
of OTLP. Therefore, OTAP v1.0 refers to the projection of OTLP v1.0
fields into OTAP v1.12. Future 1.x versions of OTLP and OTAP will
continue to use matching minor version numbers, but the two can use
patch version numbers independently.

#### Establish a maintenance promise

OpenTelemetry promises to maintain its protocol-translation reference
implementations, as these are the basis of its Rust and Go pipelines.
This lets OpenTelemetry users confidently use either OTLP or OTAP,
knowing that consumers can reliably receive the data and translate it
into their preferred format.

The two `otel-arrow` reference implementations of OTAP are required to
perform ongoing round-trip equivalence testing for all combinations of
OTAP and OTLP, exporter and receiver, Go and Rust. The compatibility
and maintenance promise lifetimes are T.B.D.

OpenTelemetry maintainers for the OTAP reference implementations take
responsibility for helping maintain and improve Apache Arrow libraries in
their respective ecosystems.

#### Mixing OTLP and OTAP

OTAP was designed to complement OTLP in pipeline receivers and
exporters. It uses:

- gRPC service definitions
- OTLP's standard gRPC network port
- The `BatchArrowRecords` protobuf message, a bundle of Arrow IPC
  stream fragments corresponding to an OTLP export request for logs,
  traces, or metrics

We propose that OpenTelemetry adopt the name `otel` for its common
HTTP and gRPC receiver and exporter. The `otel_receiver` and
`otel_exporter` will support a choice of OTLP or OTAP over HTTP or
gRPC using standard configuration idioms. We recommend receiving
OTAP on the same port as OTLP using the same configuration. These
components need not implement protocol negotiation, such as automatic
upgrades or downgrades. We will maintain the legacy names `otlp` and
`otel_arrow` as aliases.

#### OTAP/HTTP

OTAP was never specified for use over HTTP. This is a result of
designing for streaming transport.

We will add an OTAP specification for transport over HTTP. Each signal
will have an Arrow-specific path (e.g., `/v1/otap/logs/`). Each
request will use the `BatchArrowRecords` format for the corresponding
signal.

For parity with unary OTLP export requests, we may introduce unary
gRPC service definitions for sending OTAP without streaming. For
example, gRPC methods named `SingleTraces`, `SingleMetrics`, and
`SingleLogs` would correspond to the OTAP/HTTP methods.

#### OTAP/Parquet

We will specify two standard methods of transporting OpenTelemetry
data using Parquet files. OTel-Arrow DFE's Parquet exporter will
support both modes:

1. Multi-file OTAP: In this mode, the underlying OTAP record batches
   are widened into Parquet columns with a 32- or 64-bit row space.
   The resulting Parquet files mirror the OTAP representation for
   each signal. This export path will provide limited configuration
   because it is a straight projection.
2. Wide-event OTAP: In this mode, the aggregate schema is fully
   resolved as a single-table view of an input signal. In this
   representation, hierarchical elements of the protocol are projected
   into a flat column namespace. This will establish a column-naming
   convention for mapping OpenTelemetry data into a flat namespace
   while preserving enough information to reverse the mapping.

Neither exporter path is required to provide a corresponding receiver,
except as needed for testing.

The OTAP/Parquet protocol will be versioned separately from OTAP and
OTLP; this effort aims to specify OTAP/Parquet version 1.0.

### OTel-Arrow DFE milestones (step 2)

Our goal is to release DFE v1.0 in 2027.

Here are some of the things we believe are required.

#### Core component completeness

We need a set of primitive DFE nodes in the core that supports a wide
range of uses and covers the following OpenTelemetry Collector components:

- OTLP/OTAP exporter and receiver
- Prometheus receiver
- File log receiver
- Host metrics receiver
- Transform processor with OTTL support
- Resource enrichment processor
- Queue and batch processor with a persistent storage option
- OpAMP controller
- Common authorization provider implementations

These implementations will be required to know their counterparts in
the OpenTelemetry Collector. Each will support conditional translation
of the Collector's configuration into its own, enabling automatic
translation from high-level to low-level configuration.

#### Go Collector components in WebAssembly

The Go toolchain has good WebAssembly support. The `ocb` tooling
described below will offer an option to compile OpenTelemetry Collector
processor components and include them in an image bundled with DFE.

For a standard or custom processor built against the
[go.opentelemetry.io/collector/processor][GOPROCESSOR] API, we are
considering two approaches:

- **Synchronous shim:** Where performance is not a major concern,
  the DFE payload will be unmarshaled into the Collector's
  signal-specific `pdata` type. A goroutine will dispatch a chain of
  Go processors by calling the first component's signal-specific
  consume method.
  The last processor's `next` consumer will receive requests, marshal
  them as OTLP bytes, and return them to DFE. The shim will be
  compiled to use a corresponding WebAssembly guest API.
- **High-level engine:** DFE supports a high-level interface with
  common methods that operate on DFE's `PData` type implemented by
  the host. See the [guest SDK interface definition][WASMGUEST].

Go modules can opt in to the second approach. We envision `ocb`
support for checking a Collector configuration. For example, if the
Rust Transform processor's OTTL implementation correctly parses and
validates an OTTL configuration, it will be selected for performance
reasons; otherwise, the Go OTTL processor will be built using the
synchronous shim method and provided instead.

[GOPROCESSOR]: https://pkg.go.dev/go.opentelemetry.io/collector/processor
[WASMGUEST]: https://github.com/open-telemetry/otel-arrow/blob/main/rust/otap-dataflow/crates/wasm-guest-sdk/wit/plugin.wit

#### Stability and versioning policy for DFE

We commit to a weekly or biweekly cadence for releasing DFE base
images. These images will be used in the OpenTelemetry Collector
release process when DFE is selected or auto-configured.

We expect to make liberal use of major version numbers to advance the
state of the code, following practices we see in the Rust community
(e.g., Arrow-Rust).

OpenTelemetry has adopted "stable by default" policies everywhere. DFE
needs a way for users to opt in to features before they stabilize
and easily recognize the risk of breaking changes.

This commitment extends only to the binary artifact and its
configuration model.

We limit our API stability promises to high-value interfaces that are
typically exposed to third parties. For example, the
`otel-arrow-dfe-pdata-views` crate supports interpreting OTLP bytes
through an iterator interface. This interface needs to stabilize so
that its iterators can be passed to other stable interfaces.

### Side-by-side Collector (step 3)

Our goal is to be able to refer to OTel-Arrow DFE as OpenTelemetry's
Rust Collector by making it a part of the Collector's build and
release process. With support for both engines, OpenTelemetry Collector
users will be able to choose the implementation that best meets their
requirements.

At the core of this proposal, we believe:

- Maintainers and approvers for the Collector and OTel-Arrow DFE will work
  together on releases
- The `ocb` tool will move to [`opentelemetry-collector-releases`][OTCRELEASES]
- The [`ocb` tool for building Collector images][OCB] will be extended
  to build DFE images

[OCB]: https://github.com/open-telemetry/opentelemetry-collector/blob/main/cmd/builder/README.md
[OTCRELEASES]: https://github.com/open-telemetry/opentelemetry-collector-releases/blob/main/README.md

#### Preserving the Collector's high-level configuration

The machinery described here makes it possible to use DFE
when it is capable of translating high-level core component
configuration into its own configuration.

The `ocb` tool will be extended with new flags:

- `--validate_config=${EXAMPLE}`: `ocb` will build the Collector and
  then require it to parse and validate the supplied configuration
  using the Collector's syntax. Users may provide a dummy configuration.
- `--exclusive_config=${EXAMPLE}`: When `ocb` knows the configuration
  is exclusive, it produces errors for unused components after
  validation.

Selecting WebAssembly features will enable DFE's optional WebAssembly
runtime. The engine can be selected from within the build manifest,
giving the user a way to require one implementation or the other.

```yaml
dist:
  engine: auto # go|rust|mixed
```

The `ocb` tool will create a binary and/or container image using the
OTel-Arrow DFE `df_engine` executable built with selected features.
The `dist.engine` setting can be `go` or `rust` to restrict the choice
of engine. The `mixed` option builds both binaries in one container
image. The `auto` option selects what to build based on the listed
components.

#### Preserving DFE's low-level configuration

When DFE is built through `ocb`, the build manifest can specify which
input configuration models are supported.

```yaml
config_styles:
 - collector  # high-level input
 - dfe        # low-level input
```

Each engine is expected to support its native configuration style.
When building DFE, the `collector` style is optional; this allows the
user to opt out of high-level configuration support.

#### Packaging WebAssembly components

The Collector has already gone beyond releasing pure Go applications.
We envision Collector releases that bundle specific versions of
OpenTelemetry eBPF Instrumentation (OBI).

We will extend `ocb` for WebAssembly components. T.B.D.

#### Automatic engine selection

When a DFE-based or mixed Collector is built with support for
high-level configuration, the container image includes the Go code
that parses the configuration, builds the service graph, and
constructs the two-process pipeline.

In `auto` mode, when the build includes matching Go and Rust components
for conditional use, a starter process parses and validates the
configuration at runtime to select the engine.

In `mixed` mode, the starter process must connect pipelines across
process boundaries using an OTLP/gRPC channel private to the two
processes.

#### AI-assisted configuration translation

When Collector users want to migrate from the Go Collector to the Rust
Collector but the Rust component cannot validate the Go configuration,
their AI agents will be able to assist. We will extend the Collector
and DFE command-line interfaces so agents can explore each engine's
features and configuration model and translate between high-level
and low-level configurations.

## Summary

OpenTelemetry users will be able to combine the best features of both
pipeline engines. The Go implementation will be chosen where
programming ease is prized, typically in low-volume scenarios. The
Rust implementation will be chosen when it is able to provide all the
required features and components. WebAssembly implementations and
mixed Go/Rust implementations will come together.

## Next steps

Discuss this with the OpenTelemetry Collector community.

Discuss this with the OTel-Arrow community.

Discuss this with the OpenTelemetry TC, GC, and SDK maintainers.

If we all agree, open an issue in `open-telemetry/community` and a PR
with this text as the OTel-Arrow Phase 3 project definition. Laurent,
Trask, Reiley, and I will co-sign. Then, make announcements!
