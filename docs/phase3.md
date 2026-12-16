# OTel-Arrow Phase 3

Status: DRAFT 12/16/2026

## Background

In Phase 1 of the project, we developed the OTAP protocol and built
the OTel-Arrow Exporter and Receiver components in the OpenTelemetry
Collector `-contrib` repo.

In phase 2 of the project, we developed the OTel-Arrow Dataflow Engine
with a new column-oriented architecture for data transport in
OpenTelemetry. We committed not to refer to this project as a "Rust
Collector".

## Goals

In phase 3 of the project, considering protocols:

- Stabilize the OTAP protocol specification matching specific OTLP versions
- Establish field-for-field compatibility with OTLP
- Formalize a process for OTAP to track future OTLP releases
- Establish conventions for mixed-use of OTLP and OTAP in receivers and exporters
- Establish conventions for sending OTAP over non-gRPC HTTP connections.
- Establish conventions for sending OTAP as Parquet files.

Considering the OTel-Arrow Dataflow Engine:

- Core components reach minimum completeness (T.B.D.)
- Stability requirements defined for configuration structs and limited APIs
- OTel-Arrow DFE can run Golang processors compiled in WebAssembly
- Release v1.0 of OTel-Arrow DFE with a major versioning policy (T.B.D.)

Proposing a new Side-by-side Collector build from Go and/or Rust:

- Core components in both repos have good feature correspondence
- Preserve the OpenTelemetry Collector's "high-level" configuration model
- Preserve the DFE's "low-level" configuration model
- Update the Collector `ocb` tool to build combined images
- The `ocb` tool can package WebAssembly components
- Collector conditionally translates its configuration model into DFE's
  able to use Go and Rust engines with Collector's configuration model
- AI-assisted configuration-translation CLI tools for cases where automatic
  translation is not possible.
  
At last, we will be able to refer to OTel-Arrow DFE as OpenTelemetry's
Rust Collector.

## Outline

Here are the things we will do, following the paragraphs above:
commitments for the Protocol, the OTel-Arrow DFE, and the new
Collector partnership.

### OTel-Arrow acceptance (step 1)

We propose the OpenTelemetry community should formally accept
"OpenTelemetry-Arrow Protocol" a.k.a. OTAP as an officially supported
equivalent representation of its data model.

The [OTAP specification][OTAP_SPEC] will relocate alongside the OTLP
specification in OpenTelemetry's documentation. This proposal adds no
OpenTelemetry SDK requirements.

[OTAP_SPEC]: https://github.com/open-telemetry/otel-arrow/blob/main/docs/otap-spec.md

#### OTAP protocol stabilization

To stabilize OTAP, we will develop a repository of golden test data,
used to express human-readable files of matching OTLP and OTAP. This
data set will be used to establish compliance of for the two
`otel-arrow` reference implementations.

We will use a YAML representation for the golden data. Golden data may
include any of the OTAP, OTLP, and JSON representations for testing
round trips; including two or more representations will enforce
specific encodings.

#### Versioning the OTAP specification

The current OpenTelemetry Protocol version is 1.12. Not not every
change in the specification adds new fields in the protocol, but many
do, and OTAP development began during 2023 using OpenTelemetry
Protocol version 1.0 as its baseline.

To reach stability, the OTAP reference implementations must completely
support v1.12 OTLP feature set for Logs, Traces, and Metrics. We will
use OTLP version numbers for OTAP versions, so the initial OTAP v1
will be 1.12. 

OTAP implementations are required to correctly handle earlier versions
of OTLP; therefore OTAP v1.0 refers to the projection of OTLP v1.0
fields into OTAP v1.12. For the future, new 1.x versions of OTLP and
OTAP will continue using matching minor version number, note however
the two can use patch version numbers independently.

#### Establish a maintenance promise

OpenTelemetry promises to maintian its protocol-translation reference
implementations, as these are the basis of its Rust and Go pipelines.
The purpose of this is that OpenTelemetry users can confidently use
either OTLP or OTAP knowing that consumers can reliably receive that
data and translate it into a form they prefer to recognize.

The two `otel-arrow` reference implementations of OTAP are required to
perform ongoing round-trip equivalence testing for all combinations of
OTAP and OTLP, exporter and receiver, Go and Rust.  The compatibility
and maintenance promise lifetimes are T.B.D.

OpenTelemetry maintainers for the OTAP reference implementations take
responsibility to help maintain and improve Apache Arrow libraries in
their respective ecosystems.

#### Mixing OTLP and OTAP

The OTAP protocol was designed as a complement to OTLP in pipeline
receivers and exporters, seamlessly:

- Use of gRPC service definitions
- Use of OTLP's standard gRPC network port
- Use of `BatchArrowRecords` protobuf message correspondiing with
  Logs, Traces, and Metrics service export request (a bundle of Arrow
  IPC stream fragments).

We propose OpenTelemetry adopt a new name for its common HTTP and gRPC
exporter and receiver, these which support combined OTLP and
OTAP. These components are not required to implement automatic upgrade
or downgrade, forms of protocol negotiation, merely that we recommend
receiving OTAP on the same port as OTLP using the same
configuration. We propose to name this the `otel` receiver, as in
`otel_receiver` and `otel_exporter` which support a choice of OTLP and
OTAP, HTTP and gRPC with standard configuration idioms. We will
maintain aliases for the legacy names `otlp` and `otel_arrow` used before
this combination.

#### OTAP/HTTP

OTAP was never specified for use over HTTP. This is a result of
designing for streaming transport.

We will add an OTAP specification for trasport over HTTP. Each signal
will receive an Arrow-specific path (e.g. `/v1/otap/logs/`). Each
request uses the `BatchArrowRecords` format and the corresponding
signal.

Optionally, we may introduce unary gRPC service definitions
corresponding with the unary OTLP export requests for parity, for
example gRPC methods named SingleTraces, SingleMetrics, SingleLogs for
sending OTAP without streaming, corresponding with the OTAP/HTTP
methods.

#### OTAP/Parquet

We will specify two standard methods of transporting OpenTelemetry
data using Parquet files. There are two modes, and OTel-Arrow DFE's
Parquet exporter will support both:

1. Multi-file OTAP: In this mode, the underlying OTAP record batches
   are widened into Parquet columns with a 32- or 64-bit row-space,
   hence Parquet files mirroring the OTAP representation, belonging to
   specific signals. This export path will provide limited
   configuration, because it is a straight projection.
2. Wide-event OTAP: In this mode, the aggregate schema is fully
   resolved as a single-table view of an input signal. In this
   representation, hierarchical elements of the protocol are projected
   into a flat column namespace. This will establish a column-naming
   convention for mapping OpenTelemetry data into a flat namespace
   while preserving the enough information to be reversible.
   
Neither exporter path is required to provide a corresponding receiver,
except as needed for testing.

The OTAP/Parquet protocol will be vesioned separately from OTAP and
OTLP; this effort aims to specify OTAP/Parquet version 1.0.

### OTel-Arrow DFE milestones (step 2)

Our goal is declare a v1.0 of DFE during 2027.

Here are some of the things we believe are required.

#### Core component completeness

There is a reasonable and sufficient set of primitive DFE nodes in the
core that supports wide utility and good coverage of core and
OpenTelemetry Collector components, including:

- OTLP/OTAP exporter and receiver
- Prometheus receiver
- File log receiver
- Host metrics receiver
- Transform processor including OTTL
- Resource enrichment processor
- Queue and Batch processor with persistent storage option
- OpAmp controller supported
- Common authorization provider implementations

These implementations will be required to know their counterparts in
the OpenTelemetry Collector. Each will support conditional translation
of the Collector's configuration into its own, thereby supporting the
automatic translation from high-level configuration into low-level
configuration.

#### Golang Collector components in WebAssembly

The Golang toolchain has good WebAssembly support. The `ocb` tooling
described below supports an option to compile OpenTelemetry Collector
processor components and include them in an image bundled with DFE.

To build a standard or custom processor built against the
[go.opentelemetry.io/collector/processor][GOPROCESSOR] API, consider
the following options.

There are several means of implementation available. This is evaluated
as:

- **Synchronous shim:** Where efficiency or performance are not a
   major concern, the DFE payload will be unmarshaled as the
   Collector's signal-specific PData type: a Goroutine will dispatch a
   chain of Golang processor's by calling the first component's
   Consume method. The last processor's `next` consumer will receive
   requests, marshal them as OTLP bytes and return them to DFE.
   This will be compiled to use a corresponding WebAssembly guest API.
- **High-level engine:** DFE supports a high-level interface with
   common methods that operate over DFE's PData type implemented by
   the host. See the [guest SDK interface definition][WASMGUEST].
   
Go modules can opt-in to the second approach. We envision `ocb`
support for checking a collector configuration. For example, if the
Rust Transform processor's OTTL implementation correctly parses and
validates an OTTL configuration, it will be selected for performance
reasons; otherwise, the Golang OTTL processor will be built using the
synchronous shim method and provided instead.

[GOPROCESSOR]: https://pkg.go.dev/go.opentelemetry.io/collector/processor
[WASMGUEST]: https://github.com/open-telemetry/otel-arrow/blob/main/rust/otap-dataflow/crates/wasm-guest-sdk/wit/plugin.wit

#### Stability and versioning policy for DFE

We commit to a weekly or bi-weekly cadence for releasing DFE base
images. These images will be used in the OpenTelemetry Collector
release process when DFE is selected or auto-configured.

We expect to make liberal use of major version numbers to advance the
state of the code following practices we see in the Rust community
(e.g., Arrow-Rust).

OpenTelemetry has adopted "stable by default" policies everywhere. DFE
needs a solution for enabling opt-in features before they stabilize,
where users can easily recognize the risk of breaking changes.

This commitment extends only to the binary artifact and its
configuration model.

We make limited API stability promises, those high-value interfaces
that are typically exposed to a third-party. For example, the
`otel_arrow_dfe_pdata_views` crate supports interpreting OTLP bytes
through iterator interface; this needs to stabilize so can be passed
into other stable interfaces.

### Side-by-side Collector (step 3)

Our goal is to be able to refer to OTel-Arrow DFE as OpenTelemetry's
Rust Collector by making it a part of the Collector's build and
release process. By supporting both Collector and OTel-Arrow DFE
combined, OpenTelemetry Collector users will have their choice of the
best available implementation meeting their requirements.

At the core of this proposal, we believe:

- Maintainers and approvers for Collector and OTel-Arrow DFE will work
  together on release
- The `ocb` tool migrates into [`opentelemetry-collector-releases`][OTCRELEASES]
- The [`ocb` tool for building Collector images][OCB] will be extended
  to building DFE images.

[OCB]: https://github.com/open-telemetry/opentelemetry-collector/blob/main/cmd/builder/README.md
[OTCRELEASES]: https://github.com/open-telemetry/opentelemetry-collector-releases/blob/main/README.md

#### Preserving Collector's high-level configuration

The machinery described here makes it possible to use the DFE engine
when it is capable of translating high-level core component
configuration into its own configuration.

The `ocb` tool will be extended with new flags:

- `--validate_config=${EXAMPLE}`: in the same syntax as
  Collector, `ocb` will build the collector and then require it to
  parse and validate this configuration. Users may provide a dummy
  configuration.
- `--exclusive_config=${EXAMPLE}`: When `ocb` knows the configuration
  is exclusive, it produces errors for unused components after
  validation.

WebAssembly features will enable optional DFE features for the WASM
runtime. The engine can be selected from within the build manifest,
giving the user a way to require one implementation or the other.

```yaml
dist:
  engine: auto # go|rust|mixed
```

The `ocb` tool will create an binary and/or container image using the
OTel-Arrow DFE `df_engine` executable built with selected features.
The `dist.engine` setting can be `go` or `rust` to restrict the choice
of engine. The `mixed` option builds both binaries in one container
image. The `auto` option builds the correct option based the listed
components. 

#### Preserving DFE's low-level configuration

When DFE is built through `ocb`, there is an option to control which
input configuration models are supported, configured in the build
manifest.

```yaml
config_styles:
 - collector  # high-level input
 - dfe        # low-level input
```

Each engine is expected to provide their native configuration style.
When building the DFE engine, the `collector` style is optional; this
allows the user to opt-out of high-level configuration support.

#### Packaging WebAssembly components

The Collector has already extended beyond releasing
pure Go applications, we see it extending into bundling of
version-specific OpenTelemetry eBPF Instrumentation (OBI). 

We will extend `ocb` for WebAssembly components. T.B.D.

#### Automatic engine selection

When a DFE-based or a mixed Collector is built with support for the
high-level configuration, the necessary Go-based support is built into
the container image; this that parses the configuration, builds the
service graph and constructs the two-process pipeline.

In the `auto` mode, when matching Go and Rust components are provided
in the build for conditional use, the runtime is selected at runtime
by parsing and validating the configuration through a starter process.

In the `mixed` mode`, the starter process is required to connect
pipelines across process boundaries. This is done using a OTLP/gRPC
channel over a channel that is private to the pair of processes.

#### AI-assisted configuration translation

When Collector users want to migrate from the Go Collector to the Rust
Collector but the Rust component cannot validate the Go configuration,
a user's AI agent will be able to assist. The Collector and DFE
command-line interfaces will be extended with support for agents to explore
the features and configuration model supported by both engines and translate
between the low- and high-level configuration models.

## Summary

OpenTelemetry users will be able to combine the best features both
pipeline engines. The Golang implementation will be chosen where
programming ease is prized, typically in low-volume scenarios. The
Rust implementation will be chosen when it is able to provide all the
required features and components. WebAssembly implementations and
mixed Go/Rust implementations will come together.

## Next steps

Discuss this with OpenTelemetry Collector community.

Discuss this with OpenTelemetry-Arrow community.

Discuss this with OpenTelemetry TC and GC and SDK maintainers.

If we all agree, open a open-telemetry/community issue and a PR with
this text as the OTel-Arrow Phase3 project definition. I, Laurent,
Trask, and Reiley will co-sign. Then, make announcements!
