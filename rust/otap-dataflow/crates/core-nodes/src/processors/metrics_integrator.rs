// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Raw journal records for the first, single-rule local integrator. A local
//! cutoff closes the input prefix immediately before its own ordinal. It
//! records an event-time boundary, not a claim of upstream completeness.

mod checkpoint;
mod counter_pane;
mod epochs;
#[cfg(feature = "metrics-integrator")]
mod factory;
#[cfg(feature = "metrics-integrator")]
pub use factory::{METRICS_INTEGRATOR_FACTORY, METRICS_INTEGRATOR_URN};
mod journal;
mod leases;
mod processor;
mod regional;
pub use checkpoint::{
    CounterCheckpoint, CounterCommit, CounterPoint, CounterReadLease, CounterReader,
    CounterSnapshot, CounterSourceConfig, CounterTemporality, FirstCounter, PushReaderEdit,
    PushReaderGuard, PushReaderStatus,
};
pub use counter_pane::CounterRule;
pub use epochs::{
    CounterContributor, CounterEvidence, CounterTimeout, CounterTimeoutBatch, CounterTimeoutCursor,
    CounterTimeoutView, MissingCounter, PublishedServiceCounters, ServiceCounterPublisher,
    ServiceCounterReadLease, ServiceCounterReader, ServiceCounterTotal, ServiceCounterWindow,
    StrictServiceConfig,
};
pub use journal::InputJournal;
#[cfg(feature = "http-pull")]
pub(crate) use journal::check_instance;

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::{Arc, LazyLock};
use std::time::SystemTime;

use arrow::array::{Array, AsArray, RecordBatch, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, UInt64Type};
use otel_arrow_dfe_pdata::otap::{Metrics, OtapBatchStore};
use otel_arrow_dfe_pdata::proto::opentelemetry::arrow::v1::ArrowPayloadType;
use otel_arrow_dfe_quiver::record_bundle::{
    BundleDescriptor, PayloadRef, RecordBundle, SchemaFingerprint, SlotDescriptor, SlotId,
};
use otel_arrow_dfe_quiver::segment::ReconstructedBundle;

use super::durable_buffer_processor::bundle_adapter::{
    INTEGRATOR_INPUT_SLOT, OtapRecordBundleAdapter, slot_to_payload_type,
};

/// One-based position in one store incarnation's logical input stream.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct InputOrdinal(pub NonZeroU64);

impl InputOrdinal {
    /// The first input of a newly created incarnation.
    pub const FIRST: Self = Self(NonZeroU64::MIN);

    /// Position of the next record, or `None` when the ordinal space is exhausted.
    #[must_use]
    pub fn next(self) -> Option<Self> {
        self.0.checked_add(1).map(Self)
    }
}

/// An observation batch or a clock decision for the fixed local rule.
#[derive(Debug, PartialEq)]
pub enum LocalInput {
    /// Native OTAP metrics, including their dependent tables.
    Metrics(Metrics),
    /// An evaluation cutoff chosen at admission and reused verbatim on replay.
    Cutoff {
        /// Event-time boundary in Unix nanoseconds.
        boundary_unix_nano: u64,
    },
}

/// Failure to admit or recover a contiguous stream of local inputs.
#[derive(Debug, thiserror::Error)]
pub enum JournalError {
    /// The record shape or version is unsupported.
    #[error("invalid integrator input: {0}")]
    Invalid(&'static str),
    /// A regional group conflicted with accepted points or exceeded the rule's
    /// limits. No part of it was submitted to Quiver.
    #[error("regional input refused: {0}")]
    RejectedRegionalInput(#[source] Box<JournalError>),
    /// Selected cumulative input was refused before raw admission.
    #[error("service input refused: {0}")]
    RejectedServiceInput(#[source] Box<JournalError>),
    /// The current rollover must retain raw input rather than lose a predecessor.
    #[error("service recovery seed exceeds private checkpoint budget")]
    ServiceSeedLimit,
    /// Missing, repeated or reordered logical input.
    #[error("expected integrator input ordinal {expected:?}, found {found}")]
    Ordinal {
        /// Next position required by the reader.
        expected: InputOrdinal,
        /// Position found in the raw record.
        found: u64,
    },
    /// A table is outside the native metrics slot map.
    #[error("unexpected integrator metric slot {0:?}")]
    UnexpectedSlot(SlotId),
    /// OTAP rejected a restored metrics table.
    #[error(transparent)]
    Metrics(#[from] otel_arrow_dfe_pdata::error::Error),
    /// A Quiver admission, open or finalization failed.
    #[error(transparent)]
    Storage(#[from] otel_arrow_dfe_quiver::QuiverError),
    /// Storage failed without confirming that the submitted ordinals remain free.
    #[error("uncertain input admission; resume the journal before retrying: {0}")]
    UncertainAdmission(#[source] otel_arrow_dfe_quiver::QuiverError),
    /// The retained segment or bundle could not be read.
    #[error(transparent)]
    Read(#[from] otel_arrow_dfe_quiver::SubscriberError),
    /// The reserved raw space cannot accommodate the configured WAL and segments.
    #[error(transparent)]
    Budget(#[from] otel_arrow_dfe_quiver::BudgetConfigError),
    /// The blocking replay scan did not finish.
    #[error("integrator journal scan failed: {0}")]
    Scan(#[from] tokio::task::JoinError),
    /// A submitted group may already have reached durable storage.
    #[error("uncertain integrator input position; drop the writer and resume the journal")]
    RecoveryRequired,
    /// An evaluation checkpoint could not be written or read.
    #[error("integrator checkpoint I/O: {0}")]
    CheckpointIo(#[from] std::io::Error),
    /// Quiver could not encode or verify the checkpoint segment.
    #[error(transparent)]
    CheckpointSegment(#[from] otel_arrow_dfe_quiver::SegmentError),
    /// The checkpoint manifest could not be encoded or decoded.
    #[error("integrator checkpoint manifest: {0}")]
    Manifest(#[from] serde_json::Error),
    /// The head is durable, but its raw bookmark update requires recovery.
    #[error("commit {sequence} is published; resume to reconcile its raw bookmark: {source}")]
    PublishedRetention {
        /// Already published commit sequence.
        sequence: u64,
        /// Error from the bookmark durability barrier.
        #[source]
        source: otel_arrow_dfe_quiver::QuiverError,
    },
    /// The head is durable, but retirement of unreferenced range files failed.
    #[error("commit {sequence} is published; resume to reconcile its service ranges: {source}")]
    PublishedRangeRetention {
        /// Already published commit sequence.
        sequence: u64,
        /// Failure after the head's durability barrier.
        #[source]
        source: std::io::Error,
    },
    /// The caller's snapshot token belongs to a different store incarnation.
    #[error(
        "counter snapshot belongs to incarnation {requested}, not the open incarnation {current}"
    )]
    SnapshotIncarnation {
        /// Incarnation in the requested token.
        requested: u128,
        /// Incarnation of the open instance.
        current: u128,
    },
    /// A checkpoint replacement has not been confirmed. Resume after an ambiguous failure.
    #[error("checkpoint publication is unresolved")]
    PublicationUnresolved,
    /// Publishing another window would evict a delta still owed to the push reader.
    #[error("push reader is at the retained window limit")]
    PushReaderLag,
    /// The writer that supplied this reader handle has closed.
    #[error("snapshot reader is closed; bind to the open instance")]
    ReaderClosed,
    /// All of this instance's read slots are in use.
    #[error("snapshot read limit reached ({limit} active leases)")]
    ReadLimit {
        /// Shared limit across all handles for this writer.
        limit: u16,
    },
    /// An as-of read requested a commit older than the retained snapshots.
    #[error("counter commit {requested} expired; earliest available commit is {earliest}")]
    HistoryExpired {
        /// Requested commit within this incarnation.
        requested: u64,
        /// Oldest retained commit.
        earliest: u64,
    },
}

static HEADER_SCHEMA: LazyLock<Arc<Schema>> = LazyLock::new(|| {
    Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("input_ordinal", DataType::UInt64, false),
            Field::new("local_cutoff_unix_nano", DataType::UInt64, true),
        ],
        HashMap::from([("metrics_integrator.input.version".into(), "1".into())]),
    ))
});
static HEADER_FINGERPRINT: LazyLock<SchemaFingerprint> =
    LazyLock::new(|| *blake3::hash(b"metrics_integrator.local_input.v1").as_bytes());
fn clock_schema(version: &str) -> Arc<Schema> {
    let mut fields = HEADER_SCHEMA.fields().to_vec();
    fields.extend(
        ["receipt_unix_nano", "inactivity_timeout_nano"]
            .map(|name| Arc::new(Field::new(name, DataType::UInt64, false))),
    );
    Arc::new(Schema::new_with_metadata(
        fields,
        HashMap::from([("metrics_integrator.input.version".into(), version.into())]),
    ))
}
static CLOCK_SCHEMA: LazyLock<Arc<Schema>> = LazyLock::new(|| clock_schema("2"));
static CLOCK_FINGERPRINT: LazyLock<SchemaFingerprint> =
    LazyLock::new(|| *blake3::hash(b"metrics_integrator.local_input.v2").as_bytes());
// A v3 header is exclusively a clocked cutoff that also opens the next output epoch.
static ROLLOVER_SCHEMA: LazyLock<Arc<Schema>> = LazyLock::new(|| clock_schema("3"));
static ROLLOVER_FINGERPRINT: LazyLock<SchemaFingerprint> =
    LazyLock::new(|| *blake3::hash(b"metrics_integrator.rollover_cutoff.v3").as_bytes());
// A timer-issued rollover closes acceptance as well as the output epoch. Persist
// the authorization so a pending cutoff never depends on the restart clock.
static FINAL_ROLLOVER_SCHEMA: LazyLock<Arc<Schema>> = LazyLock::new(|| clock_schema("4"));
static FINAL_ROLLOVER_FINGERPRINT: LazyLock<SchemaFingerprint> =
    LazyLock::new(|| *blake3::hash(b"metrics_integrator.final_rollover_cutoff.v4").as_bytes());
static CUTOFF_DESCRIPTOR: LazyLock<BundleDescriptor> =
    LazyLock::new(|| BundleDescriptor::new(vec![header_slot()]));

fn header_slot() -> SlotDescriptor {
    SlotDescriptor::new(INTEGRATOR_INPUT_SLOT, "IntegratorInput")
}

fn require_metric_table(metrics: &Metrics) -> Result<(), JournalError> {
    if metrics.get(ArrowPayloadType::UnivariateMetrics).is_none()
        && metrics.get(ArrowPayloadType::MultivariateMetrics).is_none()
    {
        return Err(JournalError::Invalid("missing primary metrics table"));
    }
    Ok(())
}

/// A raw record ready for [`otel_arrow_dfe_quiver::QuiverEngine::ingest_group`].
pub struct InputBundle {
    data: Option<OtapRecordBundleAdapter>,
    header: RecordBatch,
    ingestion_time: SystemTime,
    header_fingerprint: SchemaFingerprint,
}

#[derive(Clone, Copy)]
struct ReceiptClock {
    at: u64,
    timeout: NonZeroU64,
}

#[derive(Clone, Copy)]
struct ClockedRecord {
    receipt: ReceiptClock,
    rollover: bool,
    final_rollover: bool,
}

impl LocalInput {
    /// Attach the writer-assigned ordinal. All metric slots and the header
    /// travel in the same WAL frame and segment manifest entry.
    pub fn into_bundle(self, ordinal: InputOrdinal) -> Result<InputBundle, JournalError> {
        self.into_bundle_with_clock(ordinal, None)
    }

    fn into_bundle_with_clock(
        self,
        ordinal: InputOrdinal,
        stamp: Option<ClockedRecord>,
    ) -> Result<InputBundle, JournalError> {
        let (data, cutoff) = match self {
            Self::Metrics(metrics) => {
                require_metric_table(&metrics)?;
                let adapter = OtapRecordBundleAdapter::new(metrics.into());
                (Some(adapter.with_extra_slot(header_slot())), None)
            }
            Self::Cutoff { boundary_unix_nano } => (None, Some(boundary_unix_nano)),
        };
        let mut columns: Vec<arrow::array::ArrayRef> = vec![
            Arc::new(UInt64Array::from_iter_values([ordinal.0.get()])),
            Arc::new(UInt64Array::from_iter([cutoff])),
        ];
        let (schema, fingerprint) = if let Some(stamp) = stamp {
            let clock = stamp.receipt;
            for value in [clock.at, clock.timeout.get()] {
                columns.push(Arc::new(UInt64Array::from_iter_values([value])));
            }
            if stamp.rollover {
                if cutoff.is_none() {
                    return Err(JournalError::Invalid(
                        "rollover requires an evaluation cutoff",
                    ));
                }
                if stamp.final_rollover {
                    (&*FINAL_ROLLOVER_SCHEMA, *FINAL_ROLLOVER_FINGERPRINT)
                } else {
                    (&*ROLLOVER_SCHEMA, *ROLLOVER_FINGERPRINT)
                }
            } else {
                (&*CLOCK_SCHEMA, *CLOCK_FINGERPRINT)
            }
        } else {
            (&*HEADER_SCHEMA, *HEADER_FINGERPRINT)
        };
        let header = RecordBatch::try_new(Arc::clone(schema), columns)
            .expect("fixed-width columns match the chosen input header schema");
        let ingestion_time = data
            .as_ref()
            .map_or_else(SystemTime::now, RecordBundle::ingestion_time);
        Ok(InputBundle {
            data,
            header,
            ingestion_time,
            header_fingerprint: fingerprint,
        })
    }

    /// Read exactly the next required input; reject a missing or unknown
    /// header, a gap, or metric tables attached to a cutoff.
    pub fn replay(
        bundle: ReconstructedBundle,
        expected: InputOrdinal,
    ) -> Result<Self, JournalError> {
        Self::from_tables(bundle.into_payloads(), expected).map(|(input, _)| input)
    }

    fn from_tables(
        mut tables: HashMap<SlotId, RecordBatch>,
        expected: InputOrdinal,
    ) -> Result<(Self, Option<ClockedRecord>), JournalError> {
        let header = tables
            .remove(&INTEGRATOR_INPUT_SLOT)
            .ok_or(JournalError::Invalid("missing input header"))?;
        if header.num_rows() != 1 {
            return Err(JournalError::Invalid(
                "expected one integrator input header row",
            ));
        }
        let stamp = if header.schema_ref() == &*HEADER_SCHEMA {
            None
        } else {
            let (rollover, final_rollover) = if header.schema_ref() == &*CLOCK_SCHEMA {
                (false, false)
            } else if header.schema_ref() == &*ROLLOVER_SCHEMA {
                (true, false)
            } else if header.schema_ref() == &*FINAL_ROLLOVER_SCHEMA {
                (true, true)
            } else {
                return Err(JournalError::Invalid("unsupported input header schema"));
            };
            let timeout = header.column(3).as_primitive::<UInt64Type>().value(0);
            Some(ClockedRecord {
                receipt: ReceiptClock {
                    at: header.column(2).as_primitive::<UInt64Type>().value(0),
                    timeout: NonZeroU64::new(timeout)
                        .ok_or(JournalError::Invalid("zero inactivity timeout"))?,
                },
                rollover,
                final_rollover,
            })
        };
        let ordinal = header.column(0).as_primitive::<UInt64Type>();
        let found = ordinal.value(0);
        if found != expected.0.get() {
            return Err(JournalError::Ordinal { expected, found });
        }
        let cutoff = header.column(1).as_primitive::<UInt64Type>();
        if cutoff.is_valid(0) {
            if stamp.is_some_and(|s| s.final_rollover && cutoff.value(0) > s.receipt.at) {
                return Err(JournalError::Invalid(
                    "final rollover ahead of receipt time",
                ));
            }
            if !tables.is_empty() {
                return Err(JournalError::Invalid("local cutoff contains metric tables"));
            }
            return Ok((
                Self::Cutoff {
                    boundary_unix_nano: cutoff.value(0),
                },
                stamp,
            ));
        }
        if stamp.is_some_and(|s| s.rollover) {
            return Err(JournalError::Invalid(
                "rollover requires an evaluation cutoff",
            ));
        }
        let mut metrics = Metrics::default();
        for (slot, batch) in tables {
            let payload = slot_to_payload_type(slot)
                .filter(|kind| Metrics::allowed_payload_types().contains(kind))
                .ok_or(JournalError::UnexpectedSlot(slot))?;
            metrics.set(payload, batch)?;
        }
        require_metric_table(&metrics)?;
        Ok((Self::Metrics(metrics), stamp))
    }
}

impl RecordBundle for InputBundle {
    fn descriptor(&self) -> &BundleDescriptor {
        self.data
            .as_ref()
            .map_or(&CUTOFF_DESCRIPTOR, RecordBundle::descriptor)
    }

    fn ingestion_time(&self) -> SystemTime {
        self.ingestion_time
    }

    fn payload(&self, slot: SlotId) -> Option<PayloadRef<'_>> {
        if slot == INTEGRATOR_INPUT_SLOT {
            return Some(PayloadRef {
                schema_fingerprint: self.header_fingerprint,
                batch: &self.header,
            });
        }
        self.data.as_ref()?.payload(slot)
    }

    fn item_count(&self) -> u64 {
        self.data.as_ref().map_or(0, RecordBundle::item_count)
    }

    fn byte_count(&self) -> Option<u64> {
        self.data.as_ref().map_or(Some(0), RecordBundle::byte_count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use otel_arrow_dfe_pdata::otlp::attributes::AttributeValueType;
    use otel_arrow_dfe_pdata::otlp::metrics::MetricType;
    use otel_arrow_dfe_pdata::{metrics, record_batch};
    use otel_arrow_dfe_quiver::segment::SegmentSeq;
    use otel_arrow_dfe_quiver::{
        BundleIndex, BundleRef, QuiverConfig, QuiverEngine, SegmentConfig, SegmentProvider,
    };

    fn counter() -> Metrics {
        metrics!(
            (
                UnivariateMetrics,
                ("id", UInt16, [0]),
                ("resource.id", UInt16, [0]),
                ("scope.id", UInt16, [0]),
                ("metric_type", UInt8, [MetricType::Sum as u8]),
                ("name", Utf8, ["requests"]),
                ("aggregation_temporality", Int32, [1]),
                ("is_monotonic", Boolean, [true])
            ),
            (
                NumberDataPoints,
                ("parent_id", UInt16, [0]),
                ("start_time_unix_nano", TimestampNs, [0]),
                ("time_unix_nano", TimestampNs, [10_000_000_000]),
                ("int_value", Int64, [7])
            ),
            (
                ResourceAttrs,
                ("parent_id", UInt16, [0]),
                ("key", Utf8, ["network.peer.address"]),
                ("type", UInt8, [AttributeValueType::Str as u8]),
                ("str", Utf8, ["192.0.2.1"])
            )
        )
    }

    /// Scenario: A local counter and its later clock cutoff share a WAL admission; the writer exits before segment flush.
    /// Guarantees: Recovery returns the original metric tables and recorded boundary at successive logical ordinals, independent of WAL bytes.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn replays_counter_and_idle_cutoff() {
        let parent = tempfile::tempdir().expect("store parent");
        let config = QuiverConfig::builder()
            .data_dir(parent.path().join("input"))
            .segment(SegmentConfig {
                max_open_duration: std::time::Duration::MAX,
                ..Default::default()
            })
            .build()
            .expect("config");
        let open = || QuiverEngine::builder(config.clone());
        let first = InputOrdinal::FIRST;
        let second = first.next().expect("second ordinal");
        let boundary = 60_000_000_000;
        let metrics = counter();
        {
            let engine = open()
                .create_replay_bookmark("fixed-counter", 1)
                .build()
                .await
                .expect("create");
            let entries = [
                LocalInput::Metrics(metrics.clone())
                    .into_bundle(first)
                    .expect("data"),
                LocalInput::Cutoff {
                    boundary_unix_nano: boundary,
                }
                .into_bundle(second)
                .expect("cutoff"),
            ];
            let _receipt = engine.ingest_group(&entries).await.expect("durable group");
            assert_eq!(engine.segment_store().segment_count(), 0);
        }
        let engine = open()
            .resume_replay_bookmark("fixed-counter", 1)
            .build()
            .await
            .expect("resume");
        engine.flush().await.expect("finalize recovered tail");
        let read = |index| {
            engine
                .segment_store()
                .read_bundle(BundleRef::new(SegmentSeq::new(0), BundleIndex::new(index)))
                .expect("read retained record")
        };
        assert_eq!(
            LocalInput::replay(read(0), first).expect("data"),
            LocalInput::Metrics(metrics)
        );
        assert_eq!(
            LocalInput::replay(read(1), second).expect("cutoff"),
            LocalInput::Cutoff {
                boundary_unix_nano: boundary
            }
        );
        assert!(matches!(
            LocalInput::replay(read(1), first),
            Err(JournalError::Ordinal { found: 2, .. })
        ));
        assert!(matches!(
            LocalInput::replay(read(0), second),
            Err(JournalError::Ordinal { found: 1, .. })
        ));
    }

    /// Scenario: A raw record has an unknown header version, a cutoff with data, or a data header without its metrics.
    /// Guarantees: Replay reports malformed input rather than silently dropping tables or treating an incomplete record as a seal.
    #[test]
    fn rejects_inconsistent_record_shapes() {
        let ordinal = InputOrdinal::FIRST;
        let cutoff = LocalInput::Cutoff {
            boundary_unix_nano: 0,
        }
        .into_bundle(ordinal)
        .expect("cutoff");
        let metrics = LocalInput::Metrics(counter())
            .into_bundle(ordinal)
            .expect("metrics");
        let future = RecordBatch::try_new(
            Arc::new(Schema::new_with_metadata(
                HEADER_SCHEMA.fields().clone(),
                HashMap::from([("metrics_integrator.input.version".into(), "2".into())]),
            )),
            cutoff.header.columns().to_vec(),
        )
        .expect("unrecognized header");
        let metric_slot = SlotId::new(10);
        let primary = metrics
            .payload(metric_slot)
            .expect("primary metric table")
            .batch
            .clone();
        let missing = HashMap::from([(INTEGRATOR_INPUT_SLOT, metrics.header)]);
        let mixed = HashMap::from([
            (INTEGRATOR_INPUT_SLOT, cutoff.header),
            (metric_slot, primary),
        ]);
        let unknown = HashMap::from([(INTEGRATOR_INPUT_SLOT, future)]);
        for malformed in [missing, mixed, unknown] {
            assert!(matches!(
                LocalInput::from_tables(malformed, ordinal),
                Err(JournalError::Invalid(_))
            ));
        }
    }
}
