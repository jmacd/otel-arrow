// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::num::NonZeroU16;
use std::sync::Arc;

use crate::exporters::http_pull::{
    SnapshotHttpError, SnapshotRoute, SnapshotRouteConfig, SnapshotSource,
};
use otel_arrow_dfe_config::SignalType;
use otel_arrow_dfe_engine::runtime_services::{PipelineRuntimeServices, snapshot::SnapshotReader};
use otel_arrow_dfe_pdata::otap::OtapArrowRecords;
use serde::Deserialize;

use super::super::leases;
use super::{
    CounterCommit, CounterSnapshot, CounterTemporality, FirstCounter, History, JournalError,
    Publication, ServiceRange, regional, snapshot,
};

/// Read-only handle to the public snapshots of one live writer. Clones
/// share the same history and lease limit; none owns the storage engine.
#[derive(Clone)]
pub struct CounterReader {
    catalog: leases::Reader<ReadCut>,
}

impl SnapshotReader for CounterReader {}

// Leases keep the public ranges and gap masks, never the private revision ledger.
struct ReadCut {
    commit: CounterCommit,
    boundary: u64,
    epoch: u64,
    delta_start: u64,
    ranges: Arc<[ServiceRange]>,
    publication: Option<Publication>,
    gaps: Vec<(String, String, u8)>,
}

impl ReadCut {
    fn project(
        &self,
        temporality: CounterTemporality,
        publication: Option<&Publication>,
    ) -> Result<CounterSnapshot, JournalError> {
        let start = match temporality {
            CounterTemporality::Delta => self.delta_start,
            CounterTemporality::Cumulative => self.epoch,
        };
        Ok(CounterSnapshot {
            commit: self.commit,
            boundary: self.boundary,
            metrics: snapshot::project_metrics(
                temporality,
                start,
                self.boundary,
                self.ranges.iter().flat_map(|r| r.values(temporality)),
                publication,
            )?,
        })
    }
}

fn published(incarnation: u128, history: &History) -> Vec<Arc<ReadCut>> {
    history
        .iter()
        .map(|s| {
            Arc::new(ReadCut {
                commit: CounterCommit::of(incarnation, s),
                boundary: s.boundary,
                epoch: s.epoch_start,
                delta_start: s.start(CounterTemporality::Delta),
                ranges: s.ranges.clone(),
                publication: s.publication.clone(),
                gaps: s
                    .regional
                    .iter()
                    .flat_map(regional::RegionalState::gap_masks)
                    .map(|(w, k, m)| (w.to_owned(), k.to_owned(), m))
                    .collect(),
            })
        })
        .collect()
}

/// Select a fixed-counter instance and output temporality in an embedded pipeline.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CounterSourceConfig {
    instance: String,
    temporality: CounterTemporality,
    #[serde(default)]
    intermediate: bool,
}

impl CounterSourceConfig {
    #[cfg(feature = "http-pull")]
    pub(crate) fn validate_instance(&self) -> Result<(), JournalError> {
        super::super::journal::check_instance(&self.instance)
    }

    /// Only readers explicitly exported by the pipeline are visible. A live
    /// genesis and a full set of lease slots are both valid at setup.
    pub fn resolve(
        self,
        readers: &BTreeMap<String, CounterReader>,
    ) -> Result<impl SnapshotSource<Lease = CounterReadLease> + use<>, SnapshotHttpError> {
        self.resolve_with(|name| Ok(readers.get(name).cloned()))
    }

    fn resolve_with(
        self,
        lookup: impl FnOnce(&str) -> Result<Option<CounterReader>, SnapshotHttpError>,
    ) -> Result<CounterSource, SnapshotHttpError> {
        if self.instance.trim().is_empty() {
            return Err(SnapshotHttpError::InvalidRoute("expected an instance name"));
        }
        let reader = lookup(&self.instance)?
            .ok_or_else(|| SnapshotHttpError::UnknownSource(self.instance))?;
        reader
            .catalog
            .ready()
            .map_err(|e| SnapshotHttpError::Unavailable(Box::new(e)))?;
        Ok(CounterSource {
            reader,
            temporality: self.temporality,
            intermediate: self.intermediate,
        })
    }
}

impl SnapshotRouteConfig<CounterSourceConfig> {
    /// Bind one live route at pipeline readiness. Both the reader name and
    /// the encoder are resolved from this particular runtime generation.
    pub fn bind_pipeline(
        self,
        services: &PipelineRuntimeServices,
    ) -> Result<
        SnapshotRoute<impl SnapshotSource<Lease = CounterReadLease> + use<>>,
        SnapshotHttpError,
    > {
        self.bind(services.codecs(), |source| {
            source.resolve_with(|name| {
                Ok(services
                    .snapshot_readers()
                    .resolve::<CounterReader>(name)?
                    .as_deref()
                    .cloned())
            })
        })
    }
}

/// One selected immutable commit and one read slot. Keep it through the
/// response; dropping it on completion, cancellation or error frees the slot.
pub struct CounterReadLease {
    commit: CounterCommit,
    checkpoint: leases::Lease<ReadCut>,
}

impl CounterReadLease {
    /// The selected commit, including for a seal without metric rows.
    #[must_use]
    pub const fn commit(&self) -> CounterCommit {
        self.commit
    }

    /// Scan this cut's sorted public service rows without opening the writer
    /// or looking up the current head. Cloned batches own their Arrow buffers.
    #[must_use]
    pub fn service_ranges(&self) -> impl ExactSizeIterator<Item = &arrow::array::RecordBatch> {
        self.checkpoint.ranges.iter().map(|r| &r.batch)
    }

    /// Missing expected edge minutes at this immutable cut, in writer/service order.
    pub fn regional_gaps(&self) -> impl Iterator<Item = (&str, &str, u64)> {
        regional::gaps(
            self.checkpoint.delta_start,
            self.checkpoint
                .gaps
                .iter()
                .map(|(w, s, m)| (w.as_str(), s.as_str(), *m)),
        )
    }

    /// Project the selected commit without consulting the writer or catalog.
    pub fn snapshot(
        &self,
        temporality: CounterTemporality,
    ) -> Result<CounterSnapshot, JournalError> {
        self.checkpoint.project(temporality, None)
    }

    /// Project points for a downstream integrator with the persisted writer and
    /// revision of this cut. A legacy cut has no published intermediate identity.
    pub fn intermediate_snapshot(
        &self,
        temporality: CounterTemporality,
    ) -> Result<CounterSnapshot, JournalError> {
        let stamp = self
            .checkpoint
            .publication
            .as_ref()
            .ok_or(JournalError::Invalid(
                "checkpoint predates intermediate point identities",
            ))?;
        self.checkpoint.project(temporality, Some(stamp))
    }
}

impl CounterReader {
    /// Bind one output temporality for an HTTP pull route.
    #[must_use]
    pub fn http_source(
        self,
        temporality: CounterTemporality,
    ) -> impl SnapshotSource<Lease = CounterReadLease> {
        CounterSource {
            reader: self,
            temporality,
            intermediate: false,
        }
    }

    /// Pin latest or a retained token. Missing/future commits return `None`;
    /// a full reader returns `ReadLimit` immediately rather than queuing.
    pub fn try_pin(
        &self,
        at: Option<CounterCommit>,
    ) -> Result<Option<CounterReadLease>, JournalError> {
        Ok(self
            .catalog
            .pin(at, |s| s.commit.sequence.get())?
            .map(|checkpoint| CounterReadLease {
                commit: checkpoint.commit,
                checkpoint,
            }))
    }
}

/// The sole publishing capability. Closing the writer revokes all handles
/// and drops the catalog; previously granted leases retain only their cut.
pub(super) struct ReaderBinding(leases::Binding<ReadCut>);

struct CounterSource {
    reader: CounterReader,
    temporality: CounterTemporality,
    intermediate: bool,
}

impl SnapshotSource for CounterSource {
    type Lease = CounterReadLease;

    fn signal(&self) -> SignalType {
        SignalType::Metrics
    }

    fn latest(&self) -> Result<Option<(OtapArrowRecords, Self::Lease)>, SnapshotHttpError> {
        let lease = self
            .reader
            .try_pin(None)
            .map_err(|e| SnapshotHttpError::Unavailable(Box::new(e)))?;
        let Some(lease) = lease else {
            return Ok(None);
        };
        let snapshot = if self.intermediate {
            lease.intermediate_snapshot(self.temporality)
        } else {
            lease.snapshot(self.temporality)
        }
        .map_err(|e| SnapshotHttpError::Projection(Box::new(e)))?;
        Ok(Some((snapshot.metrics.into(), lease)))
    }
}

impl ReaderBinding {
    fn new(incarnation: u128, limit: NonZeroU16, history: &History) -> Self {
        Self(leases::Binding::new(
            incarnation,
            limit,
            published(incarnation, history),
        ))
    }
    fn reader(&self, limit: NonZeroU16) -> Result<CounterReader, JournalError> {
        Ok(CounterReader {
            catalog: self.0.reader(limit)?,
        })
    }
}

// While staging, readers can still pin the last confirmed head. Returning
// an error or dropping the publication future fences new pins until reopen.
pub(super) struct PendingPublication<'a>(leases::Pending<'a, ReadCut>);

impl<'a> PendingPublication<'a> {
    pub(super) fn new(binding: Option<&'a ReaderBinding>) -> Self {
        Self(leases::Pending::new(binding.map(|b| &b.0)))
    }

    pub(super) fn confirm(self, history: &History) {
        self.0
            .confirm(|incarnation| published(incarnation, history));
    }

    pub(super) fn confirm_unchanged(self) {
        self.0.confirm_unchanged();
    }
}

impl FirstCounter {
    /// Bind a read-only source at route setup. All routes for this writer
    /// must agree on one nonzero limit, including independently bound routes.
    pub fn bind_reader(&mut self, max_leases: NonZeroU16) -> Result<CounterReader, JournalError> {
        let _ = self.readable_history()?;
        let binding = self
            .reader_binding
            .get_or_insert_with(|| ReaderBinding::new(self.incarnation, max_leases, &self.head));
        binding.reader(max_leases)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::processors::metrics_integrator::{CounterCheckpoint, InputOrdinal};
    use otel_arrow_dfe_quiver::{BundleIndex, BundleRef, segment::SegmentSeq};

    /// Scenario: A pipeline exposes a live genesis reader and another reader under a different name whose writer becomes unavailable.
    /// Guarantees: Setup distinguishes missing, unresolved and closed sources, accepts genesis without a lease, and uses only the requested name and scope.
    #[test]
    fn resolves_only_the_accessible_named_reader() {
        let live = ReaderBinding::new(1, NonZeroU16::MIN, &Vec::new());
        let other = ReaderBinding::new(2, NonZeroU16::MIN, &Vec::new());
        let readers = BTreeMap::from([
            ("edge".into(), live.reader(NonZeroU16::MIN).unwrap()),
            ("other".into(), other.reader(NonZeroU16::MIN).unwrap()),
        ]);
        let select = |name: &str| CounterSourceConfig {
            instance: name.into(),
            temporality: CounterTemporality::Delta,
            intermediate: false,
        };
        assert!(
            matches!(select("edge").resolve(&BTreeMap::new()), Err(SnapshotHttpError::UnknownSource(name)) if name == "edge")
        );
        drop(PendingPublication::new(Some(&other)));
        assert!(
            matches!(select("other").resolve(&readers), Err(SnapshotHttpError::Unavailable(e)) if matches!(e.downcast_ref::<JournalError>(), Some(JournalError::PublicationUnresolved)))
        );
        drop(other);
        assert!(
            matches!(select("other").resolve(&readers), Err(SnapshotHttpError::Unavailable(e)) if matches!(e.downcast_ref::<JournalError>(), Some(JournalError::ReaderClosed)))
        );
        let source = select("edge").resolve(&readers).unwrap();
        drop(readers);
        assert!(source.latest().unwrap().is_none());
    }

    /// Scenario: A request pins the last confirmed head during staging and the publication future is dropped before confirmation.
    /// Guarantees: New pins report unresolved publication, while the granted lease can still project the prior sealed minute after closure.
    #[test]
    fn cancelled_publication_fences_only_new_pins() {
        let minute = super::super::MINUTE;
        let previous = CounterCheckpoint {
            sequence: 1,
            processed_through: InputOrdinal::FIRST,
            epoch_start: minute,
            boundary: 2 * minute,
            by_service: Default::default(),
            publication: None,
            regional: None,
            ranges: Default::default(),
            late_points: 0,
            marker: BundleRef::new(SegmentSeq::new(0), BundleIndex::new(0)),
            replay_from: None,
            keep_from: 1,
        };
        let binding = ReaderBinding::new(31, NonZeroU16::MIN, &vec![Arc::new(previous)]);
        let reader = binding.reader(NonZeroU16::MIN).unwrap();
        let staging = PendingPublication::new(Some(&binding));
        let pinned = reader.try_pin(None).unwrap().unwrap();
        drop(staging);
        assert!(matches!(
            reader.try_pin(None),
            Err(JournalError::PublicationUnresolved)
        ));
        drop(binding);
        assert!(matches!(
            reader.try_pin(None),
            Err(JournalError::ReaderClosed)
        ));
        let snapshot = pinned.snapshot(CounterTemporality::Delta).unwrap();
        assert_eq!(
            (
                snapshot.commit.incarnation,
                snapshot.commit.sequence.get(),
                snapshot.boundary
            ),
            (31, 1, 2 * minute)
        );
    }
}
