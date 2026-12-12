// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroU64;
use std::sync::Arc;

use otel_arrow_dfe_pdata::encode::record::attributes::{
    KnownKey, StrKeysAttributesRecordBatchBuilder,
};
use otel_arrow_dfe_pdata::encode::record::metrics::{
    MetricsRecordBatchBuilder, NumberDataPointsRecordBatchBuilder,
};
use otel_arrow_dfe_pdata::otap::{Metrics, OtapBatchStore};
use otel_arrow_dfe_pdata::otlp::metrics::MetricType;
use otel_arrow_dfe_pdata::proto::opentelemetry::{
    arrow::v1::ArrowPayloadType, metrics::v1::AggregationTemporality,
};

use super::super::counter_pane::{GROUP_KEY, METRIC};
use super::{CounterCheckpoint, CounterTemporality, FirstCounter, JournalError, Publication};

/// As-of token for the embedded counter at a particular instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CounterCommit {
    /// Store incarnation supplied at creation.
    pub incarnation: u128,
    /// Published commit sequence in that incarnation.
    pub sequence: NonZeroU64,
}

impl CounterCommit {
    pub(super) fn of(incarnation: u128, checkpoint: &CounterCheckpoint) -> Self {
        Self {
            incarnation,
            sequence: NonZeroU64::new(checkpoint.sequence)
                .expect("published sequences start at one"),
        }
    }
}

/// Owned public projection of one sealed window, ready for a pipeline codec.
#[derive(Debug)]
pub struct CounterSnapshot {
    /// Identifies the selected commit even when the projection has no points.
    pub commit: CounterCommit,
    /// Sealed-through event time in Unix nanoseconds.
    pub boundary: u64,
    /// Native OTAP data for the requested temporality.
    pub metrics: Metrics,
}

impl FirstCounter {
    /// Resolve latest (`None`) or a specific commit once and project its public
    /// rows. No input flush, disk read or evaluation occurs. The result can
    /// be encoded after the writer advances or closes.
    ///
    /// Genesis and future commits return `None`; an expired or foreign token
    /// is an error. A sealed minute with no points still returns a snapshot.
    pub fn snapshot(
        &self,
        at: Option<CounterCommit>,
        temporality: CounterTemporality,
    ) -> Result<Option<CounterSnapshot>, JournalError> {
        select(self.readable_history()?, self.incarnation, at, |s| {
            s.sequence
        })?
        .map(|s| {
            CounterSnapshot::project(CounterCommit::of(self.incarnation, s), s, temporality, None)
        })
        .transpose()
    }
}

pub(super) fn select_at<T>(
    history: &[Arc<T>],
    sequence: NonZeroU64,
    seq: impl Fn(&T) -> u64,
) -> Result<Option<&Arc<T>>, JournalError> {
    let requested = sequence.get();
    if let Some(first) = history.first()
        && requested < seq(first)
    {
        return Err(JournalError::HistoryExpired {
            requested,
            earliest: seq(first),
        });
    }
    Ok(history.iter().find(|s| seq(s) == requested))
}

pub(in crate::processors::metrics_integrator) fn select<T>(
    history: &[Arc<T>],
    incarnation: u128,
    at: Option<CounterCommit>,
    seq: impl Fn(&T) -> u64,
) -> Result<Option<&Arc<T>>, JournalError> {
    match at {
        Some(id) if id.incarnation != incarnation => Err(JournalError::SnapshotIncarnation {
            requested: id.incarnation,
            current: incarnation,
        }),
        Some(id) => select_at(history, id.sequence, seq),
        None => Ok(history.last()),
    }
}

impl CounterSnapshot {
    pub(super) fn project(
        commit: CounterCommit,
        s: &CounterCheckpoint,
        temporality: CounterTemporality,
        publication: Option<&Publication>,
    ) -> Result<Self, JournalError> {
        Ok(Self {
            commit,
            boundary: s.boundary,
            metrics: s.project_metrics(temporality, publication)?,
        })
    }
}

impl CounterCheckpoint {
    pub(super) fn project_metrics(
        &self,
        temporality: CounterTemporality,
        publication: Option<&Publication>,
    ) -> Result<Metrics, JournalError> {
        project_metrics(
            temporality,
            self.start(temporality),
            self.boundary,
            self.values(temporality),
            publication,
        )
    }
}

pub(super) fn project_metrics<'a>(
    temporality: CounterTemporality,
    start: u64,
    boundary: u64,
    counts: impl Iterator<Item = (&'a str, i64)>,
    publication: Option<&Publication>,
) -> Result<Metrics, JournalError> {
    let mut counts = counts.peekable();
    let mut metrics = Metrics::default();
    if counts.peek().is_none() {
        return Ok(metrics);
    }

    let mut root = MetricsRecordBatchBuilder::new();
    root.resource.append_id(Some(0));
    root.scope.append_id(Some(0));
    root.scope.append_name(Some(b"metrics_integrator"));
    root.append_id(0);
    root.append_name(METRIC.as_bytes());
    root.append_unit(b"1");
    root.append_metric_type(MetricType::Sum as u8);
    let aggregation = match temporality {
        CounterTemporality::Delta => AggregationTemporality::Delta,
        CounterTemporality::Cumulative => AggregationTemporality::Cumulative,
    };
    root.append_aggregation_temporality(Some(aggregation as i32));
    root.append_is_monotonic(Some(true));

    let mut points = NumberDataPointsRecordBatchBuilder::new();
    let mut attrs = StrKeysAttributesRecordBatchBuilder::<u32, _>::new_with_known_keys(&[
        GROUP_KEY,
        "__spatial",
        "__temporal",
    ]);
    let [service_key, spatial_key, temporal_key] = KnownKey::slots();
    for (index, (service, value)) in counts.enumerate() {
        let id = u32::try_from(index).expect("fixed counter limits the number of services");
        points.append_id(id);
        points.append_parent_id(0);
        points.append_start_time_unix_nano(Some(start as i64));
        points.append_time_unix_nano(boundary as i64);
        points.append_int_value(Some(value));
        points.append_double_value(None);
        points.append_flags(0);
        attrs.append_parent_id(&id);
        attrs.append_known_key(service_key);
        attrs.any_values_builder.append_str(service.as_bytes());
        if let Some(p) = publication {
            attrs.append_parent_id(&id);
            attrs.append_known_key(spatial_key);
            attrs.any_values_builder.append_str(p.spatial.as_bytes());
            attrs.append_parent_id(&id);
            attrs.append_known_key(temporal_key);
            attrs.any_values_builder.append_int(p.temporal);
        }
    }
    for (kind, table) in [
        (ArrowPayloadType::UnivariateMetrics, root.finish()),
        (ArrowPayloadType::NumberDataPoints, points.finish()),
        (ArrowPayloadType::NumberDpAttrs, attrs.finish()),
    ] {
        let table = table
            .map_err(|source| otel_arrow_dfe_pdata::error::Error::WriteRecordBatch { source })?;
        metrics.set(kind, table)?;
    }
    Ok(metrics)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::processors::metrics_integrator::InputOrdinal;
    use otel_arrow_dfe_pdata::proto::opentelemetry::{
        common::v1::any_value,
        metrics::v1::{metric, number_data_point},
    };
    use otel_arrow_dfe_pdata::testing::round_trip::decode_metrics;
    use otel_arrow_dfe_quiver::{BundleIndex, BundleRef, segment::SegmentSeq};
    use std::collections::BTreeMap;

    /// Scenario: One service has a zero delta and another has only a cumulative value too large to represent exactly as a double.
    /// Guarantees: Both OTLP projections preserve integer values, their distinct interval starts and service labels, without emitting sender or checkpoint metadata.
    #[test]
    fn projects_only_public_sealed_points() {
        let minute = super::super::MINUTE;
        let large = (1_i64 << 53) + 1;
        let deltas = BTreeMap::from([("api".into(), 0)]);
        let head = CounterCheckpoint {
            sequence: 2,
            processed_through: InputOrdinal::FIRST.next().unwrap(),
            epoch_start: minute,
            boundary: 3 * minute,
            ranges: super::super::ranges::build(
                &BTreeMap::from([("api".into(), 7), ("db".into(), large)]),
                &deltas,
                &[],
            )
            .unwrap()
            .into(),
            by_service: deltas,
            publication: None,
            regional: None,
            late_points: 3,
            marker: BundleRef::new(SegmentSeq::new(0), BundleIndex::new(1)),
            replay_from: None,
            keep_from: 1,
        };
        for (requested, wire, start, expected) in [
            (
                CounterTemporality::Delta,
                AggregationTemporality::Delta,
                2 * minute,
                BTreeMap::from([("api", 0)]),
            ),
            (
                CounterTemporality::Cumulative,
                AggregationTemporality::Cumulative,
                minute,
                BTreeMap::from([("api", 7), ("db", large)]),
            ),
        ] {
            let body = decode_metrics(head.project_metrics(requested, None).unwrap().into());
            let [resource] = body.resource_metrics.as_slice() else {
                panic!("expected one output resource")
            };
            assert!(
                resource
                    .resource
                    .as_ref()
                    .is_none_or(|r| r.attributes.is_empty())
            );
            let [scope] = resource.scope_metrics.as_slice() else {
                panic!("expected one output scope")
            };
            let instrumentation = scope.scope.as_ref().unwrap();
            assert_eq!(instrumentation.name, "metrics_integrator");
            assert!(instrumentation.attributes.is_empty());
            let [metric] = scope.metrics.as_slice() else {
                panic!("expected one counter")
            };
            assert_eq!(
                (metric.name.as_str(), metric.unit.as_str()),
                ("requests", "1")
            );
            assert!(metric.metadata.is_empty());
            let Some(metric::Data::Sum(sum)) = &metric.data else {
                panic!("expected a sum")
            };
            assert!(sum.is_monotonic);
            assert_eq!(sum.aggregation_temporality, wire as i32);
            let mut observed = BTreeMap::new();
            for point in &sum.data_points {
                assert_eq!(
                    (
                        point.start_time_unix_nano,
                        point.time_unix_nano,
                        point.flags
                    ),
                    (start, 3 * minute, 0)
                );
                let [attr] = point.attributes.as_slice() else {
                    panic!("expected only a service label")
                };
                assert_eq!(attr.key, "service");
                let Some(any_value::Value::StringValue(service)) =
                    attr.value.as_ref().and_then(|v| v.value.as_ref())
                else {
                    panic!("expected a string service")
                };
                let Some(number_data_point::Value::AsInt(value)) = point.value else {
                    panic!("expected an exact integer")
                };
                assert!(observed.insert(service.as_str(), value).is_none());
            }
            assert_eq!(observed, expected);
        }
    }
}
