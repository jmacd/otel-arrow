// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{CELL_NS, Cell, CounterIngressError, GaugeUnits, gauge::Sample};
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

fn descriptor(
    root: &mut MetricsRecordBatchBuilder,
    sender: u16,
    name: &str,
    unit: &str,
    kind: MetricType,
) -> u16 {
    let id = u16::try_from(root.len()).expect("one descriptor per bounded sender/metric");
    root.resource.append_id(Some(sender));
    root.scope.append_id(Some(sender));
    root.scope.append_name(Some(b"statsd"));
    root.append_id(id);
    root.append_name(name.as_bytes());
    root.append_unit(unit.as_bytes());
    root.append_metric_type(kind as u8);
    let counter = kind == MetricType::Sum;
    root.append_aggregation_temporality(counter.then_some(AggregationTemporality::Delta as i32));
    root.append_is_monotonic(counter.then_some(true));
    id
}

enum Reading {
    Count(i64),
    Gauge(Sample),
}

impl Cell {
    pub(super) fn metrics(
        &self,
        end: u64,
        units: &GaugeUnits,
    ) -> Result<Metrics, CounterIngressError> {
        let mut root = MetricsRecordBatchBuilder::new();
        let mut resources = StrKeysAttributesRecordBatchBuilder::<u16, _>::new_with_known_keys(&[
            "network.peer.address",
        ]);
        let [peer_key] = KnownKey::slots();
        let mut points = NumberDataPointsRecordBatchBuilder::new();
        let mut labels = StrKeysAttributesRecordBatchBuilder::<u32>::new();
        let mut point_id = 0u32;
        let mut has_tags = false;
        let mut point = |id: u16, tags: &str, reading: Reading| {
            let (start, time, int, double) = match reading {
                Reading::Count(n) => (Some((end - CELL_NS) as i64), end, Some(n), None),
                Reading::Gauge(sample) => (None, sample.time, None, Some(sample.value)),
            };
            points.append_id(point_id);
            points.append_parent_id(id);
            points.append_start_time_unix_nano(start);
            points.append_time_unix_nano(time as i64);
            points.append_int_value(int);
            points.append_double_value(double);
            points.append_flags(0);
            if !tags.is_empty() {
                has_tags = true;
                for tag in tags.split(',') {
                    let (key, val) = tag.split_once(':').expect("validated keyed tag");
                    labels.append_parent_id(&point_id);
                    labels.append_key(key);
                    labels.any_values_builder.append_str(val.as_bytes());
                }
            }
            point_id += 1;
        };
        for (sender, (peer, metrics)) in self.senders.iter().enumerate() {
            let sender = u16::try_from(sender).expect("one resource per bounded sender");
            resources.append_parent_id(&sender);
            resources.append_known_key(peer_key);
            resources
                .any_values_builder
                .append_str(peer.to_string().as_bytes());
            for (name, series) in &metrics.counters {
                let id = descriptor(&mut root, sender, name, "1", MetricType::Sum);
                for (tags, value) in series {
                    point(id, tags, Reading::Count(*value));
                }
            }
            for (name, series) in &metrics.gauges {
                let id = descriptor(
                    &mut root,
                    sender,
                    name,
                    units
                        .get(name)
                        .expect("admitted gauge has an immutable mapping"),
                    MetricType::Gauge,
                );
                for (tags, sample) in series {
                    point(id, tags, Reading::Gauge(*sample));
                }
            }
        }
        let mut metrics = Metrics::default();
        metrics.set(ArrowPayloadType::UnivariateMetrics, root.finish()?)?;
        metrics.set(ArrowPayloadType::ResourceAttrs, resources.finish()?)?;
        metrics.set(ArrowPayloadType::NumberDataPoints, points.finish()?)?;
        if has_tags {
            metrics.set(ArrowPayloadType::NumberDpAttrs, labels.finish()?)?;
        }
        Ok(metrics)
    }
}
