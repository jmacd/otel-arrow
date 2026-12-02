// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{CELL_NS, Cell, CounterIngressError};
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

impl Cell {
    pub(super) fn metrics(&self, end: u64) -> Result<Metrics, CounterIngressError> {
        let mut root = MetricsRecordBatchBuilder::new();
        let mut resources = StrKeysAttributesRecordBatchBuilder::<u16, _>::new_with_known_keys(&[
            "network.peer.address",
        ]);
        let [peer_key] = KnownKey::slots();
        let mut points = NumberDataPointsRecordBatchBuilder::new();
        let mut labels = StrKeysAttributesRecordBatchBuilder::<u32>::new();
        let mut point_id = 0u32;
        let mut has_tags = false;
        for (sender, (peer, metrics)) in self.senders.iter().enumerate() {
            let sender = u16::try_from(sender).expect("one resource per bounded sender");
            resources.append_parent_id(&sender);
            resources.append_known_key(peer_key);
            resources
                .any_values_builder
                .append_str(peer.to_string().as_bytes());
            for (name, series) in metrics {
                let id =
                    u16::try_from(root.len()).expect("one descriptor per bounded sender/metric");
                root.resource.append_id(Some(sender));
                root.scope.append_id(Some(sender));
                root.scope.append_name(Some(b"statsd"));
                root.append_id(id);
                root.append_name(name.as_bytes());
                root.append_unit(b"1");
                root.append_metric_type(MetricType::Sum as u8);
                root.append_aggregation_temporality(Some(AggregationTemporality::Delta as i32));
                root.append_is_monotonic(Some(true));
                for (tags, value) in series {
                    points.append_id(point_id);
                    points.append_parent_id(id);
                    points.append_start_time_unix_nano(Some((end - CELL_NS) as i64));
                    points.append_time_unix_nano(end as i64);
                    points.append_int_value(Some(*value));
                    points.append_double_value(None);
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
