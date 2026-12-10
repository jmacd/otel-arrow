// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use super::{OPENMETRICS_TEXT_ENCODING as OPEN, PROMETHEUS_TEXT_ENCODING as PROM};
use crate::{CodecService, EncodingPlan};
use otel_arrow_dfe_pdata::proto::opentelemetry::{
    common::v1::{AnyValue, InstrumentationScope, KeyValue},
    metrics::v1::{
        Metric, MetricsData, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, metric,
        number_data_point,
    },
};
use otel_arrow_dfe_pdata::schema::consts::ID;
use otel_arrow_dfe_pdata::testing::round_trip::encode_metrics;
use prometheus_expfmt::{
    arrow::{ArrowDecoder, DecodeOptions},
    format::Format as Wire,
};
use std::num::NonZeroUsize;

fn point(value: i64, labels: &[(&str, &str)]) -> NumberDataPoint {
    NumberDataPoint {
        start_time_unix_nano: 60_000_000_000,
        time_unix_nano: 123_456_789_012,
        attributes: labels
            .iter()
            .map(|(k, v)| KeyValue::new(*k, AnyValue::new_string(*v)))
            .collect(),
        value: Some(number_data_point::Value::AsInt(value)),
        ..Default::default()
    }
}

fn counter(name: &str, points: Vec<NumberDataPoint>) -> Metric {
    Metric {
        name: name.into(),
        unit: "1".into(),
        data: Some(metric::Data::Sum(Sum {
            data_points: points,
            is_monotonic: true,
            aggregation_temporality: AggregationTemporality::Cumulative as i32,
        })),
        ..Default::default()
    }
}

fn records(metrics: Vec<Metric>) -> OtapArrowRecords {
    encode_metrics(&MetricsData {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Default::default()),
            scope_metrics: vec![ScopeMetrics {
                scope: Some(InstrumentationScope {
                    name: "metrics_integrator".into(),
                    ..Default::default()
                }),
                metrics,
                ..Default::default()
            }],
            ..Default::default()
        }],
    })
}

fn plan(codecs: &CodecService, encoding: &PdataEncoding, limit: usize) -> EncodingPlan {
    EncodingPlan::resolve(
        codecs.registry(),
        encoding,
        EncodePolicy {
            max_encoded_size: NonZeroUsize::new(limit),
        },
    )
    .unwrap()
}

/// Scenario: The same sealed counter is requested as Prometheus text and OpenMetrics, with a stale point, escaped labels and a value above 2^53.
/// Guarantees: Both representations parse as one sample, preserve the integer spelling and event timestamp, and use the correct family name and terminator.
#[test]
fn encodes_independently_parseable_snapshot_bodies() {
    let codecs = CodecService::new().unwrap();
    let mut stale = point(0, &[("service", "gone")]);
    stale.flags = 1;
    let mut input = records(vec![counter(
        "api.requests_total",
        vec![
            stale,
            point(
                (1_i64 << 53) + 1,
                &[("zone", "west"), ("service", "a\"\\\nb")],
            ),
        ],
    )]);
    for (encoding, fmt, meta, ts, end) in [
        (PROM, Wire::TEXT, "api_requests_total", "123456", ""),
        (
            OPEN,
            Wire::OPEN_METRICS_1_0_0,
            "api_requests",
            "123.456789012",
            "# EOF\n",
        ),
    ] {
        let body = codecs
            .encode_bytes(&mut input, &plan(&codecs, &encoding, 4096))
            .unwrap();
        let expected = format!(
            "# TYPE {meta} counter\napi_requests_total{{service=\"a\\\"\\\\\\nb\",zone=\"west\"}} 9007199254740993 {ts}\n{end}"
        );
        assert_eq!(body.as_ref(), expected.as_bytes());
        let decoded = ArrowDecoder::new()
            .decode(&body, &fmt, &DecodeOptions::new())
            .unwrap();
        assert_eq!((decoded.num_metrics(), decoded.num_data_points()), (1, 1));
    }
}

/// Scenario: Two names translate to one counter, or two points identify the same exported series after sorting and dropping empty labels.
/// Guarantees: Neither codec silently merges, duplicates, or returns a partial family.
#[test]
fn rejects_collisions_in_wire_identity() {
    for format in [Format::Prometheus, Format::OpenMetrics] {
        let encoder = Encoder::new(format, Default::default());
        let a = point(7, &[("zone", "west"), ("service", "api")]);
        let b = point(2, &[("service", "api"), ("empty", ""), ("zone", "west")]);
        let mut stale = a.clone();
        stale.flags = 1;
        for metrics in [
            vec![
                counter("messages", vec![a.clone()]),
                counter("messages.total", vec![b.clone()]),
            ],
            vec![counter("requests", vec![a.clone(), b])],
            vec![counter("requests", vec![a, stale])],
            vec![counter(
                "requests",
                vec![point(7, &[("service", "a"), ("service", "b")])],
            )],
        ] {
            assert!(encoder.body(&mut records(metrics)).is_err());
        }
    }
}

/// Scenario: Two metrics or two points share a parent ID, leaving another parent's only child orphaned.
/// Guarantees: Even with matching physical and visited row counts, a scrape never attributes one parent's value or labels to another.
#[test]
fn rejects_aliasing_that_masks_orphan_rows() {
    use arrow::{array::UInt32Array, compute::take, record_batch::RecordBatch};
    let mut input = records(vec![
        counter("requests", vec![point(7, &[("service", "api")])]),
        counter("errors", vec![point(2, &[("service", "web")])]),
    ]);
    let encoder = Encoder::new(Format::Prometheus, Default::default());
    assert!(!encoder.body(&mut input).unwrap().is_empty());
    for kind in [
        ArrowPayloadType::UnivariateMetrics,
        ArrowPayloadType::NumberDataPoints,
    ] {
        let mut aliased = input.clone();
        let batch = aliased.get(kind).unwrap();
        let id = batch.schema().index_of(ID).unwrap();
        let mut columns = batch.columns().to_vec();
        columns[id] = take(columns[id].as_ref(), &UInt32Array::from(vec![0, 0]), None).unwrap();
        let batch = RecordBatch::try_new(batch.schema(), columns).unwrap();
        aliased.set(kind, batch).unwrap();
        assert!(encoder.body(&mut aliased).is_err());
    }
}

/// Scenario: A signed cumulative sum is encoded at its exact byte limit and one byte below; a delta reader and a published empty cut are also offered.
/// Guarantees: Signed values render as gauges, partial documents and delta-to-counter conversion fail, and the empty representation is format-specific.
#[test]
fn enforces_temporality_and_whole_body_limits() {
    let mut metric = counter("balance", vec![point(-3, &[])]);
    let Some(metric::Data::Sum(sum)) = metric.data.as_mut() else {
        unreachable!()
    };
    sum.is_monotonic = false;
    let mut input = records(vec![metric.clone()]);
    let codecs = CodecService::new().unwrap();
    let empty = OtapArrowRecords::Metrics(Default::default());
    for (encoding, expected) in [
        (PROM, "# TYPE balance gauge\nbalance -3 123456\n"),
        (
            OPEN,
            "# TYPE balance gauge\nbalance -3 123.456789012\n# EOF\n",
        ),
    ] {
        assert!(
            codecs
                .encode_bytes(&mut input, &plan(&codecs, &encoding, expected.len() - 1))
                .is_err()
        );
        assert_eq!(
            codecs
                .encode_bytes(&mut input, &plan(&codecs, &encoding, expected.len()))
                .unwrap()
                .as_ref(),
            expected.as_bytes()
        );
        let body = codecs
            .encode_bytes(&mut empty.clone(), &plan(&codecs, &encoding, 16))
            .unwrap();
        assert_eq!(
            body.as_ref(),
            if encoding == OPEN { "# EOF\n" } else { "" }.as_bytes()
        );
    }
    let Some(metric::Data::Sum(mut sum)) = metric.data.take() else {
        unreachable!()
    };
    sum.aggregation_temporality = AggregationTemporality::Delta as i32;
    metric.data = Some(metric::Data::Sum(sum));
    assert!(
        codecs
            .encode_bytes(&mut records(vec![metric]), &plan(&codecs, &PROM, 4096))
            .is_err()
    );
}
