// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::{CodecService, EncodingPlan};
use otel_arrow_dfe_pdata::{
    proto::opentelemetry::{
        common::v1::{AnyValue, KeyValue},
        metrics::v1::{
            Metric, MetricsData, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, metric,
            number_data_point,
        },
    },
    testing::round_trip::encode_metrics,
};

fn point(n: i64) -> NumberDataPoint {
    NumberDataPoint {
        time_unix_nano: 20,
        start_time_unix_nano: 10,
        value: Some(number_data_point::Value::AsInt(n)),
        ..Default::default()
    }
}

fn counter(name: &str, points: Vec<NumberDataPoint>) -> Metric {
    Metric {
        name: name.into(),
        unit: "1".into(),
        data: Some(metric::Data::Sum(Sum {
            is_monotonic: true,
            aggregation_temporality: AggregationTemporality::Delta as i32,
            data_points: points,
        })),
        ..Default::default()
    }
}

fn gauge(name: &str, unit: &str, points: Vec<NumberDataPoint>) -> Metric {
    Metric {
        name: name.into(),
        unit: unit.into(),
        data: Some(metric::Data::Gauge(
            otel_arrow_dfe_pdata::proto::opentelemetry::metrics::v1::Gauge {
                data_points: points,
            },
        )),
        ..Default::default()
    }
}

/// Scenario: Only the plain StatsD codec is configured with a temperature gauge; callers supply mismatched descriptors, repeated levels or lossy numeric values.
/// Guarantees: A gauge requires its own encoding's matching unit, finite and exactly representable levels, unflagged observations and only one level per wire identity.
#[test]
fn checks_gauge_mapping_and_numeric_fidelity() {
    use otel_arrow_dfe_config::codecs::CodecsConfig;
    let config: CodecsConfig =
        serde_yaml::from_str("bindings: {statsd: {options: {gauge_units: {t: Cel}}}}").unwrap();
    let codecs = crate::CodecServiceBuilder::from_global_registry()
        .unwrap()
        .with_configuration(CodecsConfig::resolve([&config]))
        .build()
        .unwrap();
    let plan = |enc| EncodingPlan::resolve(codecs.registry(), &enc, Default::default()).unwrap();
    let plain = plan(STATSD_ENCODING);
    let mut sample = point(0);
    sample.value = Some(number_data_point::Value::AsDouble(-0.0));
    let mut zero = records(vec![gauge("t", "Cel", vec![sample])]);
    assert_eq!(
        codecs.encode_bytes(&mut zero, &plain).unwrap().as_ref(),
        b"t:0|g"
    );
    assert!(
        codecs
            .encode_bytes(&mut zero, &plan(DOGSTATSD_V11_ENCODING))
            .is_err()
    );
    let mut flagged = point(1);
    flagged.flags = 1;
    let mut nan = point(0);
    nan.value = Some(number_data_point::Value::AsDouble(f64::NAN));
    for invalid in [
        counter("t", vec![point(1)]),
        gauge("t", "K", vec![point(1)]),
        gauge("other", "Cel", vec![point(1)]),
        gauge("t", "Cel", vec![point((1i64 << 53) + 1)]),
        gauge("t", "Cel", vec![point(i64::MAX)]),
        gauge("t", "Cel", vec![nan]),
        gauge("t", "Cel", vec![flagged]),
        gauge("t", "Cel", vec![point(1), point(2)]),
    ] {
        assert!(
            codecs
                .encode_bytes(
                    &mut records(vec![counter("ok", vec![point(1)]), invalid]),
                    &plain
                )
                .is_err()
        );
    }
    for n in [1_i64 << 54, i64::MIN] {
        let bytes = codecs
            .encode_bytes(
                &mut records(vec![gauge("t", "Cel", vec![point(n)])]),
                &plain,
            )
            .unwrap();
        let line = str::from_utf8(&bytes).unwrap().lines().next_back().unwrap();
        let level: f64 = line
            .strip_prefix("t:")
            .unwrap()
            .strip_suffix("|g")
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(level as i128, i128::from(n));
    }
}

/// Scenario: Thirty-two negative plain gauges need exactly 64 lines; a further negative gauge still fits the point and byte ceilings.
/// Guarantees: Reset lines count against the wire line limit, whereas the same DogStatsD batch fits using one packed assignment per point.
#[test]
fn expanded_gauge_pairs_count_as_two_wire_lines() {
    let names: std::collections::BTreeMap<_, _> =
        (0..33).map(|i| (format!("g{i}"), "1".to_owned())).collect();
    let metrics: Vec<_> = names
        .keys()
        .map(|n| gauge(n, "1", vec![point(-1)]))
        .collect();
    let units = Arc::new(GaugeUnits::try_from(names).unwrap());
    let encode = |dialect, metrics| {
        Encoder {
            units: Some(units.clone()),
            ..Encoder::new(dialect, Default::default())
        }
        .body(&mut records(metrics))
    };
    let full = encode(Dialect::Plain, metrics[..32].to_vec()).unwrap();
    assert_eq!(str::from_utf8(&full).unwrap().lines().count(), 64);
    assert!(encode(Dialect::Plain, metrics.clone()).is_err());
    let packed = encode(Dialect::Dog, metrics).unwrap();
    assert_eq!(str::from_utf8(&packed).unwrap().lines().count(), 33);
}

fn records(metrics: Vec<Metric>) -> OtapArrowRecords {
    encode_metrics(&MetricsData {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Default::default()),
            scope_metrics: vec![ScopeMetrics {
                scope: Some(Default::default()),
                metrics,
                ..Default::default()
            }],
            ..Default::default()
        }],
    })
}

/// Scenario: Two equal-tag increments arrive in different key orders, first as an integral double and then as an integer above 2^53.
/// Guarantees: Only the DogStatsD encoder accepts the labels; it writes exact values in canonical tag order and refuses an aggregate that a fresh receiving cell cannot hold.
#[test]
fn emits_exact_deltas_and_checks_their_combined_value() {
    let codecs = CodecService::new().unwrap();
    let plan = |id| EncodingPlan::resolve(codecs.registry(), &id, Default::default()).unwrap();
    let dog = plan(DOGSTATSD_V11_ENCODING);
    assert!(!dog.codec().can_decode());
    let mut a = point(0);
    a.value = Some(number_data_point::Value::AsDouble(7.0));
    a.attributes = vec![
        KeyValue::new("zone", AnyValue::new_string("us:west")),
        KeyValue::new("service", AnyValue::new_string("api")),
    ];
    let mut b = a.clone();
    b.attributes.reverse();
    b.value = Some(number_data_point::Value::AsInt((1_i64 << 53) + 1));
    let mut input = records(vec![counter("r.q", vec![a.clone(), b.clone()])]);
    assert!(
        codecs
            .encode_bytes(&mut input, &plan(STATSD_ENCODING))
            .is_err()
    );
    let body = codecs.encode_bytes(&mut input, &dog).unwrap();
    let mut lines: Vec<_> = str::from_utf8(&body).unwrap().split('\n').collect();
    lines.sort_unstable();
    assert_eq!(
        lines,
        [
            "r.q:7|c|#service:api,zone:us:west",
            "r.q:9007199254740993|c|#service:api,zone:us:west"
        ]
    );
    b.value = Some(number_data_point::Value::AsInt(i64::MAX));
    assert!(
        codecs
            .encode_bytes(&mut records(vec![counter("r.q", vec![a, b])]), &dog)
            .is_err()
    );
}

/// Scenario: An otherwise valid batch contains an incompatible descriptor, a flagged or inexact point, or tags that would become extra wire fields.
/// Guarantees: Encoding fails as a unit instead of emitting the valid prefix, treating absence as zero, rounding a counter, or changing its identity.
#[test]
fn refuses_lossy_or_ambiguous_datagrams() {
    let encoder = Encoder::new(Dialect::Dog, Default::default());
    let rejects = |bad| {
        assert!(
            encoder
                .body(&mut records(vec![counter("good", vec![point(7)]), bad]))
                .is_err()
        )
    };
    let mut cumulative = counter("n", vec![point(9)]);
    let Some(metric::Data::Sum(ref mut sum)) = cumulative.data else {
        unreachable!()
    };
    sum.aggregation_temporality = AggregationTemporality::Cumulative as i32;
    rejects(cumulative);
    let mut gauge = counter("n", vec![]);
    gauge.data = Some(metric::Data::Gauge(Default::default()));
    rejects(gauge);
    let mut unit = counter("n", vec![point(1)]);
    unit.unit = "ms".into();
    rejects(unit);
    rejects(counter("in:jected", vec![point(0)]));
    rejects(counter("n", vec![point(-1)]));
    for v in [0.5, f64::INFINITY, i64::MAX as f64] {
        let mut p = point(1);
        p.value = Some(number_data_point::Value::AsDouble(v));
        rejects(counter("n", vec![p]));
    }
    let mut absent = point(0);
    absent.flags = 1;
    rejects(counter("n", vec![absent]));
    for (k, v) in [
        ("key:", "v"),
        ("ok", "x,y:z"),
        ("ok", "v|@0.5"),
        ("ok", "v\nn:9|c"),
        ("ok", ""),
    ] {
        let mut p = point(1);
        p.attributes = vec![KeyValue::new(k, AnyValue::new_string(v))];
        rejects(counter("n", vec![p]));
    }
    let mut p = point(1);
    p.attributes = vec![
        KeyValue::new("k", AnyValue::new_string("a")),
        KeyValue::new("k", AnyValue::new_string("b")),
    ];
    rejects(counter("n", vec![p]));
}

/// Scenario: A 64-line counter body exactly fills the receiver's byte ceiling; one digit, one additional line, or a smaller plan exceeds a limit.
/// Guarantees: Exact limits succeed, smaller ceilings reject the whole packet, and an empty projection emits no observation.
#[test]
fn enforces_whole_packet_limits() {
    let name = "r".repeat(123);
    let mut points = vec![point(1); 64];
    points[63] = point(10);
    let mut input = records(vec![counter(&name, points.clone())]);
    let codec = Encoder::new(Dialect::Plain, Default::default());
    assert_eq!(codec.body(&mut input).unwrap().len(), 8192);
    assert!(matches!(
        Encoder::new(
            Dialect::Plain,
            EncodePolicy {
                max_encoded_size: std::num::NonZeroUsize::new(8191)
            }
        )
        .body(&mut input),
        Err(CodecError::EncodedSizeLimitExceeded {
            limit: 8191,
            actual: 8192,
            ..
        })
    ));
    points[63] = point(100);
    assert!(matches!(
        codec.body(&mut records(vec![counter(&name, points)])),
        Err(CodecError::EncodedSizeLimitExceeded { limit: 8192, .. })
    ));
    assert!(
        codec
            .body(&mut records(vec![counter("r", vec![point(0); 65])]))
            .is_err()
    );
    assert!(
        codec
            .body(&mut OtapArrowRecords::Metrics(Default::default()))
            .unwrap()
            .is_empty()
    );
}

/// Scenario: Eight valid tags bring a single counter line exactly to the ingress limit, then one tag grows by a byte.
/// Guarantees: A full 1024-byte line remains encodable and a 1025-byte line fails even when the datagram has ample capacity.
#[test]
fn enforces_line_limit_independently_of_packet_limit() {
    let codec = Encoder::new(Dialect::Dog, Default::default());
    let mut p = point(1);
    p.attributes = (0..8)
        .map(|i| {
            KeyValue::new(
                format!("k{i}").as_str(),
                AnyValue::new_string("x".repeat(if i == 7 { 125 } else { 123 }).as_str()),
            )
        })
        .collect();
    assert_eq!(
        codec
            .body(&mut records(vec![counter("n", vec![p.clone()])]))
            .unwrap()
            .len(),
        1024
    );
    p.attributes[0] = KeyValue::new("k0", AnyValue::new_string("x".repeat(124).as_str()));
    assert!(
        codec
            .body(&mut records(vec![counter("n", vec![p])]))
            .is_err()
    );
}
