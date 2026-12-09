// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::super::{CounterOracle, Observation, Point, Temporality};
use super::*;
use otel_arrow_dfe_core_nodes::{
    processors::metrics_integrator::{
        CounterRule, CounterTemporality, FirstCounter, JournalError, LocalInput,
    },
    receivers::statsd_receiver::{CounterIngress, Dialect},
};
use otel_arrow_dfe_pdata::{
    OtapArrowRecords,
    proto::opentelemetry::{
        common::v1::{AnyValue, any_value},
        metrics::v1::{
            AggregationTemporality, DataPointFlags, MetricsData, NumberDataPoint, metric,
            number_data_point,
        },
    },
    testing::round_trip::{decode_metrics, encode_metrics},
};
use otel_arrow_dfe_quiver::{QuiverConfig, SegmentConfig};
use std::{error::Error, num::NonZeroU16, path::Path, time::Duration};

const NS: u64 = 1_000_000_000;
type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn store(path: &Path) -> Result<QuiverConfig> {
    Ok(QuiverConfig::builder()
        .data_dir(path)
        .segment(SegmentConfig {
            max_open_duration: Duration::MAX,
            ..Default::default()
        })
        .build()?)
}

async fn edge_point(path: &Path, writer: &str, start: u64, packet: &[u8]) -> Result<MetricsData> {
    let config = store(path)?;
    let mut edge = FirstCounter::create(config.clone(), 42, 256 << 20, start * NS).await?;
    edge.set_spatial_id(writer)?;
    let mut ingress = CounterIngress::new(Dialect::DogStatsdV11);
    assert_eq!(
        ingress
            .observe(std::net::Ipv4Addr::LOCALHOST.into(), start * NS + 1, packet)?
            .accepted,
        1
    );
    let cell = ingress
        .flush_next((start + 10) * NS)?
        .ok_or("missing receiver cell")?;
    let _ = edge.admit(vec![LocalInput::Metrics(cell)]).await?;
    let _ = edge
        .on_wakeup((start + MINUTE) * NS)
        .await?
        .ok_or("edge did not seal")?;
    let reader = edge.bind_reader(NonZeroU16::MIN)?;
    let snapshot = reader
        .try_pin(None)?
        .ok_or("missing public edge point")?
        .intermediate_snapshot(CounterTemporality::Delta)?;
    let published = decode_metrics(snapshot.metrics.into());
    let _ = edge
        .on_wakeup((start + 2 * MINUTE) * NS)
        .await?
        .ok_or("missing second seal")?;
    let idle = reader.try_pin(None)?.ok_or("missing idle seal")?;
    let empty = idle.intermediate_snapshot(CounterTemporality::Delta)?;
    assert!(
        decode_metrics(empty.metrics.into())
            .resource_metrics
            .is_empty()
    );
    let cumulative = idle.intermediate_snapshot(CounterTemporality::Cumulative)?;
    let mut cumulative = decode_metrics(cumulative.metrics.into());
    let p = single_point(&mut cumulative)?;
    assert_eq!(
        (p.start_time_unix_nano, p.time_unix_nano),
        (start * NS, (start + 2 * MINUTE) * NS)
    );
    assert!(
        matches!(p.attributes.iter().find(|kv| kv.key == "__spatial").and_then(|kv| kv.value.as_ref()?.value.as_ref()),
        Some(any_value::Value::StringValue(id)) if id == writer)
    );
    drop(idle);
    drop(edge);
    let mut resumed = FirstCounter::resume(config, 42, 256 << 20, start * NS).await?;
    assert!(resumed.set_spatial_id("different").is_err());
    let retry = resumed
        .bind_reader(NonZeroU16::MIN)?
        .try_pin(Some(snapshot.commit))?
        .ok_or("missing retained edge point")?
        .intermediate_snapshot(CounterTemporality::Delta)?;
    let mut retried = decode_metrics(retry.metrics.into());
    assert_eq!(retried, published);
    assert_eq!(report(single_point(&mut retried)?)?.writer, writer);
    Ok(retried)
}

fn single_point(data: &mut MetricsData) -> Result<&mut NumberDataPoint> {
    let [resource] = data.resource_metrics.as_mut_slice() else {
        return Err("expected one resource".into());
    };
    let [scope] = resource.scope_metrics.as_mut_slice() else {
        return Err("expected one scope".into());
    };
    let [metric] = scope.metrics.as_mut_slice() else {
        return Err("expected one metric".into());
    };
    let Some(metric::Data::Sum(sum)) = &mut metric.data else {
        return Err("expected a sum".into());
    };
    let [p] = sum.data_points.as_mut_slice() else {
        return Err("expected one service point".into());
    };
    Ok(p)
}

fn batch(data: &MetricsData) -> LocalInput {
    let OtapArrowRecords::Metrics(metrics) = encode_metrics(data) else {
        unreachable!("metrics fixture")
    };
    LocalInput::Metrics(metrics)
}

fn correction(data: &MetricsData, ordinal_after_first: i64, delta: i64) -> Result<LocalInput> {
    let mut copy = data.clone();
    let p = single_point(&mut copy)?;
    p.value = Some(number_data_point::Value::AsInt(delta));
    let revision = report(p)?
        .revision
        .checked_add(ordinal_after_first)
        .ok_or("fixture revision overflow")?;
    p.attributes
        .iter_mut()
        .find(|kv| kv.key == "__temporal")
        .ok_or("missing revision on retained point")?
        .value = Some(AnyValue::new_int(revision));
    Ok(batch(&copy))
}

fn report(p: &NumberDataPoint) -> Result<Report<'_>> {
    let attr = |name| {
        p.attributes
            .iter()
            .find(|kv| kv.key == name)
            .and_then(|kv| kv.value.as_ref()?.value.as_ref())
    };
    let (
        Some(any_value::Value::StringValue(writer)),
        Some(any_value::Value::IntValue(revision)),
        Some(any_value::Value::StringValue(service)),
    ) = (attr("__spatial"), attr("__temporal"), attr("service"))
    else {
        return Err("missing or mistyped regional point attribute".into());
    };
    assert_eq!(p.attributes.len(), 3, "unexpected point dimension");
    assert!(p.time_unix_nano.is_multiple_of(NS));
    assert_eq!(
        p.time_unix_nano.checked_sub(p.start_time_unix_nano),
        Some(MINUTE * NS)
    );
    let delta = match (p.flags, &p.value) {
        (0, Some(number_data_point::Value::AsInt(n))) => Some(*n),
        (f, _) if f == DataPointFlags::NoRecordedValueMask as u32 => None,
        _ => return Err("unsupported input value or flags".into()),
    };
    Ok(Report {
        writer,
        service,
        end: p.time_unix_nano / NS,
        revision: *revision,
        reading: Reading {
            delta,
            ..Reading::default()
        },
    })
}

fn apply(region: &mut Region, input: &LocalInput) -> Result<()> {
    let metrics = match input {
        LocalInput::Metrics(metrics) => metrics,
        LocalInput::Cutoff { boundary_unix_nano } => {
            assert_eq!(*boundary_unix_nano, END * NS);
            region.sealed = true;
            return Ok(());
        }
    };
    for resource in decode_metrics(metrics.clone().into()).resource_metrics {
        for scope in resource.scope_metrics {
            assert_eq!(
                scope.scope.as_ref().map(|s| s.name.as_str()),
                Some("metrics_integrator")
            );
            for metric in scope.metrics {
                assert_eq!(
                    (metric.name.as_str(), metric.unit.as_str()),
                    ("requests", "1")
                );
                let Some(metric::Data::Sum(sum)) = metric.data else {
                    return Err("expected a sum".into());
                };
                assert!(
                    sum.is_monotonic
                        && sum.aggregation_temporality == AggregationTemporality::Delta as i32
                );
                for p in &sum.data_points {
                    region.observe(report(p)?)?;
                }
            }
        }
    }
    Ok(())
}

async fn append(region: &mut FirstCounter, oracle: &mut Region, input: LocalInput) -> Result<()> {
    apply(oracle, &input)?;
    let _ = region.admit(vec![input]).await?;
    Ok(())
}

/// Scenario: The region admits two real edge observations to its WAL, loses west's ACK, and receives both a rebatched retry and a new correction after restart.
/// Guarantees: The staged result matches the direct twelve; a new local ordinal adds nothing, while west's +2 revision survives cutoff and replay as fourteen.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn recover_then_retry_ordinary_otap_points() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let east = edge_point(
        &dir.path().join("east"),
        "east",
        START + 2 * MINUTE,
        b"requests:5|c|#service:api",
    )
    .await?;
    let west = edge_point(
        &dir.path().join("west"),
        "west",
        START,
        b"requests:3:4|c|#service:api",
    )
    .await?;
    let mut direct = CounterOracle::new(START);
    for (writer, start, value) in [("west", START, 3 + 4), ("east", START + 2 * MINUTE, 5)] {
        direct.observe(Observation {
            writer,
            service: "api",
            temporality: Temporality::Delta,
            start: Some(start),
            end: start + 10,
            value,
        })?;
    }
    for i in 1..5 {
        let _ = direct.seal(START + i * MINUTE)?;
    }
    assert_eq!(
        direct.seal(END)?.read("api", Temporality::Cumulative),
        Some(Point(START, END, 12))
    );
    let rule = CounterRule::RegionalRequestsByService;
    for corrected in [false, true] {
        let config = store(
            &dir.path()
                .join(if corrected { "corrected" } else { "region" }),
        )?;
        let mut region = rule
            .create(config.clone(), 1, 256 << 20, START * NS)
            .await?;
        let mut oracle = Region::default();
        append(&mut region, &mut oracle, batch(&east)).await?;
        assert_eq!(oracle.read("api", END).value, Some(5));
        append(&mut region, &mut oracle, batch(&west)).await?;
        drop(region); // West's raw input reached the WAL; its response was lost.
        assert!(
            FirstCounter::resume(config.clone(), 1, 256 << 20, START * NS)
                .await
                .is_err()
        );
        let mut region = rule
            .resume(config.clone(), 1, 256 << 20, START * NS)
            .await?;
        let mut final_reader = west.clone();
        single_point(&mut final_reader)?
            .attributes
            .retain(|kv| kv.key == "service");
        assert!(matches!(
            region.admit(vec![batch(&final_reader)]).await,
            Err(JournalError::RejectedRegionalInput(_))
        ));
        assert!(matches!(
            region.admit(vec![correction(&west, 1, i64::MAX)?]).await,
            Err(JournalError::RejectedRegionalInput(_))
        ));
        assert!(matches!(
            region
                .admit(vec![correction(&west, 1, 99)?, correction(&west, 0, 8)?])
                .await,
            Err(JournalError::RejectedRegionalInput(_))
        ));
        let mut retry = west.clone();
        retry.resource_metrics.extend(east.resource_metrics.clone());
        append(&mut region, &mut oracle, batch(&retry)).await?;
        if corrected {
            append(&mut region, &mut oracle, correction(&west, 1, 2)?).await?;
        }
        let expected = oracle.read("api", END);
        assert_eq!(expected.value, Some(if corrected { 14 } else { 12 }));
        let mut early = west.clone();
        let p = single_point(&mut early)?;
        p.start_time_unix_nano += (END - START) * NS;
        p.time_unix_nano += (END - START) * NS;
        if corrected {
            p.flags = DataPointFlags::NoRecordedValueMask as u32;
            p.value = Some(number_data_point::Value::AsInt(999)); // Absent, regardless of placeholder.
        } else {
            p.value = Some(number_data_point::Value::AsInt(0));
        }
        let mut too_early = early.clone();
        let future = single_point(&mut too_early)?;
        future.start_time_unix_nano += (END - START) * NS;
        future.time_unix_nano += (END - START) * NS;
        assert!(matches!(
            region.admit(vec![batch(&too_early)]).await,
            Err(JournalError::RejectedRegionalInput(_))
        ));
        let _ = region
            .admit(vec![
                batch(&early),
                LocalInput::Cutoff {
                    boundary_unix_nano: END * NS,
                },
            ])
            .await?;
        let head = region
            .evaluate_next()
            .await?
            .ok_or("missing first regional cut")?;
        assert_eq!(
            head.regional_gaps()
                .filter(|(_, svc, _)| *svc == "api")
                .map(|(w, _, end)| (w.to_owned(), end / NS))
                .collect::<BTreeSet<_>>(),
            expected.gaps
        );
        let point = head
            .point("api", CounterTemporality::Delta)
            .ok_or("missing regional delta")?;
        assert_eq!(
            (point.start, point.end, Some(point.value)),
            (START * NS, END * NS, expected.value)
        );
        let lease = region
            .bind_reader(NonZeroU16::MIN)?
            .try_pin(None)?
            .ok_or("missing regional lease")?;
        let mut decoded = decode_metrics(lease.snapshot(CounterTemporality::Delta)?.metrics.into());
        let p = single_point(&mut decoded)?;
        assert_eq!(
            (p.start_time_unix_nano, p.time_unix_nano),
            (START * NS, END * NS)
        );
        assert_eq!(p.value, expected.value.map(number_data_point::Value::AsInt));
        drop(region);
        let mut region = rule
            .resume(config.clone(), 1, 256 << 20, START * NS)
            .await?;
        let _ = region
            .admit(vec![batch(&west), batch(&early), correction(&west, 2, 1)?])
            .await?;
        let next = region
            .on_wakeup((END + 5 * MINUTE) * NS)
            .await?
            .ok_or("missing second window")?;
        assert_eq!(
            next.late_points, 1,
            "only the new post-cutoff revision was late"
        );
        assert_eq!(
            next.point("api", CounterTemporality::Delta)
                .map(|p| p.value),
            (!corrected).then_some(0)
        );
        assert_eq!(
            next.point("api", CounterTemporality::Cumulative)
                .map(|p| p.value),
            expected.value
        );
        assert_eq!(
            next.regional_gaps().count(),
            9,
            "east missed five minutes; west explicitly reported in one"
        );
        drop(region);
        let region = rule.resume(config, 1, 256 << 20, START * NS).await?;
        assert_eq!(
            lease
                .regional_gaps()
                .map(|(w, _, end)| (w.to_owned(), end / NS))
                .collect::<BTreeSet<_>>(),
            expected.gaps
        );
        assert_eq!(
            region
                .checkpoint()?
                .ok_or("missing recovered window")?
                .regional_gaps()
                .count(),
            9
        );
    }
    Ok(())
}
