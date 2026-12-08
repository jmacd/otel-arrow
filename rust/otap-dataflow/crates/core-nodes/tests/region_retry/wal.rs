// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::super::{CounterOracle, Observation, Point, Temporality};
use super::*;
use otel_arrow_dfe_core_nodes::{
    processors::metrics_integrator::{CounterTemporality, FirstCounter, InputOrdinal, LocalInput},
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
use otel_arrow_dfe_quiver::{
    BundleIndex, BundleRef, QuiverConfig, QuiverEngine, SegmentConfig, SegmentProvider,
    segment::SegmentSeq,
};
use std::{
    error::Error,
    num::{NonZeroU16, NonZeroU64},
    path::Path,
    time::Duration,
};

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

fn apply(region: &mut Region, input: LocalInput) -> Result<()> {
    let metrics = match input {
        LocalInput::Metrics(metrics) => metrics,
        LocalInput::Cutoff { boundary_unix_nano } => {
            assert_eq!(boundary_unix_nano, END * NS);
            region.sealed = true;
            return Ok(());
        }
    };
    for resource in decode_metrics(metrics.into()).resource_metrics {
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

fn ordinal(n: u64) -> InputOrdinal {
    InputOrdinal(NonZeroU64::new(n).expect("fixture ordinals start at one"))
}

async fn append(engine: &QuiverEngine, n: u64, input: LocalInput) -> Result<()> {
    let _ = engine
        .ingest_group(&[input.into_bundle(ordinal(n))?])
        .await?;
    Ok(())
}

async fn replay(engine: &QuiverEngine) -> Result<(Region, u64)> {
    engine.flush().await?;
    let store = engine.segment_store();
    let mut region = Region::default();
    let mut n = 0;
    for seq in 0..engine
        .replay_finalized_end()
        .ok_or("expected replay bookmark")?
        .raw()
    {
        let seq = SegmentSeq::new(seq);
        for i in 0..store.bundle_count(seq)? {
            n += 1;
            let bundle = store.read_bundle(BundleRef::new(seq, BundleIndex::new(i)))?;
            apply(&mut region, LocalInput::replay(bundle, ordinal(n))?)?;
        }
    }
    Ok((region, n))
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
    let config = store(&dir.path().join("region"))?;
    let open = || QuiverEngine::builder(config.clone());
    let engine = open().create_replay_bookmark("region", 1).build().await?;
    append(&engine, 1, batch(&east)).await?;
    assert_eq!(replay(&engine).await?.0.read("api", END).value, Some(5));
    append(&engine, 2, batch(&west)).await?;
    drop(engine); // West was durable but received no ACK.
    let engine = open().resume_replay_bookmark("region", 1).build().await?;
    let (region, n) = replay(&engine).await?;
    assert_eq!(n, 2);
    let expected = region.read("api", END);
    assert_eq!(expected.value, Some(12));
    assert!(expected.gaps.contains(&("west".into(), END)));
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
        expected.value.map(|n| Point(START, END, n))
    );

    let mut retry = west.clone();
    retry.resource_metrics.extend(east.resource_metrics);
    append(&engine, 3, batch(&retry)).await?;
    assert_eq!(replay(&engine).await?.0.read("api", END), expected);

    append(&engine, 4, correction(&west, 1, 2)?).await?;
    append(
        &engine,
        5,
        LocalInput::Cutoff {
            boundary_unix_nano: END * NS,
        },
    )
    .await?;
    append(&engine, 6, correction(&west, 2, 1)?).await?;
    drop(engine);
    let engine = open().resume_replay_bookmark("region", 1).build().await?;
    let (region, n) = replay(&engine).await?;
    assert_eq!((n, region.late), (6, 1));
    assert_eq!(
        region.read("api", END),
        ResultAtCut {
            value: Some(14),
            gaps: expected.gaps
        }
    );
    Ok(())
}
