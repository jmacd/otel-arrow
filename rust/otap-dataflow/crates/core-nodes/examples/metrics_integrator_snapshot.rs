// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Seed the post-ingress edge-count fixture or serve a previously sealed cut.

use otel_arrow_dfe_core_nodes::exporters::http_pull::SnapshotRouteConfig;
use otel_arrow_dfe_core_nodes::processors::metrics_integrator::{
    CounterSourceConfig, CounterTemporality, FirstCounter, LocalInput,
};
use otel_arrow_dfe_engine::runtime_services::PipelineRuntimeServices;
use otel_arrow_dfe_pdata::encode::encode_metrics_otap_batch;
use otel_arrow_dfe_pdata::otap::OtapArrowRecords;
use otel_arrow_dfe_pdata::proto::opentelemetry::{
    common::v1::{AnyValue, InstrumentationScope, KeyValue},
    metrics::v1::{
        AggregationTemporality, Metric, MetricsData, NumberDataPoint, ResourceMetrics,
        ScopeMetrics, Sum,
    },
    resource::v1::Resource,
};
use otel_arrow_dfe_quiver::QuiverConfig;
use std::collections::BTreeMap;
use std::error::Error;
use std::io::{self, Write};
use std::num::{NonZeroU16, NonZeroU32};
use tokio::net::TcpListener;

const EPOCH: u64 = 60_000_000_000;
const RAW_CAPACITY: u64 = 256 << 20;
const TIMEOUT_MS: NonZeroU32 = NonZeroU32::new(5000).expect("positive example timeout");
const USAGE: &str =
    "expected: seed NEW_DIRECTORY INCARNATION | serve DIRECTORY INCARNATION ROUTE.yaml";

fn edge_count() -> Result<LocalInput, Box<dyn Error>> {
    let point = NumberDataPoint::build()
        .attributes(vec![KeyValue::new("service", AnyValue::new_string("api"))])
        .start_time_unix_nano(EPOCH)
        .time_unix_nano(EPOCH + 10_000_000_000)
        .value_int(7i64)
        .finish();
    let metric = Metric::build()
        .name("requests".to_owned())
        .unit("1".to_owned())
        .data_sum(Sum::new(AggregationTemporality::Delta, true, vec![point]))
        .finish();
    let data = MetricsData::new(vec![ResourceMetrics::new(
        Resource::build()
            .attributes(vec![KeyValue::new(
                "network.peer.address",
                AnyValue::new_string("127.0.0.1"),
            )])
            .finish(),
        vec![ScopeMetrics::new(
            InstrumentationScope::build()
                .name("statsd".to_owned())
                .finish(),
            vec![metric],
        )],
    )]);
    let OtapArrowRecords::Metrics(records) = encode_metrics_otap_batch(&data)? else {
        return Err("fixture did not encode as native metrics".into());
    };
    Ok(LocalInput::Metrics(records))
}

async fn seed(config: QuiverConfig, incarnation: u128) -> Result<(), Box<dyn Error>> {
    let mut writer = FirstCounter::create(config, incarnation, RAW_CAPACITY, EPOCH).await?;
    let _ = writer.admit(vec![edge_count()?]).await?;
    let head = writer
        .on_wakeup(2 * EPOCH)
        .await?
        .ok_or("minute was not sealed")?;
    let point = head
        .point("api", CounterTemporality::Cumulative)
        .ok_or("missing service=api")?;
    writeln!(
        io::stdout().lock(),
        "commit {}: requests{{service=\"api\"}} = {}",
        head.sequence,
        point.value
    )?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [mode, directory, incarnation, rest @ ..] = args.as_slice() else {
        return Err(USAGE.into());
    };
    let incarnation = incarnation.parse::<u128>()?;
    let config = QuiverConfig::builder().data_dir(directory).build()?;
    match (mode.as_str(), rest) {
        ("seed", []) => seed(config, incarnation).await?,
        ("serve", [route_file]) => {
            let declaration: SnapshotRouteConfig<CounterSourceConfig> =
                serde_yaml::from_slice(&tokio::fs::read(route_file).await?)?;
            let services = PipelineRuntimeServices::new(Default::default())?;
            let mut writer = FirstCounter::resume(config, incarnation, RAW_CAPACITY, EPOCH).await?;
            let readers = BTreeMap::from([("edge".into(), writer.bind_reader(NonZeroU16::MIN)?)]);
            let route = declaration.bind(services.codecs(), |source| source.resolve(&readers))?;
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            writeln!(
                io::stdout().lock(),
                "Serving the configured route on http://{}",
                listener.local_addr()?
            )?;
            tokio::select! {
                result = route.serve_loopback(listener, NonZeroU16::MIN, TIMEOUT_MS) => result?,
                result = tokio::signal::ctrl_c() => result?,
            }
        }
        _ => return Err(USAGE.into()),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::{Request, StatusCode};
    use otel_arrow_dfe_pdata::proto::opentelemetry::metrics::v1::{metric, number_data_point};
    use prost::Message;

    /// Scenario: A fresh edge-count fixture is sealed, closed, and served twice from the example's YAML after recovery.
    /// Guarantees: Both GETs select the named reader and return the same cumulative seven for the original epoch and minute without reseeding.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn repeated_configured_reads_after_restart() -> Result<(), Box<dyn Error>> {
        let parent = tempfile::tempdir()?;
        let config = QuiverConfig::builder()
            .data_dir(parent.path().join("edge"))
            .build()?;
        seed(config.clone(), 42).await?;
        let mut writer = FirstCounter::resume(config, 42, RAW_CAPACITY, EPOCH).await?;
        let declaration: SnapshotRouteConfig<CounterSourceConfig> =
            serde_yaml::from_str(include_str!("counter-route.yaml"))?;
        let services = PipelineRuntimeServices::new(Default::default())?;
        let readers = BTreeMap::from([("edge".into(), writer.bind_reader(NonZeroU16::MIN)?)]);
        let route = declaration.bind(services.codecs(), |s| s.resolve(&readers))?;
        drop(readers);
        let get = Request::get("/snapshot/metrics").body(())?;
        for _ in 0..2 {
            let response = route.respond(&get)?;
            assert_eq!(response.status(), StatusCode::OK);
            let decoded = MetricsData::decode(response.into_body())?;
            let metric = &decoded.resource_metrics[0].scope_metrics[0].metrics[0];
            assert_eq!(metric.name, "requests");
            let Some(metric::Data::Sum(sum)) = &metric.data else {
                panic!("expected a sum")
            };
            assert_eq!(
                sum.aggregation_temporality,
                AggregationTemporality::Cumulative as i32
            );
            let [point] = sum.data_points.as_slice() else {
                panic!("expected one service point")
            };
            assert_eq!(
                point.attributes,
                [KeyValue::new("service", AnyValue::new_string("api"))]
            );
            assert_eq!(
                (
                    point.start_time_unix_nano,
                    point.time_unix_nano,
                    point.value
                ),
                (EPOCH, 2 * EPOCH, Some(number_data_point::Value::AsInt(7)))
            );
        }
        Ok(())
    }
}
