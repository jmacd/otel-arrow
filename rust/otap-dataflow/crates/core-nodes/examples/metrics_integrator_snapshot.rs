// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Seal a captured or live DogStatsD datagram, then serve the recovered cut.

use otel_arrow_dfe_core_nodes::exporters::http_pull::SnapshotRouteConfig;
use otel_arrow_dfe_core_nodes::processors::metrics_integrator::{
    CounterRule, CounterSourceConfig, CounterTemporality, FirstCounter, LocalInput,
};
use otel_arrow_dfe_core_nodes::receivers::statsd_receiver::{CounterIngress, Dialect, LineCounts};
use otel_arrow_dfe_engine::runtime_services::PipelineRuntimeServices;
use otel_arrow_dfe_engine::state_dir::StateDirectory;
use otel_arrow_dfe_quiver::QuiverConfig;
use std::collections::BTreeMap;
use std::error::Error;
use std::io::{self, Write};
use std::net::Ipv4Addr;
use std::num::{NonZeroU16, NonZeroU32};
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::net::{TcpListener, UdpSocket};

const MINUTE: u64 = 60_000_000_000;
const FIXTURE_EPOCH: u64 = MINUTE;
const RAW_CAPACITY: u64 = 256 << 20;
const TIMEOUT_MS: NonZeroU32 = NonZeroU32::new(5000).expect("positive example timeout");
const USAGE: &str = "expected: seed|seed-udp NEW_DIRECTORY INCARNATION | serve DIRECTORY INCARNATION ROUTE.yaml [EPOCH_NS] | provision|provision-region STATE_ROOT INCARNATION INSTANCE EPOCH_NS | serve-instance STATE_ROOT INCARNATION INSTANCE EPOCH_NS ROUTE.yaml";

fn utc_now() -> Result<u64, Box<dyn Error>> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_nanos()
        .try_into()?)
}

async fn receive_one(
    socket: &UdpSocket,
    input: &mut CounterIngress,
) -> Result<(u64, LineCounts), Box<dyn Error>> {
    // Fit a full conventional UDP payload, including one over our parser's
    // smaller byte limit. Never pass a truncated prefix to the parser.
    let mut buffer = vec![0; 65536];
    let (size, peer) = socket.recv_from(&mut buffer).await?;
    let received = utc_now()?;
    Ok((
        received,
        input.observe(peer.ip(), received, &buffer[..size])?,
    ))
}

async fn wait_until(boundary: u64) -> Result<(), Box<dyn Error>> {
    loop {
        let remaining = boundary.saturating_sub(utc_now()?);
        if remaining == 0 {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_nanos(remaining)).await;
    }
}

async fn seed(config: QuiverConfig, incarnation: u128, live: bool) -> Result<(), Box<dyn Error>> {
    let mut input = CounterIngress::new(Dialect::DogStatsdV11);
    let (received, counts) = if live {
        let socket = UdpSocket::bind("127.0.0.1:0").await?;
        writeln!(
            io::stdout().lock(),
            "Send one DogStatsD datagram to {}",
            socket.local_addr()?
        )?;
        tokio::time::timeout(Duration::from_secs(120), receive_one(&socket, &mut input)).await??
    } else {
        let received = FIXTURE_EPOCH + 1;
        (
            received,
            input.observe(
                Ipv4Addr::LOCALHOST.into(),
                received,
                b"requests:3:4|c|#service:api",
            )?,
        )
    };
    if counts.accepted == 0 {
        return Err(format!("no counter line accepted: {counts:?}").into());
    }
    writeln!(io::stdout().lock(), "Datagram: {counts:?}")?;
    let epoch = (received - 1) / MINUTE * MINUTE;
    let cell_end = input.next_cell_end().ok_or("missing counter cell")?;
    let mut writer = FirstCounter::create(config, incarnation, RAW_CAPACITY, epoch).await?;
    if live {
        wait_until(cell_end).await?;
    }
    let metrics = input.flush_next(cell_end)?.ok_or("cell was not closed")?;
    let _ = writer.admit(vec![LocalInput::Metrics(metrics)]).await?;
    if live {
        wait_until(epoch + MINUTE).await?;
    }
    let head = writer
        .on_wakeup(epoch + MINUTE)
        .await?
        .ok_or("minute was not sealed")?;
    let point = head
        .point("api", CounterTemporality::Cumulative)
        .ok_or("missing service=api")?;
    writeln!(
        io::stdout().lock(),
        "commit {}: requests{{service=\"api\"}} = {} (epoch_ns={epoch})",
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
    match (mode.as_str(), rest) {
        ("seed" | "seed-udp", []) => {
            seed(
                QuiverConfig::builder().data_dir(directory).build()?,
                incarnation,
                mode == "seed-udp",
            )
            .await?
        }
        ("serve", [route_file, epoch @ ..]) if epoch.len() <= 1 => {
            let epoch = epoch
                .first()
                .map(|s| s.parse())
                .transpose()?
                .unwrap_or(FIXTURE_EPOCH);
            let config = QuiverConfig::builder().data_dir(directory).build()?;
            let writer = FirstCounter::resume(config, incarnation, RAW_CAPACITY, epoch).await?;
            serve(writer, "edge", route_file).await?;
        }
        ("provision" | "provision-region", [instance, epoch]) => {
            let root = StateDirectory::provision(Path::new(directory))?;
            let rule = if mode == "provision-region" {
                CounterRule::RegionalRequestsByService
            } else {
                CounterRule::RequestsByService
            };
            let _writer = rule
                .create_in(&root, instance, incarnation, RAW_CAPACITY, epoch.parse()?)
                .await?;
            writeln!(
                io::stdout().lock(),
                "Provisioned {instance} at genesis (epoch_ns={epoch})"
            )?;
        }
        ("serve-instance", [instance, epoch, route_file]) => {
            let root = StateDirectory::provision(Path::new(directory))?;
            let writer =
                FirstCounter::resume_in(&root, instance, incarnation, RAW_CAPACITY, epoch.parse()?)
                    .await?;
            serve(writer, instance, route_file).await?;
        }
        _ => return Err(USAGE.into()),
    }
    Ok(())
}

async fn serve(
    mut writer: FirstCounter,
    instance: &str,
    route_file: &str,
) -> Result<(), Box<dyn Error>> {
    let declaration: SnapshotRouteConfig<CounterSourceConfig> =
        serde_yaml::from_slice(&tokio::fs::read(route_file).await?)?;
    let services = PipelineRuntimeServices::new(Default::default())?;
    let readers = BTreeMap::from([(instance.into(), writer.bind_reader(NonZeroU16::MIN)?)]);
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
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::{Request, StatusCode};
    use otel_arrow_dfe_pdata::proto::opentelemetry::{
        common::v1::{AnyValue, KeyValue},
        metrics::v1::{AggregationTemporality, MetricsData, metric, number_data_point},
    };
    use prost::Message;

    /// Scenario: A real loopback UDP socket receives an oversized datagram with a valid prefix, then two valid counter lines.
    /// Guarantees: The first datagram leaves no state; the second supplies one socket receipt time for two accepted lines.
    #[tokio::test]
    async fn receives_complete_datagrams() -> Result<(), Box<dyn Error>> {
        use otel_arrow_dfe_core_nodes::receivers::statsd_receiver::{
            CELL_NS, CounterIngressError, MAX_DATAGRAM_BYTES,
        };
        let socket = UdpSocket::bind("127.0.0.1:0").await?;
        let sender = UdpSocket::bind("127.0.0.1:0").await?;
        let mut ingress = CounterIngress::new(Dialect::DogStatsdV11);
        let mut packet = b"requests:7|c|#service:api\n".to_vec();
        packet.resize(MAX_DATAGRAM_BYTES + 1, b'x');
        let addr = socket.local_addr()?;
        let _ = sender.send_to(&packet, addr).await?;
        let err = tokio::time::timeout(Duration::from_secs(60), receive_one(&socket, &mut ingress))
            .await?
            .unwrap_err();
        assert!(matches!(
            err.downcast_ref(),
            Some(CounterIngressError::DatagramTooLarge)
        ));
        assert!(ingress.next_cell_end().is_none());
        let _ = sender
            .send_to(
                b"requests:3|c|#service:api\nrequests:4|c|#service:api",
                addr,
            )
            .await?;
        let (received, counts) =
            tokio::time::timeout(Duration::from_secs(60), receive_one(&socket, &mut ingress))
                .await??;
        assert_eq!(
            counts,
            LineCounts {
                accepted: 2,
                ..Default::default()
            }
        );
        assert_eq!(
            ingress.next_cell_end(),
            Some(received.div_ceil(CELL_NS) * CELL_NS)
        );
        Ok(())
    }

    /// Scenario: A fresh edge-count fixture is sealed, closed, and served twice from the example's YAML after recovery.
    /// Guarantees: Both GETs select the named reader and return the same cumulative seven for the original epoch and minute without reseeding.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn repeated_configured_reads_after_restart() -> Result<(), Box<dyn Error>> {
        let parent = tempfile::tempdir()?;
        let config = QuiverConfig::builder()
            .data_dir(parent.path().join("edge"))
            .build()?;
        seed(config.clone(), 42, false).await?;
        let mut writer = FirstCounter::resume(config, 42, RAW_CAPACITY, FIXTURE_EPOCH).await?;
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
                (
                    FIXTURE_EPOCH,
                    FIXTURE_EPOCH + MINUTE,
                    Some(number_data_point::Value::AsInt(7))
                )
            );
        }
        Ok(())
    }
}
