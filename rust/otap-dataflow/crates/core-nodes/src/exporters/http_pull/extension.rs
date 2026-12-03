// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::SnapshotRouteConfig;
use crate::processors::metrics_integrator::CounterSourceConfig;
use linkme::distributed_slice;
use otel_arrow_dfe_config::{error::Error as ConfigError, validation::deserialize_typed_config};
use otel_arrow_dfe_engine::{
    ExtensionFactory, error::Error, extension::ExtensionWrapper,
    runtime_services::PipelineRuntimeServices,
};
use otel_arrow_dfe_otap::OTAP_EXTENSION_FACTORIES;
use serde::Deserialize;
use std::io;
use std::net::SocketAddr;
use std::num::{NonZeroU16, NonZeroU32};
use tokio::net::TcpSocket;

#[derive(Debug, thiserror::Error)]
#[error("cannot listen on {addr}: {source}")]
struct ListenError {
    addr: SocketAddr,
    source: io::Error,
}

const HTTP_PULL_URN: &str = "urn:otel:extension:http_pull";
otel_arrow_dfe_telemetry::otel_component_scope!(
    urn = HTTP_PULL_URN,
    target = "otel.extension.http_pull"
);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    listening_addr: SocketAddr,
    max_connections: NonZeroU16,
    connection_timeout_ms: NonZeroU32,
    route: SnapshotRouteConfig<CounterSourceConfig>,
}

fn invalid(error: impl ToString) -> ConfigError {
    ConfigError::InvalidUserConfig {
        error: error.to_string(),
    }
}

impl Config {
    fn parse(value: &serde_json::Value) -> Result<Self, ConfigError> {
        let config: Self = deserialize_typed_config(value)?;
        if !config.listening_addr.ip().is_loopback() {
            return Err(invalid("http_pull requires a loopback listening_addr"));
        }
        config
            .route
            .validate()
            .map_err(invalid)?
            .validate_instance()
            .map_err(invalid)?;
        Ok(config)
    }

    fn bind(
        self,
        services: &PipelineRuntimeServices,
        name: otel_arrow_dfe_config::ExtensionId,
    ) -> Result<(SocketAddr, impl Future<Output = Result<(), Error>> + use<>), Error> {
        let route =
            self.route
                .bind_pipeline(services)
                .map_err(|source| Error::ExtensionService {
                    extension: name.clone(),
                    source: Box::new(source),
                })?;
        let addr = self.listening_addr;
        let listen = || -> io::Result<_> {
            let socket = if addr.is_ipv4() {
                TcpSocket::new_v4()?
            } else {
                TcpSocket::new_v6()?
            };
            // Restart the same Unix listener while old connections are in TIME_WAIT;
            // never opt into sharing a live listener (or Windows SO_REUSEADDR).
            #[cfg(unix)]
            socket.set_reuseaddr(true)?;
            socket.bind(addr)?;
            let listener = socket.listen(128)?;
            Ok((listener.local_addr()?, listener))
        };
        let (actual, listener) = listen().map_err(|source| Error::ExtensionService {
            extension: name.clone(),
            source: Box::new(ListenError { addr, source }),
        })?;
        Ok((actual, async move {
            route
                .serve_loopback(listener, self.max_connections, self.connection_timeout_ms)
                .await
                .map_err(|source| Error::ExtensionService {
                    extension: name,
                    source: Box::new(source),
                })
        }))
    }
}

/// Pipeline-hosted loopback GETs against an explicitly exported snapshot.
#[allow(unsafe_code)]
#[otel_arrow_dfe_engine::component_inventory(category = Extension, description = "Serves committed pipeline snapshots over loopback HTTP", attributes(protocol = "HTTP", auth = "NONE", feature_flag = "http-pull"))]
#[distributed_slice(OTAP_EXTENSION_FACTORIES)]
pub static HTTP_PULL_EXTENSION: ExtensionFactory = ExtensionFactory {
    name: HTTP_PULL_URN,
    description: "Serves a codec-negotiated snapshot route from the local pipeline",
    documentation_url: "",
    capabilities: None,
    create: |_, name, user, runtime| {
        let config = Config::parse(&user.config)?;
        ExtensionWrapper::builder(name.clone(), user, runtime)
            .background_after_recovery(move |services| {
                let (addr, run) = config.bind(services, name.clone())?;
                otel_info!("http_pull.listening", extension = %name, address = %addr);
                Ok(run)
            })
            .map_err(invalid)
    },
    validate_config: |value| Config::parse(value).map(drop),
};

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn declaration() -> Value {
        let doc: Value = serde_yaml::from_str(include_str!(
            "../../../../../configs/statsd-integrator.yaml"
        ))
        .unwrap();
        doc["groups"]["default"]["pipelines"]["main"]["extensions"]["snapshot"]["config"].clone()
    }

    /// Scenario: A configured listener uses the sample route or a public address, zero budget, invalid selector, query path or duplicate offer.
    /// Guarantees: Static validation checks the sample without a writer and rejects invalid declarations without opening a socket.
    #[test]
    fn validates_loopback_and_route_without_io() {
        let validate = HTTP_PULL_EXTENSION.validate_config;
        validate(&declaration()).unwrap();
        for (path, value) in [
            ("/listening_addr", json!("0.0.0.0:9464")),
            ("/listening_addr", json!("[::]:9464")),
            ("/max_connections", json!(0)),
            ("/connection_timeout_ms", json!(0)),
            ("/route/source/instance", json!("../edge")),
            ("/route/path", json!("/a?q=b")),
            ("/route/max_response_bytes", json!(0)),
            ("/route/offers", json!([])),
            (
                "/route/offers",
                json!([{"media_type":"text/plain", "encoding":"a"},{"media_type":"TEXT/PLAIN","encoding":"b"}]),
            ),
        ] {
            let mut cfg = declaration();
            *cfg.pointer_mut(path).unwrap() = value;
            assert!(validate(&cfg).is_err(), "{path}");
        }
    }

    /// Scenario: The sample route starts with a missing reader or occupied port, then serves a live genesis and the writer's first packed count.
    /// Guarantees: Binding preserves the cause of failure; repeated independent HTTP requests see the same sealed seven without opening another writer.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn serves_the_live_configured_counter() {
        use crate::processors::metrics_integrator::{FirstCounter, LocalInput};
        use crate::receivers::statsd_receiver::{CounterIngress, Dialect};
        use otel_arrow_dfe_pdata::proto::opentelemetry::metrics::v1::{
            MetricsData, metric, number_data_point,
        };
        use otel_arrow_dfe_quiver::QuiverConfig;
        use prost::Message as _;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::{TcpListener, TcpStream};
        const MINUTE: u64 = 60_000_000_000;

        let services = PipelineRuntimeServices::new(Default::default()).unwrap();
        let cfg = |addr: SocketAddr| {
            let mut value = declaration();
            value["listening_addr"] = json!(addr);
            Config::parse(&value).unwrap()
        };
        let any = "127.0.0.1:0".parse().unwrap();
        let busy = TcpListener::bind(any).await.unwrap();
        let held = busy.local_addr().unwrap();
        assert!(
            matches!(cfg(held).bind(&services, "snap".into()).err(), Some(Error::ExtensionService { source, .. })
            if matches!(source.downcast_ref(), Some(super::super::SnapshotHttpError::UnknownSource(name)) if name == "edge"))
        );
        let parent = tempfile::tempdir().unwrap();
        let mut writer = FirstCounter::create(
            QuiverConfig::builder()
                .data_dir(parent.path().join("store"))
                .build()
                .unwrap(),
            42,
            256 << 20,
            MINUTE,
        )
        .await
        .unwrap();
        let _registration = services
            .snapshot_readers()
            .register("edge".into(), writer.bind_reader(NonZeroU16::MIN).unwrap())
            .unwrap();
        assert!(
            matches!(cfg(held).bind(&services, "snap".into()).err(), Some(Error::ExtensionService { source, .. })
            if source.downcast_ref::<ListenError>().is_some_and(|e| e.addr == held && e.source.kind() == io::ErrorKind::AddrInUse))
        );
        let (addr, run) = cfg(any).bind(&services, "snap".into()).unwrap();
        let get = || async {
            let mut socket = TcpStream::connect(addr).await.unwrap();
            socket
                .write_all(b"GET /snapshot/metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .await
                .unwrap();
            let mut reply = Vec::new();
            let _ = socket.read_to_end(&mut reply).await.unwrap();
            reply
        };
        let client = async {
            assert!(get().await.starts_with(b"HTTP/1.1 204 "));
            let mut ingress = CounterIngress::new(Dialect::DogStatsdV11);
            let _ = ingress
                .observe(
                    std::net::Ipv4Addr::LOCALHOST.into(),
                    MINUTE + 1,
                    b"requests:3:4|c|#service:api",
                )
                .unwrap();
            let _ = writer
                .admit(vec![LocalInput::Metrics(
                    ingress.flush_next(2 * MINUTE).unwrap().unwrap(),
                )])
                .await
                .unwrap();
            let _ = writer.on_wakeup(2 * MINUTE).await.unwrap().unwrap();
            for _ in 0..2 {
                let reply = get().await;
                assert!(reply.starts_with(b"HTTP/1.1 200 "));
                let end = reply.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
                let data = MetricsData::decode(&reply[end..]).unwrap();
                let Some(metric::Data::Sum(sum)) =
                    &data.resource_metrics[0].scope_metrics[0].metrics[0].data
                else {
                    panic!("expected counter sum")
                };
                assert_eq!(
                    sum.data_points[0].value,
                    Some(number_data_point::Value::AsInt(7))
                );
            }
        };
        tokio::select! {
            result = run => panic!("listener exited before all requests: {result:?}"),
            result = tokio::time::timeout(std::time::Duration::from_secs(60), client) => result.expect("client failed to receive the sealed counter"),
        }
    }
}
