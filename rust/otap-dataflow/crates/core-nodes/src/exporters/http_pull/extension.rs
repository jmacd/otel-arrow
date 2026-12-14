// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::ServiceCounterRoute;
use super::{
    SnapshotHttpError, SnapshotRoute, SnapshotRouteConfig, SnapshotSource,
    listener::ListenerRoutes, response,
};
use crate::processors::metrics_integrator::{
    CounterSourceConfig, ServiceCounterReader, check_instance,
};
use linkme::distributed_slice;
use otel_arrow_dfe_config::{error::Error as ConfigError, validation::deserialize_typed_config};
use otel_arrow_dfe_engine::{
    ExtensionFactory, error::Error, extension::ExtensionWrapper,
    runtime_services::PipelineRuntimeServices,
};
use otel_arrow_dfe_otap::OTAP_EXTENSION_FACTORIES;
use serde::{Deserialize, Deserializer, de};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::SocketAddr;
use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};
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
    #[serde(alias = "route", deserialize_with = "route_list")]
    routes: Vec<Declaration>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Declaration {
    Codec(SnapshotRouteConfig<CounterSourceConfig>),
    Coverage(CoverageRoute),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CoverageRoute {
    path: String,
    source: CoverageSource,
    max_response_bytes: NonZeroUsize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CoverageSource {
    service_coverage: String,
}

enum Route<S> {
    Codec(SnapshotRoute<S>),
    Coverage(ServiceCounterRoute),
}
const MAX_ROUTES: usize = 16;

fn route_list<'de, D: Deserializer<'de>>(input: D) -> Result<Vec<Declaration>, D::Error> {
    struct Routes;
    impl<'de> de::Visitor<'de> for Routes {
        type Value = Vec<Declaration>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "a snapshot route or a list of 1 to {MAX_ROUTES} routes")
        }
        fn visit_map<A: de::MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
            Ok(vec![Declaration::deserialize(
                de::value::MapAccessDeserializer::new(map),
            )?])
        }
        fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut routes = Vec::new();
            while routes.len() < MAX_ROUTES {
                let Some(route) = seq.next_element()? else {
                    if routes.is_empty() {
                        return Err(de::Error::invalid_length(0, &self));
                    }
                    return Ok(routes);
                };
                routes.push(route);
            }
            if seq.next_element::<de::IgnoredAny>()?.is_some() {
                return Err(de::Error::invalid_length(MAX_ROUTES + 1, &self));
            }
            Ok(routes)
        }
    }
    input.deserialize_any(Routes)
}

impl<S: SnapshotSource> ListenerRoutes for BTreeMap<String, Route<S>> {
    fn dispatch<B>(
        &self,
        request: &http::Request<B>,
    ) -> Result<http::Response<bytes::Bytes>, SnapshotHttpError> {
        match self.get(request.uri().path()) {
            Some(Route::Codec(route)) => route.respond(request),
            Some(Route::Coverage(route)) => route.respond(request),
            None => Ok(response(http::StatusCode::NOT_FOUND, bytes::Bytes::new())),
        }
    }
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
        let mut paths = BTreeSet::new();
        for route in &config.routes {
            let path = match route {
                Declaration::Codec(route) => {
                    let (path, source) = route.validate().map_err(invalid)?;
                    source.validate_instance().map_err(invalid)?;
                    path
                }
                Declaration::Coverage(route) => {
                    let _ = super::exact_path(&route.path).map_err(invalid)?;
                    check_instance(&route.source.service_coverage).map_err(invalid)?;
                    &route.path
                }
            };
            if !paths.insert(path) {
                return Err(invalid(format!("duplicate snapshot path {path:?}")));
            }
        }
        Ok(config)
    }

    fn bind(
        self,
        services: &PipelineRuntimeServices,
        name: otel_arrow_dfe_config::ExtensionId,
    ) -> Result<(SocketAddr, impl Future<Output = Result<(), Error>> + use<>), Error> {
        let mut routes = BTreeMap::new();
        let failed = |source: SnapshotHttpError| Error::ExtensionService {
            extension: name.clone(),
            source: Box::new(source),
        };
        for declaration in self.routes {
            let (path, route) = match declaration {
                Declaration::Codec(declaration) => {
                    let route = declaration.bind_pipeline(services).map_err(failed)?;
                    (route.path.path().to_owned(), Route::Codec(route))
                }
                Declaration::Coverage(c) => {
                    let instance = c.source.service_coverage;
                    let reader = services
                        .snapshot_readers()
                        .resolve::<ServiceCounterReader>(&instance)
                        .map_err(|e| failed(e.into()))?
                        .ok_or_else(|| failed(SnapshotHttpError::UnknownSource(instance)))?;
                    let route = ServiceCounterRoute::bind(
                        &c.path,
                        reader.as_ref().clone(),
                        c.max_response_bytes,
                    )
                    .map_err(failed)?;
                    (c.path, Route::Coverage(route))
                }
            };
            let _ = routes.insert(path, route);
        }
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
            routes
                .run_loopback(listener, self.max_connections, self.connection_timeout_ms)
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
    description: "Serves codec-negotiated snapshot routes from the local pipeline",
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

    #[cfg(all(target_os = "linux", feature = "metrics-integrator"))]
    mod strict;

    fn coverage_pipeline() -> Value {
        let doc: Value = serde_yaml::from_str(include_str!(
            "../../../../../configs/otlp-service-coverage.yaml"
        ))
        .unwrap();
        doc["groups"]["default"]["pipelines"]["main"].clone()
    }

    /// Scenario: A listener mixes distinct codec and coverage paths or tries to add ordinary offers, temporality or a duplicate path to a typed route.
    /// Guarantees: Typed service routes have one representation and share the listener's existing namespace and validation limits.
    #[test]
    fn coverage_route_is_not_an_otap_offer() {
        let route = coverage_pipeline()["extensions"]["snapshot"]["config"]["route"].clone();
        let mut config = declaration();
        config["routes"].as_array_mut().unwrap().push(route.clone());
        let _ = Config::parse(&config).unwrap();
        for (key, v) in [
            (
                "offers",
                json!([{"media_type":"text/plain", "encoding":"prometheus-text-0.0.4"}]),
            ),
            ("path", json!("/metrics")),
            ("source", json!({"service_coverage":"../outside"})),
            (
                "source",
                json!({"service_coverage":"services","temporality":"cumulative"}),
            ),
        ] {
            let mut invalid = config.clone();
            invalid["routes"]
                .as_array_mut()
                .unwrap()
                .last_mut()
                .unwrap()[key] = v;
            assert!(Config::parse(&invalid).is_err(), "{key}");
        }
    }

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
            ("/routes/0/source/instance", json!("../edge")),
            ("/routes/0/path", json!("/a?q=b")),
            ("/routes/0/max_response_bytes", json!(0)),
            ("/routes/0/offers", json!([])),
            (
                "/routes/0/offers",
                json!([{"media_type":"text/plain", "encoding":"a"},{"media_type":"TEXT/PLAIN","encoding":"b"}]),
            ),
        ] {
            let mut cfg = declaration();
            *cfg.pointer_mut(path).unwrap() = value;
            assert!(validate(&cfg).is_err(), "{path}");
        }
    }

    /// Scenario: A listener declares one legacy route or a list of paths, including duplicate, empty and oversized sets.
    /// Guarantees: Existing single routes and at most sixteen distinct paths are accepted; ambiguous declarations cannot silently replace a route.
    #[test]
    fn validates_one_unambiguous_route_table() {
        let validate = HTTP_PULL_EXTENSION.validate_config;
        let mut cfg = declaration();
        let first = cfg["routes"][0].clone();
        cfg["route"] = first.clone();
        assert!(validate(&cfg).is_err());
        let _ = cfg.as_object_mut().unwrap().remove("routes");
        validate(&cfg).unwrap();
        let _ = cfg.as_object_mut().unwrap().remove("route");
        cfg["routes"] = json!([first, first]);
        assert!(validate(&cfg).is_err());
        cfg["routes"] = json!([]);
        assert!(validate(&cfg).is_err());
        for i in 0..MAX_ROUTES {
            let mut item = first.clone();
            item["path"] = json!(format!("/metrics/{i}"));
            cfg["routes"].as_array_mut().unwrap().push(item);
        }
        validate(&cfg).unwrap();
        cfg["routes"].as_array_mut().unwrap().push(first);
        assert!(validate(&cfg).is_err());
    }

    async fn get(addr: SocketAddr, path: &str, accept: &str) -> Vec<u8> {
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpStream,
        };
        let mut socket = TcpStream::connect(addr).await.unwrap();
        socket
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nAccept: {accept}\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut reply = Vec::new();
        let _ = socket.read_to_end(&mut reply).await.unwrap();
        reply
    }

    async fn check_text_scrapes(addr: SocketAddr) {
        for (accept, content_type, expected) in [
            (
                "*/*",
                "text/plain; version=0.0.4; charset=utf-8",
                "# TYPE requests_total counter\nrequests_total{service=\"api\"} 7 120000\n",
            ),
            (
                "application/openmetrics-text; version=1.0.0",
                "application/openmetrics-text; version=1.0.0; charset=utf-8",
                "# TYPE requests counter\nrequests_total{service=\"api\"} 7 120\n# EOF\n",
            ),
            (
                "text/plain",
                "text/plain; version=0.0.4; charset=utf-8",
                "# TYPE requests_total counter\nrequests_total{service=\"api\"} 7 120000\n",
            ),
        ] {
            let reply = get(addr, "/metrics", accept).await;
            let (headers, body) = str::from_utf8(&reply)
                .unwrap()
                .split_once("\r\n\r\n")
                .unwrap();
            assert!(headers.starts_with("HTTP/1.1 200 "));
            assert!(headers.lines().any(|line| line.eq_ignore_ascii_case(&format!("content-type: {content_type}"))));
            assert_eq!(body, expected);
        }
    }

    /// Scenario: A packed count seals on a live protobuf and text listener; that writer stops and a fresh listener recovers the same store.
    /// Guarantees: Final routes retain only service, while the intermediate route repeats the same sealed seven, writer and revision after restart without readmission.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn serves_the_live_configured_counter() {
        use crate::processors::metrics_integrator::{FirstCounter, LocalInput};
        use crate::receivers::statsd_receiver::{CounterIngress, Dialect};
        use otel_arrow_dfe_pdata::proto::opentelemetry::common::v1::any_value;
        use otel_arrow_dfe_pdata::proto::opentelemetry::metrics::v1::{
            AggregationTemporality, MetricsData, metric, number_data_point,
        };
        use otel_arrow_dfe_quiver::QuiverConfig;
        use prost::Message as _;
        use tokio::net::TcpListener;
        const MINUTE: u64 = 60_000_000_000;

        let forward = |addr| async move {
            let reply = get(addr, "/snapshot/forward", "application/x-protobuf").await;
            assert!(reply.starts_with(b"HTTP/1.1 200 "));
            let end = reply.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
            let data = MetricsData::decode(&reply[end..]).unwrap();
            let Some(metric::Data::Sum(sum)) =
                &data.resource_metrics[0].scope_metrics[0].metrics[0].data
            else {
                panic!("expected a sum")
            };
            assert_eq!(
                sum.aggregation_temporality,
                AggregationTemporality::Delta as i32
            );
            let [p] = sum.data_points.as_slice() else {
                panic!("expected one point")
            };
            assert_eq!(p.value, Some(number_data_point::Value::AsInt(7)));
            let attr = |name| {
                p.attributes
                    .iter()
                    .find(|kv| kv.key == name)
                    .and_then(|kv| kv.value.as_ref()?.value.as_ref())
            };
            assert_eq!(p.attributes.len(), 3);
            assert!(
                matches!(attr("__spatial"), Some(any_value::Value::StringValue(id)) if uuid::Uuid::parse_str(id).is_ok())
            );
            assert!(matches!(attr("__temporal"), Some(any_value::Value::IntValue(r)) if *r >= 0));
            data
        };
        let services = PipelineRuntimeServices::new(Default::default()).unwrap();
        let cfg = |addr: SocketAddr| {
            let mut value = declaration();
            value["listening_addr"] = json!(addr);
            value["routes"][1]["offers"][0]["media_type"] =
                json!("application/vnd.test.delta+protobuf");
            Config::parse(&value).unwrap()
        };
        let any = "127.0.0.1:0".parse().unwrap();
        let busy = TcpListener::bind(any).await.unwrap();
        let held = busy.local_addr().unwrap();
        assert!(
            matches!(cfg(held).bind(&services, "snap".into()).err(), Some(Error::ExtensionService { source, .. })
            if matches!(source.downcast_ref(), Some(SnapshotHttpError::UnknownSource(name)) if name == "edge"))
        );
        let parent = tempfile::tempdir().unwrap();
        let config = QuiverConfig::builder()
            .data_dir(parent.path().join("store"))
            .build()
            .unwrap();
        let mut writer = FirstCounter::create(config.clone(), 42, 256 << 20, MINUTE)
            .await
            .unwrap();
        let registration = services
            .snapshot_readers()
            .register("edge".into(), writer.bind_reader(NonZeroU16::MIN).unwrap())
            .unwrap();
        let mut missing = declaration();
        missing["listening_addr"] = json!(held);
        missing["routes"][1]["source"]["instance"] = json!("other");
        assert!(
            matches!(Config::parse(&missing).unwrap().bind(&services, "snap".into()).err(), Some(Error::ExtensionService { source, .. })
            if matches!(source.downcast_ref(), Some(SnapshotHttpError::UnknownSource(name)) if name == "other"))
        );
        assert!(
            matches!(cfg(held).bind(&services, "snap".into()).err(), Some(Error::ExtensionService { source, .. })
            if source.downcast_ref::<ListenError>().is_some_and(|e| e.addr == held && e.source.kind() == io::ErrorKind::AddrInUse))
        );
        let (addr, run) = cfg(any).bind(&services, "snap".into()).unwrap();
        let client = async {
            assert!(
                get(addr, "/metrics", "*/*")
                    .await
                    .starts_with(b"HTTP/1.1 204 ")
            );
            assert!(
                get(addr, "/metrics", "application/x-protobuf")
                    .await
                    .starts_with(b"HTTP/1.1 406 ")
            );
            assert!(
                get(addr, "/snapshot/metrics", "*/*")
                    .await
                    .starts_with(b"HTTP/1.1 204 ")
            );
            assert!(
                get(addr, "/snapshot", "*/*")
                    .await
                    .starts_with(b"HTTP/1.1 404 ")
            );
            assert!(
                get(addr, "/snapshot/delta", "application/x-protobuf")
                    .await
                    .starts_with(b"HTTP/1.1 406 ")
            );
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
            check_text_scrapes(addr).await;
            for (path, temporality) in [
                ("/snapshot/metrics", AggregationTemporality::Cumulative),
                ("/snapshot/delta", AggregationTemporality::Delta),
                ("/snapshot/metrics", AggregationTemporality::Cumulative),
            ] {
                let reply = get(addr, path, "*/*").await;
                assert!(reply.starts_with(b"HTTP/1.1 200 "));
                let end = reply.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
                let data = MetricsData::decode(&reply[end..]).unwrap();
                let Some(metric::Data::Sum(sum)) =
                    &data.resource_metrics[0].scope_metrics[0].metrics[0].data
                else {
                    panic!("expected counter sum")
                };
                assert_eq!(sum.aggregation_temporality, temporality as i32);
                assert_eq!(sum.data_points[0].attributes.len(), 1);
                assert_eq!(sum.data_points[0].attributes[0].key, "service");
                assert_eq!(
                    sum.data_points[0].value,
                    Some(number_data_point::Value::AsInt(7))
                );
            }
            forward(addr).await
        };
        let expected = tokio::select! {
            result = run => panic!("listener exited before all requests: {result:?}"),
            result = tokio::time::timeout(std::time::Duration::from_secs(60), client) => result.expect("client failed to receive the sealed counter"),
        };
        drop(registration);
        drop(writer);
        let services = PipelineRuntimeServices::new(Default::default()).unwrap();
        let mut resumed = FirstCounter::resume(config, 42, 256 << 20, MINUTE)
            .await
            .unwrap();
        let _registration = services
            .snapshot_readers()
            .register("edge".into(), resumed.bind_reader(NonZeroU16::MIN).unwrap())
            .unwrap();
        let (addr, run) = cfg(any).bind(&services, "snap".into()).unwrap();
        tokio::select! {
            result = run => panic!("recovered listener exited: {result:?}"),
            result = tokio::time::timeout(std::time::Duration::from_secs(60), async {
                check_text_scrapes(addr).await;
                assert_eq!(forward(addr).await, expected);
            }) => result.expect("recovered scrape did not finish"),
        }
    }
}
