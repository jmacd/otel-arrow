// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::counter_pane::{GROUP_KEY, METRIC, MINUTE};
use super::processor::{
    CounterProcessor, PushConfig, REQUIREMENTS, Writer, with_clock, with_service_clock,
};
use super::{CounterRule, JournalError, StrictServiceConfig, journal::check_instance};
use async_trait::async_trait;
use linkme::distributed_slice;
use otel_arrow_dfe_config::{error::Error as ConfigError, validation::deserialize_typed_config};
use otel_arrow_dfe_engine::ProcessorFactory;
use otel_arrow_dfe_engine::control::NodeControlMsg;
use otel_arrow_dfe_engine::error::{Error, ProcessorErrorKind, format_error_sources};
use otel_arrow_dfe_engine::local::processor::{EffectHandler, Processor, ProcessorStartup};
use otel_arrow_dfe_engine::message::Message;
use otel_arrow_dfe_engine::node::NodeId;
use otel_arrow_dfe_engine::processor::{ProcessorRuntimeRequirements, ProcessorWrapper};
use otel_arrow_dfe_engine::runtime_services::{
    PipelineRuntimeServices, snapshot::SnapshotRegistration,
};
use otel_arrow_dfe_engine::state_dir::StateDirectory;
use otel_arrow_dfe_engine::wiring_contract::{OutputFanoutRule, WiringContract};
use otel_arrow_dfe_otap::{OTAP_PROCESSOR_FACTORIES, pdata::OtapPdata};
use otel_arrow_dfe_query_engine_languages::opl::parser::recording::RecordingSum;
use otel_arrow_dfe_quiver::{DiskBudget, QuiverConfig, RetentionPolicy};
use otel_arrow_dfe_telemetry::{instrument::Gauge, metrics::MetricSet};
use otel_arrow_dfe_telemetry_macros::metric_set;
use serde::{Deserialize, Deserializer, de::Error as _};
use std::num::{NonZeroU16, NonZeroU32};
use std::time::{Duration, SystemTime};

/// Durable service-counter integrator with an optional edge push reader.
pub const METRICS_INTEGRATOR_URN: &str = "urn:otel:processor:metrics_integrator";
otel_arrow_dfe_telemetry::otel_component_scope!(
    urn = METRICS_INTEGRATOR_URN,
    target = "otel.processor.metrics_integrator"
);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    instance: String,
    spatial_id: Option<String>,
    push_reader: Option<PushConfig>,
    #[serde(deserialize_with = "incarnation")]
    incarnation: u128,
    epoch_start_unix_nano: u64,
    raw_capacity_bytes: u64,
    #[serde(with = "humantime_serde")]
    lateness: Duration,
    #[serde(default = "default_timeout")]
    startup_timeout_ms: NonZeroU32,
    max_snapshot_leases: Option<NonZeroU16>,
    strict_service: Option<StrictServiceConfig>,
    #[serde(
        default,
        rename = "opl_query",
        deserialize_with = "bind_recording_query"
    )]
    rule: Option<CounterRule>,
}

fn bind_recording_query<'de, D: Deserializer<'de>>(d: D) -> Result<Option<CounterRule>, D::Error> {
    let query = String::deserialize(d)?;
    let plan = RecordingSum::parse(&query).map_err(D::Error::custom)?;
    let unsupported = if plan.metric.value != METRIC {
        Some((plan.metric.span, "expected the requests sum"))
    } else if ![
        Duration::from_nanos(MINUTE),
        Duration::from_nanos(super::regional::PERIOD),
    ]
    .contains(&plan.period.value)
    {
        Some((
            plan.period.span,
            "expected a one-minute edge or five-minute regional window",
        ))
    } else if plan.point_attribute.value != GROUP_KEY {
        Some((
            plan.point_attribute.span,
            "expected the service point attribute",
        ))
    } else {
        None
    };
    if let Some((span, message)) = unsupported {
        let (line, col) = span.start_pos().line_col();
        return Err(D::Error::custom(format!("at {line}:{col}: {message}")));
    }
    Ok(Some(if plan.period.value == Duration::from_nanos(MINUTE) {
        CounterRule::RequestsByService
    } else {
        CounterRule::RegionalRequestsByService
    }))
}

fn incarnation<'de, D: Deserializer<'de>>(d: D) -> Result<u128, D::Error> {
    // JSON config trees cannot represent all u128 values as numbers.
    let s = String::deserialize(d)?;
    if s.is_empty() || s.len() > 39 || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(D::Error::custom(
            "incarnation must be a quoted decimal u128",
        ));
    }
    s.parse().map_err(D::Error::custom)
}

const fn default_timeout() -> NonZeroU32 {
    NonZeroU32::new(30_000).expect("positive timeout")
}

impl Config {
    fn fixed_rule(&self) -> CounterRule {
        self.rule.unwrap_or_default()
    }

    fn parse(value: &serde_json::Value) -> Result<Self, ConfigError> {
        let c: Self = deserialize_typed_config(value)?;
        c.validate().map_err(|e| ConfigError::InvalidUserConfig {
            error: e.to_string(),
        })?;
        Ok(c)
    }

    fn validate(&self) -> Result<(), JournalError> {
        check_instance(&self.instance)?;
        if let Some(id) = &self.spatial_id {
            super::checkpoint::check_spatial_id(id)?;
        }
        if let Some(strict) = &self.strict_service {
            let _ = strict.validate(self.epoch_start_unix_nano)?;
            if self.rule.is_some() || self.spatial_id.is_some() || self.push_reader.is_some() {
                return Err(JournalError::Invalid(
                    "strict_service cannot bind opl_query, spatial_id or push_reader",
                ));
            }
        } else {
            self.fixed_rule().check_epoch(self.epoch_start_unix_nano)?;
        }
        if let Some(push) = &self.push_reader {
            check_instance(&push.output)?;
            if self.fixed_rule() != CounterRule::RequestsByService {
                return Err(JournalError::Invalid(
                    "push reader requires the one-minute edge rule",
                ));
            }
        }
        if self.raw_capacity_bytes == u64::MAX {
            return Err(JournalError::Invalid("raw capacity must be finite"));
        }
        if self.lateness.as_nanos() > u128::from(u64::MAX) {
            return Err(JournalError::Invalid(
                "lateness exceeds the timestamp range",
            ));
        }
        let _ = DiskBudget::for_config(
            self.raw_capacity_bytes,
            &QuiverConfig::default(),
            RetentionPolicy::Backpressure,
        )?;
        Ok(())
    }
}

#[metric_set(name = "processor.metrics_integrator")]
#[derive(Default, Debug, Clone)]
struct PublicationMetrics {
    /// Latest confirmed commit in the current incarnation, or zero at genesis.
    #[metric(unit = "{commit}")]
    published_sequence: Gauge<u64>,
    /// UTC end of the latest confirmed window, or zero at genesis.
    #[metric(unit = "ns")]
    sealed_unix_nano: Gauge<u64>,
    /// Expected writer/service minutes with no point in the latest regional window.
    #[metric(unit = "{interval}")]
    missing_edge_minutes: Gauge<u64>,
    /// Last edge commit consumed by the push reader, including locally skipped empty deltas.
    #[metric(unit = "{commit}")]
    push_reader_sequence: Gauge<u64>,
}

struct Registered {
    node: NodeId,
    state: State,
    metrics: MetricSet<PublicationMetrics>,
    reader_registration: Option<SnapshotRegistration>,
}

enum State {
    Pending(StateDirectory, Box<Config>),
    Running(Box<CounterProcessor<fn() -> SystemTime>>),
}

/// Linked factory. Construction validates declarations; only runtime startup
/// takes the store lock. Starting a pipeline can resume, never provision.
#[allow(unsafe_code)]
#[otel_arrow_dfe_engine::component_inventory(category = Processor, description = "Records edge or regional service counters in private engine state", attributes(filesystem_access = "READ_WRITE", feature_flag = "metrics-integrator"))]
#[distributed_slice(OTAP_PROCESSOR_FACTORIES)]
pub static METRICS_INTEGRATOR_FACTORY: ProcessorFactory<OtapPdata> =
    ProcessorFactory {
        name: METRICS_INTEGRATOR_URN,
        create: |pipeline, node, user, runtime, _| {
            let config = Config::parse(&user.config)?;
            if !cfg!(target_os = "linux") || pipeline.num_cores() != 1 {
                return Err(ConfigError::InvalidUserConfig {
                    error: "metrics_integrator requires a single-core Linux pipeline".into(),
                });
            }
            let root = pipeline.state_directory().cloned().ok_or_else(|| {
                ConfigError::InvalidUserConfig {
                    error: "metrics_integrator requires engine.state_dir".into(),
                }
            })?;
            let processor = Registered {
                node: node.clone(),
                state: State::Pending(root, Box::new(config)),
                metrics: PublicationMetrics::register(&pipeline),
                reader_registration: None,
            };
            Ok(ProcessorWrapper::local(processor, node, user, runtime))
        },
        context_declarations: None,
        wiring_contract: WiringContract {
            output_fanout: OutputFanoutRule::OptionalNamedOutput("/push_reader/output"),
        },
        validate_config: |value| Config::parse(value).map(drop),
    };

#[async_trait(?Send)]
impl Processor<OtapPdata> for Registered {
    fn startup<'a>(
        &'a mut self,
        services: &'a PipelineRuntimeServices,
    ) -> Option<ProcessorStartup<'a>> {
        let State::Pending(_, config) = &self.state else {
            return None;
        };
        let timeout = Duration::from_millis(config.startup_timeout_ms.get().into());
        Some(ProcessorStartup {
            timeout,
            work: Box::pin(async {
                let State::Pending(root, config) = &self.state else {
                    return Ok(());
                };
                let failed = |e: JournalError| Error::ProcessorError {
                    processor: self.node.clone(),
                    kind: ProcessorErrorKind::Configuration,
                    error: format!(
                        "cannot resume integrator instance {:?}: {e}",
                        config.instance
                    ),
                    source_detail: format_error_sources(&e),
                };
                let clock = SystemTime::now as fn() -> SystemTime;
                let mut processor = if let Some(strict) = &config.strict_service {
                    let publisher = strict
                        .resume_in(
                            root,
                            &config.instance,
                            config.incarnation,
                            config.raw_capacity_bytes,
                            config.epoch_start_unix_nano,
                        )
                        .await
                        .map_err(failed)?;
                    with_service_clock(publisher, config.lateness, clock)
                } else {
                    let mut counter = config
                        .fixed_rule()
                        .resume_in(
                            root,
                            &config.instance,
                            config.incarnation,
                            config.raw_capacity_bytes,
                            config.epoch_start_unix_nano,
                        )
                        .await
                        .map_err(failed)?;
                    if let Some(id) = &config.spatial_id {
                        counter.set_spatial_id(id).map_err(failed)?;
                    }
                    counter
                        .configure_push(config.push_reader.as_ref().map(|p| p.output.as_ref()))
                        .await
                        .map_err(failed)?;
                    with_clock(counter, config.lateness, clock, config.push_reader.clone())
                }
                .map_err(failed)?;
                if let Some(limit) = config.max_snapshot_leases {
                    let readers = services.snapshot_readers();
                    let registration = match &mut processor.counter {
                        Writer::Fixed(p) => readers.register(
                            config.instance.clone(),
                            p.bind_reader(limit).map_err(failed)?,
                        ),
                        Writer::Service(p) => readers.register(
                            config.instance.clone(),
                            p.bind_reader(limit).map_err(failed)?,
                        ),
                    };
                    self.reader_registration =
                        Some(registration.map_err(|e| Error::ProcessorError {
                            processor: self.node.clone(),
                            kind: ProcessorErrorKind::Configuration,
                            error: e.to_string(),
                            source_detail: format_error_sources(&e),
                        })?);
                }
                if let Some(strict) = &config.strict_service {
                    otel_info!("metrics_integrator.strict_service.ready", instance = %config.instance,
                        metric = %strict.name, unit = %strict.unit, group_by_resource_attribute = "service.name", period_ns = MINUTE);
                } else {
                    otel_info!(
                        "metrics_integrator.rule.ready",
                        instance = %config.instance,
                        plan = ?config.fixed_rule(),
                        metric = METRIC,
                        group_by_point_attribute = GROUP_KEY,
                        period_ns = config.fixed_rule().period()
                    );
                }
                self.state = State::Running(Box::new(processor));
                Ok(())
            }),
        })
    }

    fn runtime_requirements(&self) -> ProcessorRuntimeRequirements {
        REQUIREMENTS
    }

    fn accept_pdata(&self) -> bool {
        matches!(&self.state, State::Running(p) if p.accept_pdata())
    }

    async fn process(
        &mut self,
        msg: Message<OtapPdata>,
        handler: &mut EffectHandler<OtapPdata>,
    ) -> Result<(), Error> {
        let State::Running(p) = &mut self.state else {
            return Err(Error::ProcessorError {
                processor: self.node.clone(),
                kind: ProcessorErrorKind::Configuration,
                error: "integrator startup was not completed".into(),
                source_detail: String::new(),
            });
        };
        if let Message::Control(NodeControlMsg::CollectTelemetry {
            mut metrics_reporter,
        }) = msg
        {
            let failed = |e: JournalError| Error::ProcessorError {
                processor: self.node.clone(),
                kind: ProcessorErrorKind::Other,
                error: e.to_string(),
                source_detail: format_error_sources(&e),
            };
            // Unresolved publication must not advance reported progress.
            match &p.counter {
                Writer::Fixed(counter) => {
                    if let Some(through) = counter.push_progress().map_err(failed)? {
                        self.metrics.push_reader_sequence.set(through);
                    }
                    if let Some(head) = counter.checkpoint().map_err(failed)? {
                        self.metrics.published_sequence.set(head.sequence);
                        self.metrics.sealed_unix_nano.set(head.boundary);
                        self.metrics
                            .missing_edge_minutes
                            .set(head.regional_gaps().count() as u64);
                    }
                }
                Writer::Service(publisher) => {
                    if let Some(head) = publisher.snapshot(None).map_err(failed)? {
                        self.metrics
                            .published_sequence
                            .set(head.commit.sequence.get());
                        self.metrics.sealed_unix_nano.set(head.window.end_unix_nano);
                    }
                }
            }
            if let Err(e) = metrics_reporter.report(&mut self.metrics) {
                otel_warn!("metrics_integrator.telemetry_failed", error = %e);
            }
            return Ok(());
        }
        p.process(msg, handler).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn example_pipeline() -> Value {
        let doc: Value = serde_yaml::from_str(include_str!(
            "../../../../../configs/statsd-integrator.yaml"
        ))
        .unwrap();
        doc["groups"]["default"]["pipelines"]["main"].clone()
    }

    fn example_query() -> String {
        example_pipeline()["nodes"]["record"]["config"]["opl_query"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    #[cfg(all(target_os = "linux", feature = "http-pull"))]
    fn check_scrapes(services: &PipelineRuntimeServices) {
        use super::super::CounterSourceConfig;
        use crate::exporters::http_pull::SnapshotRouteConfig;
        let pipeline = example_pipeline();
        let routes = pipeline["extensions"]["snapshot"]["config"]["routes"]
            .as_array()
            .unwrap();
        let cfg = routes.iter().find(|r| r["path"] == "/metrics").unwrap();
        let route = serde_json::from_value::<SnapshotRouteConfig<CounterSourceConfig>>(cfg.clone())
            .unwrap()
            .bind_pipeline(services)
            .unwrap();
        let get = http::Request::get("/metrics").body(()).unwrap();
        for _ in 0..2 {
            let reply = route.respond(&get).unwrap();
            assert_eq!(reply.status(), http::StatusCode::OK);
            assert_eq!(
                reply.body().as_ref(),
                b"# TYPE requests_total counter\nrequests_total{service=\"api\"} 7 120000\n"
            );
        }
    }

    fn declaration() -> Value {
        json!({"instance": "edge", "incarnation": u128::MAX.to_string(),
                "epoch_start_unix_nano": MINUTE, "raw_capacity_bytes": 256 << 20, "lateness": "2s"})
    }

    /// Scenario: A strict service configuration selects a metric and clock policy, or mixes them with an edge query, publication identity, invalid timeout or push port.
    /// Guarantees: Only an unambiguous bounded selector can start the service profile, without changing the existing recording-query grammar.
    #[test]
    fn validates_strict_service_profile() {
        let doc: Value = serde_yaml::from_str(include_str!(
            "../../../../../configs/otlp-service-coverage.yaml"
        ))
        .unwrap();
        let mut cfg =
            doc["groups"]["default"]["pipelines"]["main"]["nodes"]["record"]["config"].clone();
        cfg["epoch_start_unix_nano"] = json!(MINUTE);
        let _ = Config::parse(&cfg).unwrap();
        for (key, value) in [
            ("opl_query", json!(example_query())),
            ("spatial_id", json!("edge")),
            ("push_reader", json!({"output":"region"})),
        ] {
            let mut other = cfg.clone();
            other[key] = value;
            assert!(Config::parse(&other).is_err(), "{key}");
        }
        for (key, value) in [
            ("name", json!("")),
            ("unit", json!("x".repeat(129))),
            ("inactivity_timeout", json!("0s")),
            ("inactivity_timeout", json!("60000000000s")),
            ("max_output_epoch_age", json!("0s")),
            ("max_output_epoch_age", json!("90s")),
            ("max_output_epoch_age", json!("60000000000s")),
        ] {
            let mut other = cfg.clone();
            other["strict_service"][key] = value;
            assert!(Config::parse(&other).is_err(), "{key}");
        }
    }

    /// Scenario: A configured edge push reader is wired to one exporter, left disconnected, fanned out, or removed while its edge is still present.
    /// Guarantees: Only the named single destination is valid with push enabled; the same processor remains a sink without the reader.
    #[test]
    fn push_output_must_match_the_graph() {
        use otel_arrow_dfe_config::pipeline::PipelineConfig;
        use otel_arrow_dfe_engine::PipelineFactory;
        let doc: Value =
            serde_yaml::from_str(include_str!("../../../../../configs/statsd-edge-push.yaml"))
                .unwrap();
        let mut p = doc["groups"]["default"]["pipelines"]["main"].clone();
        p["nodes"]["record"]["config"]["epoch_start_unix_nano"] = json!(MINUTE);
        p["nodes"]["record"]["config"]["spatial_id"] = json!("west");
        let declared = Config::parse(&p["nodes"]["record"]["config"]).unwrap();
        assert_eq!(declared.push_reader.unwrap().output, "region");
        let factory = PipelineFactory::new(&[], &OTAP_PROCESSOR_FACTORIES, &[], &[]);
        let validate = |v: &Value| {
            let cfg = PipelineConfig::from_yaml(
                "g".into(),
                "p".into(),
                &serde_yaml::to_string(v).unwrap(),
            )
            .unwrap();
            factory.validate_connection_wiring_contracts(&cfg)
        };
        validate(&p).unwrap();
        let mut fan = p.clone();
        fan["nodes"]["other"] = fan["nodes"]["forward"].clone();
        fan["connections"][1]["to"] = json!(["forward", "other"]);
        assert!(validate(&fan).is_err());
        let mut extra = p.clone();
        extra["nodes"]["other"] = extra["nodes"]["forward"].clone();
        extra["nodes"]["record"]["outputs"] = json!(["region", "spare"]);
        extra["connections"]
            .as_array_mut()
            .unwrap()
            .push(json!({"from":"record[spare]","to":"other"}));
        assert!(validate(&extra).is_err());
        let mut missing = p.clone();
        let _ = missing["connections"].as_array_mut().unwrap().pop();
        assert!(validate(&missing).is_err());
        let _ = p["nodes"]["record"]["config"]
            .as_object_mut()
            .unwrap()
            .remove("push_reader");
        assert!(validate(&p).is_err());
        let _ = p["connections"].as_array_mut().unwrap().pop();
        validate(&p).unwrap();
    }

    /// Scenario: A declaration selects a full-width incarnation, or supplies an invalid writer identity, grid, budget or deadline.
    /// Guarantees: Static validation accepts the quoted u128 and rejects invalid declarations without opening a store.
    #[test]
    fn validates_writer_declarations_offline() {
        let validate = METRICS_INTEGRATOR_FACTORY.validate_config;
        validate(&declaration()).unwrap();
        for (field, invalid) in [
            ("instance", json!("../edge")),
            ("spatial_id", json!("bad writer")),
            ("incarnation", json!(42)),
            ("incarnation", json!(format!("{}0", u128::MAX))),
            ("epoch_start_unix_nano", json!(MINUTE + 1)),
            ("raw_capacity_bytes", json!(4096)),
            ("raw_capacity_bytes", json!(u64::MAX)),
            ("startup_timeout_ms", json!(0)),
            ("max_snapshot_leases", json!(0)),
            ("lateness", json!("60000000000s")),
        ] {
            let mut config = declaration();
            config[field] = invalid;
            assert!(validate(&config).is_err(), "{field}");
        }
    }

    /// Scenario: The edge and regional examples and alternate spellings select a rule; other selectors, grids and operators are requested.
    /// Guarantees: Only equivalent plans bind. An unsupported operand points back to its source, and no trailing operator or unsupported syntax is ignored.
    #[test]
    fn binds_only_the_supported_recording_plan() {
        let fixed = Config::parse(&declaration()).unwrap();
        let parse = |q: &str| {
            let mut cfg = declaration();
            cfg["opl_query"] = json!(q);
            Config::parse(&cfg).map(|c| c.fixed_rule())
        };
        let query = example_query();
        assert_eq!(parse(&query).unwrap(), fixed.fixed_rule());
        let doc: Value = serde_yaml::from_str(include_str!(
            "../../../../../configs/otap-regional-integrator.yaml"
        ))
        .unwrap();
        let mut regional =
            doc["groups"]["default"]["pipelines"]["main"]["nodes"]["record"]["config"].clone();
        regional["epoch_start_unix_nano"] = json!(5 * MINUTE);
        assert_eq!(
            Config::parse(&regional).unwrap().fixed_rule(),
            CounterRule::RegionalRequestsByService
        );
        regional["epoch_start_unix_nano"] = json!(MINUTE);
        assert!(
            Config::parse(&regional).is_err(),
            "epoch must lie on the five-minute grid"
        );
        assert_eq!(
            parse("sums | where /* select */ name == 'requests' | aggregate every 60s by point.attributes['service']").unwrap(),
            fixed.fixed_rule()
        );
        for (from, to, why) in [
            ("requests", "errors", "at 2:17: expected the requests sum"),
            ("1m", "10s", "at 3:19: expected a one-minute"),
            ("service", "host", "expected the service point attribute"),
        ] {
            let err = parse(&query.replace(from, to)).unwrap_err();
            assert!(err.to_string().contains(why), "{err}");
        }
        for invalid in [
            query.replace("sums", "gauges"),
            query.replace("where name", "wherename"),
            query.replace("1m", "0m"),
            query.replace("1m", "18446744073709551615m"),
            query.replace("point.", "resource."),
            format!("{query} | drop"),
            " ".repeat(4097),
        ] {
            assert!(parse(&invalid).is_err());
        }
    }

    /// Scenario: Fixed and OPL writers seal the same packed count in fresh stores, then each restarts using the other spelling without resending.
    /// Guarantees: Both publish the same protobuf bytes and sealed seven; invalid storage exports no reader and an old route cannot retarget the resumed writer.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn resumes_only_provisioned_state_and_publishes_idle_cutoff() {
        let query = example_query();
        let fixed = recovered_counter(None, Some(&query)).await;
        let opl = recovered_counter(Some(&query), None).await;
        assert_eq!(fixed, opl);
    }

    #[cfg(target_os = "linux")]
    async fn recovered_counter(first: Option<&str>, restart: Option<&str>) -> Vec<u8> {
        use super::super::FirstCounter;
        use super::super::LocalInput;
        use crate::exporters::http_pull::{SnapshotHttpError, SnapshotRouteConfig};
        use crate::processors::metrics_integrator::CounterSourceConfig;
        use crate::receivers::statsd_receiver::{CounterIngress, Dialect};
        use otel_arrow_dfe_channel::mpsc::Channel;
        use otel_arrow_dfe_config::node::{NodeKind, NodeUserConfig};
        use otel_arrow_dfe_engine::{
            Interests,
            capability::registry::Capabilities,
            config::ProcessorConfig,
            context::ControllerContext,
            local::message::LocalReceiver,
            message::Receiver,
            node::NodeWithPDataReceiver,
            testing::{processor::TestContext, test_node, test_pipeline_runtime_services},
        };
        use otel_arrow_dfe_pdata::proto::opentelemetry::metrics::v1::{
            MetricsData, metric, number_data_point,
        };
        use otel_arrow_dfe_telemetry::{
            registry::TelemetryRegistryHandle, reporter::MetricsReporter,
        };
        use prost::Message as _;
        use std::{fs, os::unix::fs::PermissionsExt, sync::Arc};

        let parent = tempfile::tempdir_in(
            std::env::var_os("OTAP_STATE_DIR_TEST_PARENT")
                .or_else(|| std::env::var_os("HOME"))
                .unwrap(),
        )
        .unwrap();
        fs::set_permissions(parent.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let root = StateDirectory::provision(&parent.path().join("state")).unwrap();
        let pipeline = ControllerContext::new(TelemetryRegistryHandle::new())
            .with_state_directory(root.clone())
            .pipeline_context_with("g".into(), "p".into(), 0, 1, 0)
            .with_node_context(
                "record".into(),
                METRICS_INTEGRATOR_URN.into(),
                NodeKind::Processor,
                Default::default(),
            );
        let services = test_pipeline_runtime_services();
        let bind = |services: &PipelineRuntimeServices| {
            serde_yaml::from_str::<SnapshotRouteConfig<CounterSourceConfig>>(include_str!(
                "../../../examples/counter-route.yaml"
            ))
            .unwrap()
            .bind_pipeline(services)
        };
        let prepare = |export: bool, query: Option<&str>| {
            let services = services.clone();
            let pipeline = pipeline.clone();
            let mut config = declaration();
            if let Some(query) = query {
                config["opl_query"] = json!(query);
            }
            async move {
                let node = test_node("record");
                if export {
                    config["max_snapshot_leases"] = json!(1);
                }
                let mut wrapper = (METRICS_INTEGRATOR_FACTORY.create)(
                    pipeline.clone(),
                    node.clone(),
                    Arc::new(NodeUserConfig::with_user_config(
                        METRICS_INTEGRATOR_URN.into(),
                        config,
                    )),
                    &ProcessorConfig::new("record"),
                    &Capabilities::empty(),
                )
                .unwrap();
                let (_tx, rx) = Channel::new(1);
                wrapper
                    .set_pdata_receiver(node, Receiver::Local(LocalReceiver::mpsc(rx)))
                    .unwrap();
                let (_rx, reporter) = MetricsReporter::create_new_and_receiver(1);
                wrapper
                    .prepare_runtime(reporter, Interests::empty(), services)
                    .await
                    .map(TestContext::new)
            }
        };
        let failed = |e| {
            assert!(
                matches!(e, Error::ProcessorError { error, .. } if error.contains("cannot resume integrator instance \"edge\""))
            )
        };
        failed(prepare(true, first).await.err().expect("missing state"));
        assert!(matches!(
            bind(&services),
            Err(SnapshotHttpError::UnknownSource(_))
        ));
        let mut writer = FirstCounter::create_in(&root, "edge", u128::MAX, 256 << 20, MINUTE)
            .await
            .unwrap();
        failed(prepare(true, first).await.err().expect("writer lock held"));
        let mut ingress = CounterIngress::new(Dialect::DogStatsdV11);
        let _ = ingress
            .observe(
                std::net::Ipv4Addr::LOCALHOST.into(),
                MINUTE + 1,
                b"requests:3:4|c|#service:api",
            )
            .unwrap();
        let metrics = ingress.flush_next(2 * MINUTE).unwrap().unwrap();
        // Compare replay of a recorded fixed-rule cutoff with live OPL admission.
        let live_input = if first.is_some() {
            Some(metrics)
        } else {
            let _ = writer
                .admit(vec![
                    LocalInput::Metrics(metrics),
                    LocalInput::Cutoff {
                        boundary_unix_nano: 2 * MINUTE,
                    },
                ])
                .await
                .unwrap();
            None
        };
        drop(writer);
        let private = prepare(false, first).await.unwrap();
        assert!(matches!(
            bind(&services),
            Err(SnapshotHttpError::UnknownSource(_))
        ));
        drop(private);
        let mut ctx = prepare(true, first).await.unwrap();
        let route = bind(&services).unwrap();
        assert!(matches!(
            bind(&test_pipeline_runtime_services()),
            Err(SnapshotHttpError::UnknownSource(_))
        ));
        let get = http::Request::get("/snapshot/metrics").body(()).unwrap();
        assert_eq!(
            route.respond(&get).unwrap().status(),
            http::StatusCode::NO_CONTENT
        );
        if let Some(metrics) = live_input {
            ctx.process(Message::PData(OtapPdata::new_default(
                otel_arrow_dfe_pdata::OtapArrowRecords::from(metrics).into(),
            )))
            .await
            .unwrap();
        }
        let due = ctx
            .next_local_control_deadline()
            .expect("initial idle wakeup");
        let wake = ctx.take_due_local_control(due).unwrap();
        ctx.process(Message::Control(wake)).await.unwrap();
        let bytes = route.respond(&get).unwrap().into_body();
        assert_eq!(
            route.respond(&get).unwrap_err().response().status(),
            http::StatusCode::SERVICE_UNAVAILABLE
        );
        let saved = bytes.to_vec();
        let decoded = MetricsData::decode(bytes).unwrap();
        let Some(metric::Data::Sum(sum)) =
            &decoded.resource_metrics[0].scope_metrics[0].metrics[0].data
        else {
            panic!("expected counter sum")
        };
        assert_eq!(
            sum.data_points[0].value,
            Some(number_data_point::Value::AsInt(7))
        );
        assert_eq!(route.respond(&get).unwrap().body().as_ref(), saved);
        #[cfg(feature = "http-pull")]
        check_scrapes(&services);
        drop(ctx);
        assert!(matches!(
            bind(&services),
            Err(SnapshotHttpError::UnknownSource(_))
        ));
        let resumed = prepare(true, restart).await.unwrap();
        assert!(matches!(
            route.respond(&get),
            Err(SnapshotHttpError::Unavailable(_))
        ));
        assert_eq!(
            bind(&services)
                .unwrap()
                .respond(&get)
                .unwrap()
                .body()
                .as_ref(),
            saved
        );
        #[cfg(feature = "http-pull")]
        check_scrapes(&services);
        drop(resumed);
        let writer = FirstCounter::resume_in(&root, "edge", u128::MAX, 256 << 20, MINUTE)
            .await
            .unwrap();
        let head = writer.checkpoint().unwrap().unwrap();
        assert_eq!((head.sequence, head.boundary), (1, 2 * MINUTE));
        drop(writer);
        fs::write(
            root.path()
                .join("metrics_integrator.edge")
                .join("metrics_checkpoints")
                .join("head.qseg"),
            b"broken",
        )
        .unwrap();
        failed(prepare(true, restart).await.err().expect("damaged head"));
        assert!(matches!(
            bind(&services),
            Err(SnapshotHttpError::UnknownSource(_))
        ));
        saved
    }
}
