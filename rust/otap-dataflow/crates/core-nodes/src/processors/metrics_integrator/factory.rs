// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::processor::{CounterProcessor, REQUIREMENTS, with_clock};
use super::{FirstCounter, JournalError, counter_pane::check_epoch, journal::check_instance};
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
use otel_arrow_dfe_engine::state_dir::StateDirectory;
use otel_arrow_dfe_engine::wiring_contract::WiringContract;
use otel_arrow_dfe_otap::{OTAP_PROCESSOR_FACTORIES, pdata::OtapPdata};
use otel_arrow_dfe_quiver::{DiskBudget, QuiverConfig, RetentionPolicy};
use otel_arrow_dfe_telemetry::{instrument::Gauge, metrics::MetricSet};
use otel_arrow_dfe_telemetry_macros::metric_set;
use serde::{Deserialize, Deserializer, de::Error as _};
use std::num::NonZeroU32;
use std::time::{Duration, SystemTime};

/// Durable, fixed-rule, terminal metrics integrator.
pub const METRICS_INTEGRATOR_URN: &str = "urn:otel:processor:metrics_integrator";
otel_arrow_dfe_telemetry::otel_component_scope!(
    urn = METRICS_INTEGRATOR_URN,
    target = "otel.processor.metrics_integrator"
);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    instance: String,
    #[serde(deserialize_with = "incarnation")]
    incarnation: u128,
    epoch_start_unix_nano: u64,
    raw_capacity_bytes: u64,
    #[serde(with = "humantime_serde")]
    lateness: Duration,
    #[serde(default = "default_timeout")]
    startup_timeout_ms: NonZeroU32,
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
    fn parse(value: &serde_json::Value) -> Result<Self, ConfigError> {
        let c: Self = deserialize_typed_config(value)?;
        c.validate().map_err(|e| ConfigError::InvalidUserConfig {
            error: e.to_string(),
        })?;
        Ok(c)
    }

    fn validate(&self) -> Result<(), JournalError> {
        check_instance(&self.instance)?;
        check_epoch(self.epoch_start_unix_nano)?;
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
    /// UTC end of the latest confirmed minute, or zero at genesis.
    #[metric(unit = "ns")]
    sealed_unix_nano: Gauge<u64>,
}

struct Registered {
    node: NodeId,
    state: State,
    metrics: MetricSet<PublicationMetrics>,
}

enum State {
    Pending(StateDirectory, Box<Config>),
    Running(Box<CounterProcessor<fn() -> SystemTime>>),
}

/// Linked factory. Construction validates declarations; only runtime startup
/// takes the store lock. Starting a pipeline can resume, never provision.
#[allow(unsafe_code)]
#[otel_arrow_dfe_engine::component_inventory(category = Processor, description = "Records fixed minute counters in private engine state", attributes(filesystem_access = "READ_WRITE", feature_flag = "metrics-integrator"))]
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
            };
            Ok(ProcessorWrapper::local(processor, node, user, runtime))
        },
        context_declarations: None,
        wiring_contract: WiringContract::TERMINAL,
        validate_config: |value| Config::parse(value).map(drop),
    };

#[async_trait(?Send)]
impl Processor<OtapPdata> for Registered {
    fn startup(&mut self) -> Option<ProcessorStartup<'_>> {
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
                let counter = FirstCounter::resume_in(
                    root,
                    &config.instance,
                    config.incarnation,
                    config.raw_capacity_bytes,
                    config.epoch_start_unix_nano,
                )
                .await
                .map_err(failed)?;
                let processor = with_clock(
                    counter,
                    config.lateness,
                    SystemTime::now as fn() -> SystemTime,
                )
                .map_err(failed)?;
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
            // Unresolved publication must not advance reported progress.
            if let Some(head) = p.counter.checkpoint().map_err(|e| Error::ProcessorError {
                processor: self.node.clone(),
                kind: ProcessorErrorKind::Other,
                error: e.to_string(),
                source_detail: format_error_sources(&e),
            })? {
                self.metrics.published_sequence.set(head.sequence);
                self.metrics.sealed_unix_nano.set(head.boundary);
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
    use super::super::counter_pane::MINUTE;
    use super::*;
    use serde_json::{Value, json};

    fn declaration() -> Value {
        json!({"instance": "edge", "incarnation": u128::MAX.to_string(),
                "epoch_start_unix_nano": MINUTE, "raw_capacity_bytes": 256 << 20, "lateness": "2s"})
    }

    /// Scenario: A declaration selects a full-width incarnation, or supplies an invalid writer identity, grid, budget or deadline.
    /// Guarantees: Static validation accepts the quoted u128 and rejects invalid declarations without opening a store.
    #[test]
    fn validates_writer_declarations_offline() {
        let validate = METRICS_INTEGRATOR_FACTORY.validate_config;
        validate(&declaration()).unwrap();
        for (field, invalid) in [
            ("instance", json!("../edge")),
            ("incarnation", json!(42)),
            ("incarnation", json!(format!("{}0", u128::MAX))),
            ("epoch_start_unix_nano", json!(MINUTE + 1)),
            ("raw_capacity_bytes", json!(4096)),
            ("raw_capacity_bytes", json!(u64::MAX)),
            ("startup_timeout_ms", json!(0)),
            ("lateness", json!("60000000000s")),
        ] {
            let mut config = declaration();
            config[field] = invalid;
            assert!(validate(&config).is_err(), "{field}");
        }
    }

    /// Scenario: The factory starts with missing, locked, recoverable, then damaged private state.
    /// Guarantees: Only explicit provisioning enables startup; the first idle turn publishes the recorded cutoff, and failed recovery preserves the instance diagnostic.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn resumes_only_provisioned_state_and_publishes_idle_cutoff() {
        use super::super::LocalInput;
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
        use otel_arrow_dfe_telemetry::{
            registry::TelemetryRegistryHandle, reporter::MetricsReporter,
        };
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
        let prepare = || async {
            let node = test_node("record");
            let mut wrapper = (METRICS_INTEGRATOR_FACTORY.create)(
                pipeline.clone(),
                node.clone(),
                Arc::new(NodeUserConfig::with_user_config(
                    METRICS_INTEGRATOR_URN.into(),
                    declaration(),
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
                .prepare_runtime(
                    reporter,
                    Interests::empty(),
                    test_pipeline_runtime_services(),
                )
                .await
                .map(TestContext::new)
        };
        let failed = |e| {
            assert!(
                matches!(e, Error::ProcessorError { error, .. } if error.contains("cannot resume integrator instance \"edge\""))
            )
        };
        failed(prepare().await.err().expect("missing state"));
        let mut writer = FirstCounter::create_in(&root, "edge", u128::MAX, 256 << 20, MINUTE)
            .await
            .unwrap();
        failed(prepare().await.err().expect("writer lock held"));
        let _ = writer
            .admit(vec![LocalInput::Cutoff {
                boundary_unix_nano: 2 * MINUTE,
            }])
            .await
            .unwrap();
        drop(writer);
        let mut ctx = prepare().await.unwrap();
        let due = ctx
            .next_local_control_deadline()
            .expect("initial idle wakeup");
        let wake = ctx.take_due_local_control(due).unwrap();
        ctx.process(Message::Control(wake)).await.unwrap();
        drop(ctx);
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
        failed(prepare().await.err().expect("damaged head"));
    }
}
