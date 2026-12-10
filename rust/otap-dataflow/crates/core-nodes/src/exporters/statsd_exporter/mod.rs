// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Local UDP delivery of scalar metric datagrams produced by the pipeline's selected codec.

use crate::receivers::statsd_receiver::{Dialect, MAX_DATAGRAM_BYTES};
use async_trait::async_trait;
use linkme::distributed_slice;
use otel_arrow_dfe_config::{SignalType, error::Error as ConfigError, validation};
use otel_arrow_dfe_engine::{
    ConsumerEffectHandlerExtension, ExporterFactory,
    control::{AckMsg, NackMsg, NodeControlMsg},
    error::{Error, ExporterErrorKind},
    exporter::ExporterWrapper,
    local::exporter::{EffectHandler, Exporter},
    message::{ExporterInbox, Message},
    runtime_services::CodecEffectHandler,
    terminal_state::TerminalState,
    wiring_contract::WiringContract,
};
use otel_arrow_dfe_otap::{
    OTAP_EXPORTER_FACTORIES,
    metrics::ExporterMetrics,
    pdata::{OtapPdata, PdataEffectHandlerExtension},
};
use otel_arrow_dfe_pdata_codec::{
    EncodePolicy, EncodingPlan,
    builtins::{DOGSTATSD_V11_ENCODING, STATSD_ENCODING},
};
use otel_arrow_dfe_telemetry::{instrument::Counter, metrics::MetricSet};
use otel_arrow_dfe_telemetry_macros::metric_set;
use serde::Deserialize;
use std::{
    io,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    num::NonZeroUsize,
    time::Duration,
};
use tokio::{
    net::UdpSocket,
    time::{Instant, timeout_at},
};

mod packet;
#[cfg(test)]
mod tests;

/// URN of the StatsD UDP exporter.
pub const STATSD_EXPORTER_URN: &str = "urn:otel:exporter:statsd";
otel_arrow_dfe_telemetry::otel_component_scope!(
    urn = STATSD_EXPORTER_URN,
    target = "otel.exporter.statsd"
);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    endpoint: SocketAddr,
    dialect: Dialect,
    #[serde(default = "default_packet_size")]
    max_datagram_bytes: NonZeroUsize,
}

const fn default_packet_size() -> NonZeroUsize {
    NonZeroUsize::new(1200).expect("positive packet size")
}

impl Config {
    fn parse(raw: &serde_json::Value) -> Result<Self, ConfigError> {
        let config: Self = validation::deserialize_typed_config(raw)?;
        if config.endpoint.port() == 0 || config.endpoint.ip().is_unspecified() {
            return Err(ConfigError::InvalidUserConfig {
                error: "StatsD endpoint requires a destination IP address and a nonzero port"
                    .into(),
            });
        }
        if config.max_datagram_bytes.get() > MAX_DATAGRAM_BYTES {
            return Err(ConfigError::InvalidUserConfig {
                error: format!("max_datagram_bytes cannot exceed {MAX_DATAGRAM_BYTES}"),
            });
        }
        Ok(config)
    }

    fn plan(&self, effects: &EffectHandler<OtapPdata>) -> Result<EncodingPlan, Error> {
        let encoding = match self.dialect {
            Dialect::Statsd => STATSD_ENCODING,
            Dialect::DogStatsdV11 => DOGSTATSD_V11_ENCODING,
        };
        let plan = effects.resolve_encoding_plan(
            &encoding,
            EncodePolicy {
                max_encoded_size: NonZeroUsize::new(MAX_DATAGRAM_BYTES),
            },
        )?;
        plan.codec().require_encoder(SignalType::Metrics)?;
        Ok(plan)
    }
}

#[metric_set(name = "exporter.statsd")]
#[derive(Default, Debug, Clone)]
struct StatsdMetrics {
    /// Complete UDP datagrams accepted by the local socket, including successful prefixes.
    #[metric(unit = "{datagram}")]
    datagrams_sent: Counter<u64>,
    /// Batches rejected before transmission for representation or packet limits.
    #[metric(unit = "{message}")]
    batches_rejected: Counter<u64>,
    /// Datagram sends that failed, timed out, or reported a short write.
    #[metric(unit = "{datagram}")]
    datagrams_failed: Counter<u64>,
    /// Batches unsafe to retry because at least one datagram may already have been sent.
    #[metric(unit = "{message}")]
    batches_partial: Counter<u64>,
}

struct StatsdExporter {
    config: Config,
    boundary: ExporterMetrics,
    metrics: MetricSet<StatsdMetrics>,
}

/// Factory for `exporter:statsd`.
#[allow(unsafe_code)]
#[otel_arrow_dfe_engine::component_inventory(category = Exporter,
    description = "Sends delta counters and named absolute gauges as UDP StatsD or DogStatsD datagrams",
    attributes(protocol = "UDP", auth = "NONE", feature_flag = "statsd"))]
#[distributed_slice(OTAP_EXPORTER_FACTORIES)]
pub static STATSD_EXPORTER: ExporterFactory<OtapPdata> = ExporterFactory {
    name: STATSD_EXPORTER_URN,
    create: |pipeline, node, user, runtime, _| {
        let exporter = StatsdExporter {
            config: Config::parse(&user.config)?,
            boundary: ExporterMetrics::register(&pipeline),
            metrics: StatsdMetrics::register(&pipeline),
        };
        Ok(ExporterWrapper::local(exporter, node, user, runtime))
    },
    context_declarations: None,
    wiring_contract: WiringContract::UNRESTRICTED,
    validate_config: |raw| Config::parse(raw).map(drop),
};

async fn connect(endpoint: SocketAddr) -> io::Result<UdpSocket> {
    let local = if endpoint.is_ipv4() {
        SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0))
    } else {
        SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0))
    };
    let socket = UdpSocket::bind(local).await?;
    socket.connect(endpoint).await?;
    Ok(socket)
}

#[async_trait(?Send)]
impl Exporter<OtapPdata> for StatsdExporter {
    async fn start(
        mut self: Box<Self>,
        mut inbox: ExporterInbox<OtapPdata>,
        effects: EffectHandler<OtapPdata>,
    ) -> Result<TerminalState, Error> {
        let plan = self.config.plan(&effects)?;
        let socket = connect(self.config.endpoint)
            .await
            .map_err(|e| Error::ExporterError {
                exporter: effects.exporter_id(),
                kind: ExporterErrorKind::Connect,
                error: format!(
                    "cannot open UDP socket for StatsD endpoint {}",
                    self.config.endpoint
                ),
                source_detail: e.to_string(),
            })?;
        loop {
            match inbox.recv().await? {
                Message::PData(pdata) => {
                    self.export(pdata, &effects, &plan, async |bytes| {
                        socket.send(bytes).await
                    })
                    .await?
                }
                Message::Control(NodeControlMsg::CollectTelemetry {
                    mut metrics_reporter,
                }) => {
                    if let Err(e) = self
                        .boundary
                        .report(&mut metrics_reporter)
                        .and_then(|()| metrics_reporter.report(&mut self.metrics))
                    {
                        otel_warn!("statsd_exporter.telemetry_failed", error = %e);
                    }
                }
                Message::Control(NodeControlMsg::Shutdown { deadline, .. }) => {
                    let mut snapshots = self.boundary.terminal_snapshots();
                    snapshots.extend(self.metrics.terminal_snapshots());
                    return Ok(TerminalState::new(deadline, snapshots));
                }
                _ => {}
            }
        }
    }
}

enum Failure {
    Rejected(String),
    Send {
        source: io::Error,
        partial: bool,
        sent: usize,
    },
}

impl StatsdExporter {
    async fn export(
        &mut self,
        mut pdata: OtapPdata,
        effects: &EffectHandler<OtapPdata>,
        plan: &EncodingPlan,
        mut send: impl AsyncFnMut(&[u8]) -> io::Result<usize>,
    ) -> Result<(), Error> {
        let signal = pdata.signal_type();
        let mut attempt = self.boundary.attempt(signal);
        attempt.set_item_count_with(|| pdata.num_items() as u64);
        let (delivery, payload) = pdata.into_work();
        let completed = attempt
            .run(async |attempt| {
                if signal != SignalType::Metrics {
                    return Err(
                        attempt.refused(Failure::Rejected("StatsD requires metrics".into()))
                    );
                }
                // The codec checks representation and counter totals before any send.
                // Never forward opaque bytes solely because the dialect name matches.
                let mut records = effects
                    .materialize_otap_payload(payload)
                    .await
                    .map_err(|e| attempt.refused(Failure::Rejected(e.to_string())))?;
                let body = effects
                    .codec_service()
                    .encode_bytes(&mut records, plan)
                    .map_err(|e| attempt.refused(Failure::Rejected(e.to_string())))?;
                drop(records);
                let packets = packet::plan(&body, self.config.max_datagram_bytes)
                    .map_err(|e| attempt.refused(Failure::Rejected(e.into())))?;
                attempt.set_payload_size_with(|| packets.iter().map(|p| p.len()).sum());
                // All packet boundaries are verified before the first send. One deadline
                // covers the entire send loop, not one fresh timeout per datagram.
                let deadline = Instant::now() + Duration::from_secs(1);
                for (sent, packet) in packets.into_iter().enumerate() {
                    let n = timeout_at(deadline, send(packet))
                        .await
                        .map_err(io::Error::from)
                        .and_then(|r| r)
                        .map_err(|source| {
                            attempt.failed(Failure::Send {
                                source,
                                partial: sent != 0,
                                sent,
                            })
                        })?;
                    if n != packet.len() {
                        return Err(attempt.failed(Failure::Send {
                            source: io::Error::other("short UDP send; delivery is uncertain"),
                            partial: true,
                            sent,
                        }));
                    }
                    self.metrics.datagrams_sent.inc();
                }
                Ok(())
            })
            .await;
        let pdata = delivery.into_pdata();
        match self.boundary.record(completed) {
            Ok(()) => effects.notify_ack(AckMsg::new(pdata)).await,
            Err(Failure::Rejected(reason)) => {
                self.metrics.batches_rejected.inc();
                effects
                    .notify_nack(NackMsg::new_permanent(reason, pdata))
                    .await
            }
            Err(Failure::Send {
                source,
                partial,
                sent,
            }) => {
                self.metrics.datagrams_failed.inc();
                let reason =
                    format!("StatsD UDP send failed after {sent} complete datagrams: {source}");
                let nack = if partial {
                    self.metrics.batches_partial.inc();
                    NackMsg::new_permanent(reason, pdata)
                } else {
                    NackMsg::new(reason, pdata)
                };
                effects.notify_nack(nack).await
            }
        }
    }
}
