// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{CELL_NS, CounterIngressError, Dialect, GaugeUnits, StatsdIngress};
use async_trait::async_trait;
use futures::future::LocalBoxFuture;
use linkme::distributed_slice;
use otel_arrow_dfe_config::{SignalType, error::Error as ConfigError, validation};
use otel_arrow_dfe_engine::admission::{
    AdmissionContext, AdmissionDecision, AdmissionDimension, LocalAdmissionGate,
};
use otel_arrow_dfe_engine::context::PipelineContext;
use otel_arrow_dfe_engine::control::NodeControlMsg;
use otel_arrow_dfe_engine::error::{Error, ReceiverErrorKind, TypedError};
use otel_arrow_dfe_engine::local::receiver as local;
use otel_arrow_dfe_engine::memory_limiter::LocalReceiverAdmissionState;
use otel_arrow_dfe_engine::receiver::ReceiverWrapper;
use otel_arrow_dfe_engine::terminal_state::TerminalState;
use otel_arrow_dfe_engine::{
    MessageSourceLocalEffectHandlerExtension, ReceiverFactory, wiring_contract::WiringContract,
};
use otel_arrow_dfe_otap::{OTAP_RECEIVER_FACTORIES, metrics::ReceiverMetrics, pdata::OtapPdata};
use otel_arrow_dfe_pdata::otap::{OtapArrowRecords, OtapBatchStore};
use otel_arrow_dfe_telemetry::{instrument::Counter, metrics::MetricSet};
use otel_arrow_dfe_telemetry_macros::metric_set;
use serde::Deserialize;
use std::io;
use std::net::SocketAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::{Instant, sleep, sleep_until};

otel_arrow_dfe_telemetry::otel_component_scope!(
    urn = STATSD_RECEIVER_URN,
    target = "otel.receiver.statsd",
);

/// URN of the one-core UDP StatsD receiver.
pub const STATSD_RECEIVER_URN: &str = "urn:otel:receiver:statsd";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    listening_addr: SocketAddr,
    dialect: Dialect,
    #[serde(default)]
    gauge_units: GaugeUnits,
}

/// Factory for the continuous UDP StatsD receiver.
#[allow(unsafe_code)]
#[otel_arrow_dfe_engine::component_inventory(
    category = Receiver,
    description = "Aggregates UDP StatsD counters and observes explicitly mapped gauges",
    attributes(protocol = "UDP", auth = "NONE", feature_flag = "statsd")
)]
#[distributed_slice(OTAP_RECEIVER_FACTORIES)]
pub static STATSD_RECEIVER: ReceiverFactory<OtapPdata> = ReceiverFactory {
    name: STATSD_RECEIVER_URN,
    create: |pipeline, node, node_config, receiver_config, _capabilities| {
        let config = validation::deserialize_typed_config(&node_config.config)?;
        let receiver = StatsdReceiver::new(&pipeline, config)?;
        Ok(
            ReceiverWrapper::local(receiver, node, node_config, receiver_config)
                .with_startup_readiness(),
        )
    },
    // A cell can combine multiple UDP peers. Peer identity belongs on each
    // resource, not in a single transport arrival context for this batch.
    context_declarations: None,
    wiring_contract: WiringContract::UNRESTRICTED,
    validate_config: validation::validate_typed_config::<Config>,
};

#[metric_set(name = "receiver.statsd")]
#[derive(Default, Debug, Clone)]
struct StatsdMetrics {
    /// Counter and gauge lines incorporated into cells (one per packed line).
    #[metric(unit = "{line}")]
    lines_accepted: Counter<u64>,
    /// Malformed or arithmetically unrepresentable lines.
    #[metric(unit = "{line}")]
    lines_invalid: Counter<u64>,
    /// Lines with unsupported types, fields or dialect extensions.
    #[metric(unit = "{line}")]
    lines_unsupported: Counter<u64>,
    /// Lines refused by syntax-size or active-state limits.
    #[metric(unit = "{line}")]
    lines_limited: Counter<u64>,
    /// Relative gauge lines received without an established sender/series level.
    #[metric(unit = "{line}")]
    lines_unknown_gauge_base: Counter<u64>,
    /// Datagrams entirely refused at the byte limit.
    #[metric(unit = "{datagram}")]
    datagrams_oversized: Counter<u64>,
    /// Datagrams entirely refused at the line limit.
    #[metric(unit = "{datagram}")]
    datagrams_too_many_lines: Counter<u64>,
    /// Datagrams received behind an already closed interval after clock rollback.
    #[metric(unit = "{datagram}")]
    datagrams_late: Counter<u64>,
    /// Datagrams shed under enforced memory pressure.
    #[metric(unit = "{datagram}")]
    datagrams_shed: Counter<u64>,
    /// Datagrams rejected by the configured message-rate gate.
    #[metric(unit = "{datagram}")]
    datagrams_throttled: Counter<u64>,
    /// Nonempty cells enqueued downstream.
    #[metric(unit = "{cell}")]
    cells_sent: Counter<u64>,
    /// Closed cells whose downstream handoff returned an error.
    #[metric(unit = "{cell}")]
    cells_failed: Counter<u64>,
    /// Aggregated points still open or waiting for handoff at the shutdown deadline.
    #[metric(unit = "{data_point}")]
    points_abandoned: Counter<u64>,
}

struct StatsdReceiver {
    listening_addr: SocketAddr,
    input: StatsdIngress,
    pressure: LocalReceiverAdmissionState,
    gate: Option<LocalAdmissionGate>,
    received: ReceiverMetrics,
    metrics: MetricSet<StatsdMetrics>,
}

fn utc_now() -> Result<u64, CounterIngressError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_nanos()).ok())
        .filter(|&t| t > 0 && t <= i64::MAX as u64)
        .ok_or(CounterIngressError::Timestamp)
}

impl StatsdReceiver {
    fn new(pipeline: &PipelineContext, config: Config) -> Result<Self, ConfigError> {
        if pipeline.num_cores() != 1 {
            return Err(ConfigError::InvalidUserConfig {
                error: "receiver:statsd requires one pipeline core so each sender/series cell has one owner".into(),
            });
        }
        let pressure =
            LocalReceiverAdmissionState::from_process_state(&pipeline.memory_pressure_state());
        let gate = pipeline
            .admission()
            .bind_local(AdmissionDimension::Messages, pressure.clone())
            .map_err(|e| ConfigError::InvalidUserConfig {
                error: e.to_string(),
            })?;
        Ok(Self {
            listening_addr: config.listening_addr,
            input: StatsdIngress::with_gauge_units(config.dialect, config.gauge_units),
            pressure,
            gate,
            metrics: StatsdMetrics::register(pipeline),
            received: ReceiverMetrics::register(pipeline),
        })
    }

    fn observe(
        &mut self,
        peer: SocketAddr,
        now: u64,
        packet: &[u8],
    ) -> Result<(), CounterIngressError> {
        let signal = SignalType::Metrics;
        let completed = self.received.processing().run(|p| {
            p.set_payload_size_with(|| packet.len());
            if self.pressure.should_shed_ingress() {
                self.metrics.datagrams_shed.inc();
            } else if self.gate.as_ref().is_some_and(|gate| {
                matches!(
                    gate.admit(1, AdmissionContext::EMPTY),
                    AdmissionDecision::Throttle { .. } | AdmissionDecision::Oversized
                )
            }) {
                self.metrics.datagrams_throttled.inc();
            } else {
                match self.input.observe(peer.ip(), now, packet) {
                    Ok(counts) => {
                        self.metrics.lines_accepted.add(counts.accepted as u64);
                        self.metrics.lines_invalid.add(counts.invalid as u64);
                        self.metrics
                            .lines_unsupported
                            .add(counts.unsupported as u64);
                        self.metrics.lines_limited.add(counts.limited as u64);
                        self.metrics
                            .lines_unknown_gauge_base
                            .add(counts.unknown_gauge_base as u64);
                        if counts.accepted != 0 {
                            return Ok((signal, ()));
                        }
                    }
                    Err(CounterIngressError::DatagramTooLarge) => {
                        self.metrics.datagrams_oversized.inc()
                    }
                    Err(CounterIngressError::TooManyLines) => {
                        self.metrics.datagrams_too_many_lines.inc()
                    }
                    Err(CounterIngressError::Closed) => self.metrics.datagrams_late.inc(),
                    Err(error) => return Err(p.failed(signal, Some(error))),
                }
            }
            Err(p.refused(signal, None))
        });
        match self.received.record(completed) {
            Err(Some(fatal)) => Err(fatal),
            Ok(()) | Err(None) => Ok(()),
        }
    }

    async fn run(
        mut self,
        control: local::ControlChannel<OtapPdata>,
        effects: local::EffectHandler<OtapPdata>,
        receive: impl AsyncFnMut(&mut [u8]) -> io::Result<(usize, SocketAddr)>,
        utc: impl Fn() -> Result<u64, CounterIngressError>,
    ) -> Result<TerminalState, Error> {
        let mut deadline = None;
        let result = self
            .drive(control, &effects, receive, utc, &mut deadline)
            .await;
        let mut snapshots = self.received.terminal_snapshots();
        snapshots.extend(self.metrics.terminal_snapshots());
        let stop = deadline.unwrap_or_else(|| Instant::now() + Duration::from_secs(5));
        let terminal = TerminalState::new(stop.into_std(), snapshots);
        if let Err(error) = result {
            if let Err(report_error) = effects.report_terminal_metrics(terminal).await {
                otel_warn!("statsd_receiver.terminal_metrics_failed", error = %report_error);
            }
            return Err(error);
        }
        Ok(terminal)
    }

    async fn drive(
        &mut self,
        mut control: local::ControlChannel<OtapPdata>,
        effects: &local::EffectHandler<OtapPdata>,
        mut receive: impl AsyncFnMut(&mut [u8]) -> io::Result<(usize, SocketAddr)>,
        utc: impl Fn() -> Result<u64, CounterIngressError>,
        deadline: &mut Option<Instant>,
    ) -> Result<(), Error> {
        let failure = |e: CounterIngressError| Error::ReceiverError {
            receiver: effects.receiver_id(),
            kind: ReceiverErrorKind::Other,
            error: e.to_string(),
            source_detail: String::new(),
        };
        // A full conventional UDP payload fits even on platforms that report
        // truncation as an I/O error. Apply the smaller parser limit afterwards.
        let mut buf = vec![0; 65536];
        let timer = sleep(Duration::ZERO);
        tokio::pin!(timer);
        let mut armed = None;
        let mut due = false;
        let mut send: Option<LocalBoxFuture<'_, Result<(), TypedError<OtapPdata>>>> = None;
        let mut sending_points = 0;
        let mut notify_drained = false;
        let _ = utc().map_err(failure)?;
        effects.signal_ready();
        loop {
            let end = self.input.next_cell_end();
            if let Some(stop) = *deadline
                && (Instant::now() >= stop || (end.is_none() && send.is_none()))
            {
                let abandoned = sending_points
                    + self
                        .input
                        .cells
                        .values()
                        .map(|c| c.series_count)
                        .sum::<usize>();
                drop(send);
                if abandoned != 0 {
                    self.metrics.points_abandoned.add(abandoned as u64);
                    otel_warn!(
                        "statsd_receiver.drain_expired",
                        points = abandoned,
                        message = "Stopped before counter points could be handed off"
                    );
                }
                if notify_drained {
                    effects.notify_receiver_drained().await?;
                }
                return Ok(());
            }
            if end != armed {
                armed = end;
                if let Some(end) = end {
                    let now = utc().map_err(failure)?;
                    // A receipt exactly at end still belongs to this cell.
                    due = now > end;
                    let delay = Duration::from_nanos((end + 1).saturating_sub(now).min(CELL_NS));
                    timer.as_mut().reset(Instant::now() + delay);
                }
            }
            tokio::select! {
                biased;
                msg = control.recv() => {
                    let msg = msg.map_err(Error::ChannelRecvError)?;
                    notify_drained |= matches!(msg, NodeControlMsg::DrainIngress { .. });
                    match msg {
                        NodeControlMsg::CollectTelemetry { mut metrics_reporter } => {
                            if let Err(e) = self.received.report(&mut metrics_reporter)
                                .and_then(|()| metrics_reporter.report(&mut self.metrics))
                            {
                                otel_warn!("statsd_receiver.telemetry_failed", error = %e);
                            }
                        }
                        NodeControlMsg::MemoryPressureChanged { update } => self.pressure.apply(update),
                        NodeControlMsg::DrainIngress { deadline: stop, .. }
                        | NodeControlMsg::Shutdown { deadline: stop, .. } => {
                            let stop = Instant::from_std(stop);
                            *deadline = Some(deadline.map_or(stop, |prior| prior.min(stop)));
                        }
                        _ => {}
                    }
                }
                () = async { sleep_until(deadline.expect("draining")).await }, if deadline.is_some() => {}
                result = async { send.as_mut().expect("pending send").await }, if send.is_some() => {
                    if let Err(error) = result {
                        self.metrics.cells_failed.inc();
                        otel_warn!("statsd_receiver.handoff_failed", points = sending_points, error = %error);
                        return Err(Error::from(error));
                    }
                    self.metrics.cells_sent.inc();
                    sending_points = 0;
                    send = None;
                }
                () = async { if !due { timer.as_mut().await; } }, if armed.is_some() && send.is_none() => {
                    armed = None;
                    let horizon = utc().map_err(failure)?.saturating_sub(1);
                    if let Some(batch) = self.input.flush_next(horizon).map_err(failure)? {
                        sending_points = batch.num_items();
                        let data = OtapPdata::new(Default::default(), OtapArrowRecords::Metrics(batch).into());
                        send = Some(effects.send_message_with_source_node(data));
                    }
                }
                item = receive(&mut buf), if deadline.is_none() && send.is_none() => {
                    let (size, peer) = item.map_err(|error| Error::IoError { node: effects.receiver_id(), error })?;
                    let now = utc().map_err(failure)?;
                    self.observe(peer, now, &buf[..size]).map_err(failure)?;
                    // A forward UTC jump can cross a boundary before the
                    // monotonic timer fires. Service it before another receive.
                    due |= armed.is_some_and(|end| now > end);
                }
            }
        }
    }
}

#[async_trait(?Send)]
impl local::Receiver<OtapPdata> for StatsdReceiver {
    async fn start(
        self: Box<Self>,
        control: local::ControlChannel<OtapPdata>,
        effects: local::EffectHandler<OtapPdata>,
    ) -> Result<TerminalState, Error> {
        let socket = effects.udp_socket(self.listening_addr)?;
        self.run(
            control,
            effects,
            async |buf| socket.recv_from(buf).await,
            utc_now,
        )
        .await
    }
}

#[cfg(test)]
mod tests;
