// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{FirstCounter, JournalError, LocalInput, ServiceCounterPublisher};
use async_trait::async_trait;
use otel_arrow_dfe_config::SignalType;
use otel_arrow_dfe_engine::control::{AckMsg, NackMsg, NodeControlMsg, WakeupRevision, WakeupSlot};
use otel_arrow_dfe_engine::error::{Error, ProcessorErrorKind, format_error_sources};
use otel_arrow_dfe_engine::local::processor::{EffectHandler, Processor};
use otel_arrow_dfe_engine::message::Message;
use otel_arrow_dfe_engine::processor::{
    FlowMetricHook, LocalWakeupRequirements, ProcessorRuntimeRequirements,
};
use otel_arrow_dfe_engine::{ConsumerEffectHandlerExtension, WakeupError};
use otel_arrow_dfe_otap::pdata::{OtapPdata, PdataEffectHandlerExtension};
use otel_arrow_dfe_pdata::otap::OtapArrowRecords;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

mod push;
use push::Push;
pub(super) use push::PushConfig;

const CUTOFF: WakeupSlot = WakeupSlot(0);

pub(super) const REQUIREMENTS: ProcessorRuntimeRequirements = ProcessorRuntimeRequirements {
    local_wakeups: Some(LocalWakeupRequirements::new(1).with_initial_slot(CUTOFF)),
    ..ProcessorRuntimeRequirements::none()
};

pub(super) struct CounterProcessor<C> {
    pub(super) counter: Writer,
    clock: C,
    lag_ns: u64,
    revision: Option<WakeupRevision>,
    pressured: bool,
    cutoff_reserved: bool,
    idle: bool,
    push: Option<Push>,
}

pub(super) enum Writer {
    Fixed(FirstCounter),
    Service(ServiceCounterPublisher),
}

impl FirstCounter {
    /// Give an already opened writer to a pipeline-local processor. Bind any
    /// read handles first. Each input ACK confirms raw admission, not sealing
    /// or downstream export. The sole wakeup is independent of input and GETs.
    pub fn into_processor(
        self,
        lateness: Duration,
    ) -> Result<impl Processor<OtapPdata>, JournalError> {
        with_clock(self, lateness, SystemTime::now, None)
    }
}

impl ServiceCounterPublisher {
    /// Drive a clocked service writer as a local sink, independently of HTTP reads.
    pub fn into_processor(
        self,
        lateness: Duration,
    ) -> Result<impl Processor<OtapPdata>, JournalError> {
        with_service_clock(self, lateness, SystemTime::now)
    }
}

pub(super) fn with_service_clock<C: Fn() -> SystemTime>(
    counter: ServiceCounterPublisher,
    lateness: Duration,
    clock: C,
) -> Result<CounterProcessor<C>, JournalError> {
    processor(Writer::Service(counter), lateness, clock, None)
}

pub(super) fn with_clock<C: Fn() -> SystemTime>(
    counter: FirstCounter,
    lateness: Duration,
    clock: C,
    push: Option<PushConfig>,
) -> Result<CounterProcessor<C>, JournalError> {
    let push = match (counter.push_binding()?, push) {
        (None, None) => None,
        (Some((name, generation)), Some(config)) if name == config.output => {
            Some(Push::new(config, generation))
        }
        _ => {
            return Err(JournalError::Invalid(
                "processor must bind the stored push reader",
            ));
        }
    };
    processor(Writer::Fixed(counter), lateness, clock, push)
}

fn processor<C: Fn() -> SystemTime>(
    counter: Writer,
    lateness: Duration,
    clock: C,
    push: Option<Push>,
) -> Result<CounterProcessor<C>, JournalError> {
    let mut p = CounterProcessor {
        counter,
        clock,
        lag_ns: lateness
            .as_nanos()
            .try_into()
            .map_err(|_| JournalError::Invalid("lateness exceeds the timestamp range"))?,
        revision: None,
        pressured: false,
        cutoff_reserved: false,
        idle: false,
        push,
    };
    p.check_service_limit()?;
    Ok(p)
}

fn fatal(handler: &EffectHandler<OtapPdata>, error: JournalError) -> Error {
    Error::ProcessorError {
        processor: handler.processor_id(),
        kind: ProcessorErrorKind::Other,
        source_detail: format_error_sources(&error),
        error: error.to_string(),
    }
}

impl<C: Fn() -> SystemTime> CounterProcessor<C> {
    fn receipt_time(&self) -> Result<u64, JournalError> {
        (self.clock)()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|d| d.as_nanos().try_into().ok())
            .ok_or(JournalError::Invalid("invalid integrator UTC clock"))
    }

    fn check_service_limit(&mut self) -> Result<(), JournalError> {
        if let Writer::Service(p) = &self.counter {
            let reserved = p.remaining_records()? <= 1;
            if reserved && !self.cutoff_reserved {
                otel_arrow_dfe_telemetry::otel_warn!(
                    "metrics_integrator.service_prefix_limit",
                    message =
                        "service input paused; retained prefix has at most one cutoff slot left"
                );
            }
            self.cutoff_reserved = reserved;
        }
        Ok(())
    }

    async fn wake(
        &mut self,
        handler: &EffectHandler<OtapPdata>,
        due: Instant,
    ) -> Result<(), Error> {
        let now = self.receipt_time().map_err(|e| fatal(handler, e))?;
        let horizon = now.saturating_sub(self.lag_ns);
        match &mut self.counter {
            Writer::Fixed(p) => {
                if !p.push_at_limit()
                    && p.on_wakeup(horizon)
                        .await
                        .map_err(|e| fatal(handler, e))?
                        .is_some()
                {
                    self.pressured = false;
                }
                if let Some(push) = &mut self.push {
                    push.tick(p, handler, Instant::now().max(due)).await?;
                }
            }
            Writer::Service(p) => {
                match p.on_wakeup(horizon, now, self.pressured).await {
                    Ok(true) => self.pressured = false,
                    Ok(false) => (),
                    Err(JournalError::Storage(e)) if e.is_at_capacity() => {
                        // A failed cutoff cannot authorize release. Keep the last
                        // confirmed result available to GET while paused.
                        self.pressured = true;
                        otel_arrow_dfe_telemetry::otel_warn!("metrics_integrator.service_storage_limit", error = %e);
                        return Ok(());
                    }
                    Err(e) => return Err(fatal(handler, e)),
                }
                self.check_service_limit().map_err(|e| fatal(handler, e))?;
            }
        }
        self.arm(handler)
    }

    fn arm(&mut self, handler: &EffectHandler<OtapPdata>) -> Result<(), Error> {
        // Disk work or a wall-clock adjustment may have changed the horizon.
        // Recheck at least once per minute even after a backward clock step.
        let now = Instant::now();
        let horizon = || {
            self.receipt_time()
                .map(|now| now.saturating_sub(self.lag_ns))
                .map_err(|e| fatal(handler, e))
        };
        let delay = match &self.counter {
            Writer::Fixed(p) if p.push_at_limit() => None,
            Writer::Fixed(p) => Some(p.wakeup_delay(horizon()?).map_err(|e| fatal(handler, e))?),
            Writer::Service(p) => p
                .wakeup_delay(horizon()?, self.pressured)
                .map_err(|e| fatal(handler, e))?,
        };
        let delivery = match (&self.push, &self.counter) {
            (Some(push), Writer::Fixed(p)) => {
                push.deadline(p, now).map_err(|e| fatal(handler, e))?
            }
            _ => None,
        };
        let Some(when) = delay
            .map(|d| now + d.min(Duration::from_secs(60)))
            .into_iter()
            .chain(delivery)
            .min()
        else {
            if matches!(self.counter, Writer::Fixed(_)) {
                return Err(fatal(
                    handler,
                    JournalError::Invalid("writer has no cutoff or delivery deadline"),
                ));
            }
            self.idle = true;
            return Ok(());
        };
        self.idle = false;
        match handler.set_wakeup(CUTOFF, when) {
            Ok(set) => self.revision = Some(set.revision()),
            Err(WakeupError::ShuttingDown) => {}
            Err(e) => {
                return Err(Error::ProcessorError {
                    processor: handler.processor_id(),
                    kind: ProcessorErrorKind::Other,
                    error: format!("cannot arm integrator cutoff: {e:?}"),
                    source_detail: String::new(),
                });
            }
        }
        Ok(())
    }

    async fn admit(
        &mut self,
        data: OtapPdata,
        handler: &EffectHandler<OtapPdata>,
    ) -> Result<(), Error> {
        if data.signal_type() != SignalType::Metrics {
            return handler
                .notify_nack(NackMsg::new_permanent(
                    "metrics integrator requires metrics",
                    data,
                ))
                .await;
        }
        let receipt = if matches!(self.counter, Writer::Service(_)) {
            Some(self.receipt_time().map_err(|e| fatal(handler, e))?)
        } else {
            None
        };
        let (delivery, records) = match handler.prepare_otap_work(data).await {
            Ok(work) => work,
            Err(err) => {
                let (error, original) = err.into_parts();
                return handler
                    .notify_nack(NackMsg::new_permanent(error.to_string(), original))
                    .await;
            }
        };
        let OtapArrowRecords::Metrics(metrics) = records else {
            return handler
                .notify_nack(NackMsg::new_permanent(
                    "decoder returned a different signal",
                    delivery.into_pdata(),
                ))
                .await;
        };
        let admitted = match &mut self.counter {
            Writer::Fixed(p) => {
                if let Err(e) = p.validate_metrics(&metrics) {
                    return handler
                        .notify_nack(NackMsg::new_permanent(e.to_string(), delivery.into_pdata()))
                        .await;
                }
                p.admit(vec![LocalInput::Metrics(metrics)]).await
            }
            Writer::Service(p) => {
                p.admit(
                    vec![LocalInput::Metrics(metrics)],
                    receipt.expect("sampled service receipt"),
                )
                .await
            }
        };
        match admitted {
            Ok(_) => {
                self.check_service_limit().map_err(|e| fatal(handler, e))?;
                if self.idle {
                    self.arm(handler)?;
                }
                let mut ack = delivery.into_pdata();
                ack.complete_processor_without_output(handler);
                handler.notify_ack(AckMsg::new(ack)).await
            }
            Err(JournalError::Storage(e)) if e.is_at_capacity() => {
                self.pressured = true;
                // A quiescent service can still spend its reserved cutoff to finalize
                // the WAL. Keep data paused until that control turn completes.
                if self.idle {
                    self.arm(handler)?;
                }
                handler
                    .notify_nack(NackMsg::new(e.to_string(), delivery.into_pdata()))
                    .await
            }
            Err(e @ JournalError::PushReaderLag) => {
                handler
                    .notify_nack(NackMsg::new(e.to_string(), delivery.into_pdata()))
                    .await
            }
            Err(
                e
                @ (JournalError::RejectedRegionalInput(_) | JournalError::RejectedServiceInput(_)),
            ) => {
                handler
                    .notify_nack(NackMsg::new_permanent(e.to_string(), delivery.into_pdata()))
                    .await
            }
            // In particular, do not claim rejection (or success) after an
            // ambiguous acceptance update. Stop the writer for recovery.
            Err(e) => Err(fatal(handler, e)),
        }
    }
}

#[async_trait(?Send)]
impl<C: Fn() -> SystemTime> Processor<OtapPdata> for CounterProcessor<C> {
    fn runtime_requirements(&self) -> ProcessorRuntimeRequirements {
        REQUIREMENTS
    }

    fn accept_pdata(&self) -> bool {
        !self.pressured
            && !self.cutoff_reserved
            && !matches!(&self.counter, Writer::Service(p) if p.finalizing())
            && !matches!(&self.counter, Writer::Fixed(p) if p.push_at_limit())
    }

    async fn process(
        &mut self,
        msg: Message<OtapPdata>,
        handler: &mut EffectHandler<OtapPdata>,
    ) -> Result<(), Error> {
        match msg {
            Message::PData(data) => self.admit(data, handler).await,
            Message::Control(NodeControlMsg::Wakeup {
                slot: CUTOFF,
                revision,
                when,
            }) if self.revision.is_none_or(|armed| armed == revision) => {
                self.wake(handler, when).await
            }
            Message::Control(NodeControlMsg::Ack(ack)) => {
                if let (Some(push), Writer::Fixed(p)) = (&mut self.push, &mut self.counter)
                    && let Some(seq) = push.matches(&ack.unwind.route.calldata)
                {
                    push.ack(p, seq, handler).await?;
                    self.arm(handler)?;
                }
                Ok(())
            }
            Message::Control(NodeControlMsg::Nack(nack)) => {
                if let Some(push) = &mut self.push
                    && let Some(seq) = push.matches(&nack.unwind.route.calldata)
                {
                    push.nack(seq, nack.permanent, &nack.reason, handler)?;
                    self.arm(handler)?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}
