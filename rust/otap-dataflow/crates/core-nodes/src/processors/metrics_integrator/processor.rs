// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{FirstCounter, JournalError, LocalInput};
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
    pub(super) counter: FirstCounter,
    clock: C,
    lag_ns: u64,
    revision: Option<WakeupRevision>,
    pressured: bool,
    push: Option<Push>,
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
    Ok(CounterProcessor {
        counter,
        clock,
        lag_ns: lateness
            .as_nanos()
            .try_into()
            .map_err(|_| JournalError::Invalid("lateness exceeds the timestamp range"))?,
        revision: None,
        pressured: false,
        push,
    })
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
    fn horizon(&self) -> Result<u64, JournalError> {
        let now: u64 = (self.clock)()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|d| d.as_nanos().try_into().ok())
            .ok_or(JournalError::Invalid("invalid integrator UTC horizon"))?;
        Ok(now.saturating_sub(self.lag_ns))
    }

    async fn wake(
        &mut self,
        handler: &EffectHandler<OtapPdata>,
        due: Instant,
    ) -> Result<(), Error> {
        let horizon = self.horizon().map_err(|e| fatal(handler, e))?;
        if !self.counter.push_at_limit()
            && self
                .counter
                .on_wakeup(horizon)
                .await
                .map_err(|e| fatal(handler, e))?
                .is_some()
        {
            self.pressured = false;
        }
        if let Some(push) = &mut self.push {
            push.tick(&mut self.counter, handler, Instant::now().max(due))
                .await?;
        }
        self.arm(handler)
    }

    fn arm(&mut self, handler: &EffectHandler<OtapPdata>) -> Result<(), Error> {
        // Disk work or a wall-clock adjustment may have changed the horizon.
        // Recheck at least once per minute even after a backward clock step.
        let now = Instant::now();
        let cutoff = if self.counter.push_at_limit() {
            None
        } else {
            let delay = self
                .horizon()
                .and_then(|now| self.counter.wakeup_delay(now))
                .map_err(|e| fatal(handler, e))?;
            Some(now + delay.min(Duration::from_secs(60)))
        };
        let delivery = self
            .push
            .as_ref()
            .map(|p| p.deadline(&self.counter, now))
            .transpose()
            .map_err(|e| fatal(handler, e))?
            .flatten();
        let when = cutoff
            .into_iter()
            .chain(delivery)
            .min()
            .expect("a bound reader or the cutoff can make progress");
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
        if let Err(e) = self.counter.validate_metrics(&metrics) {
            return handler
                .notify_nack(NackMsg::new_permanent(e.to_string(), delivery.into_pdata()))
                .await;
        }
        match self.counter.admit(vec![LocalInput::Metrics(metrics)]).await {
            Ok(_) => {
                let mut ack = delivery.into_pdata();
                ack.complete_processor_without_output(handler);
                handler.notify_ack(AckMsg::new(ack)).await
            }
            Err(JournalError::Storage(e)) if e.is_at_capacity() => {
                self.pressured = true;
                handler
                    .notify_nack(NackMsg::new(e.to_string(), delivery.into_pdata()))
                    .await
            }
            Err(e @ JournalError::PushReaderLag) => {
                handler
                    .notify_nack(NackMsg::new(e.to_string(), delivery.into_pdata()))
                    .await
            }
            Err(e @ JournalError::RejectedRegionalInput(_)) => {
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
        !self.pressured && !self.counter.push_at_limit()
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
                if let Some(push) = &mut self.push
                    && let Some(seq) = push.matches(&ack.unwind.route.calldata)
                {
                    push.ack(&mut self.counter, seq, handler).await?;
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
