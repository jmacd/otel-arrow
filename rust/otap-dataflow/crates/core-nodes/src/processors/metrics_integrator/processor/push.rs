// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{
    EffectHandler, Error, FirstCounter, JournalError, OtapPdata, ProcessorErrorKind, fatal,
};
use otel_arrow_dfe_config::PortName;
use otel_arrow_dfe_engine::{
    Interests, MessageSourceLocalEffectHandlerExtension, ProducerEffectHandlerExtension,
    RouteAdmission, control::CallData,
};
use otel_arrow_dfe_pdata::OtapArrowRecords;
use serde::Deserialize;
use std::{
    num::{NonZeroU32, NonZeroU64},
    time::{Duration, Instant},
};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in super::super) struct PushConfig {
    pub output: PortName,
    #[serde(default = "retry_ms")]
    retry_delay_ms: NonZeroU32,
    #[serde(default = "timeout_ms")]
    ack_timeout_ms: NonZeroU32,
}

const fn retry_ms() -> NonZeroU32 {
    NonZeroU32::new(1_000).expect("positive delay")
}
const fn timeout_ms() -> NonZeroU32 {
    NonZeroU32::new(30_000).expect("positive timeout")
}

enum Delivery {
    Ready,
    RetryAt(Instant),
    InFlight {
        sequence: NonZeroU64,
        attempt: u64,
        deadline: Instant,
    },
}

pub(super) struct Push {
    config: PushConfig,
    generation: NonZeroU64,
    delivery: Delivery,
    attempt: u64,
    warned_nack: bool,
}

impl Push {
    pub fn new(config: PushConfig, generation: NonZeroU64) -> Self {
        Self {
            config,
            generation,
            delivery: Delivery::Ready,
            attempt: 0,
            warned_nack: false,
        }
    }

    pub fn deadline(
        &self,
        counter: &FirstCounter,
        now: Instant,
    ) -> Result<Option<Instant>, JournalError> {
        Ok(match self.delivery {
            Delivery::Ready => counter.push_next()?.map(|_| now),
            Delivery::RetryAt(t) | Delivery::InFlight { deadline: t, .. } => Some(t),
        })
    }

    fn retry(&mut self) {
        self.delivery = Delivery::RetryAt(
            Instant::now() + Duration::from_millis(self.config.retry_delay_ms.get().into()),
        );
    }

    pub async fn tick(
        &mut self,
        counter: &mut FirstCounter,
        handler: &EffectHandler<OtapPdata>,
        now: Instant,
    ) -> Result<(), Error> {
        match self.delivery {
            Delivery::InFlight {
                sequence, deadline, ..
            } if now >= deadline => {
                return Err(delivery_error(
                    handler,
                    format!(
                        "push reader {:?} timed out waiting for commit {sequence}; resume to retry",
                        self.config.output
                    ),
                ));
            }
            Delivery::InFlight { .. } => return Ok(()),
            Delivery::RetryAt(t) if now < t => return Ok(()),
            _ => (),
        }
        self.delivery = Delivery::Ready;
        let Some(seq) = counter.push_next().map_err(|e| fatal(handler, e))? else {
            return Ok(());
        };
        let Some(metrics) = counter.push_points(seq).map_err(|e| fatal(handler, e))? else {
            // This sealed delta has no points: there is no remote message to acknowledge.
            return counter
                .advance_push(self.generation, seq)
                .await
                .map_err(|e| fatal(handler, e));
        };
        let attempt = self
            .attempt
            .checked_add(1)
            .ok_or_else(|| delivery_error(handler, "push attempt sequence exhausted"))?;
        let mut data = OtapPdata::new(
            Default::default(),
            OtapArrowRecords::Metrics(metrics).into(),
        );
        handler.subscribe_to(
            Interests::ACKS | Interests::NACKS,
            smallvec::smallvec![
                self.generation.get().into(),
                seq.get().into(),
                attempt.into()
            ],
            &mut data,
        );
        match handler.try_admit_message_with_source_node_to(self.config.output.clone(), data)? {
            RouteAdmission::Accepted => {
                self.attempt = attempt;
                self.delivery = Delivery::InFlight {
                    sequence: seq,
                    attempt,
                    deadline: Instant::now()
                        + Duration::from_millis(self.config.ack_timeout_ms.get().into()),
                };
            }
            RouteAdmission::RejectedFull(_) => self.retry(),
            RouteAdmission::RejectedClosed(_) => {
                return Err(delivery_error(
                    handler,
                    "push reader output closed; cursor retained",
                ));
            }
        }
        Ok(())
    }

    pub fn matches(&self, calldata: &CallData) -> Option<NonZeroU64> {
        let Delivery::InFlight {
            sequence, attempt, ..
        } = self.delivery
        else {
            return None;
        };
        let [generation, seq, id] = calldata.as_slice() else {
            return None;
        };
        (u64::from(*generation) == self.generation.get()
            && u64::from(*seq) == sequence.get()
            && u64::from(*id) == attempt)
            .then_some(sequence)
    }

    pub async fn ack(
        &mut self,
        counter: &mut FirstCounter,
        seq: NonZeroU64,
        handler: &EffectHandler<OtapPdata>,
    ) -> Result<(), Error> {
        counter
            .advance_push(self.generation, seq)
            .await
            .map_err(|e| fatal(handler, e))?;
        self.delivery = Delivery::Ready;
        self.warned_nack = false;
        Ok(())
    }

    pub fn nack(
        &mut self,
        seq: NonZeroU64,
        permanent: bool,
        reason: &str,
        handler: &EffectHandler<OtapPdata>,
    ) -> Result<(), Error> {
        if permanent {
            return Err(delivery_error(
                handler,
                format!(
                    "push reader {:?} commit {seq} permanently refused: {reason}; cursor retained",
                    self.config.output
                ),
            ));
        }
        if !self.warned_nack {
            otel_arrow_dfe_telemetry::otel_warn!(target: "otel.processor.metrics_integrator",
                "metrics_integrator.push_retry", output = %self.config.output, sequence = seq.get(),
                reason = %reason);
            self.warned_nack = true;
        }
        self.retry();
        Ok(())
    }
}

fn delivery_error(handler: &EffectHandler<OtapPdata>, message: impl Into<String>) -> Error {
    Error::ProcessorError {
        processor: handler.processor_id(),
        kind: ProcessorErrorKind::Other,
        error: message.into(),
        source_detail: String::new(),
    }
}
