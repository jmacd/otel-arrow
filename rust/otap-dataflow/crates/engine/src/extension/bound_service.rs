// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::EffectHandler;
use crate::control::ExtensionControlMsg;
use crate::error::Error;
use crate::local::extension::{ControlChannel, Extension};
use crate::terminal_state::TerminalState;
use futures::future::LocalBoxFuture;
use otel_arrow_dfe_telemetry::metrics::MetricSetSnapshot;
use std::cell::Cell;
use std::rc::Rc;
use tokio::sync::oneshot;

type Service = LocalBoxFuture<'static, Result<(), Error>>;

/// One supervised task, shared only to satisfy the local extension builder.
#[derive(Clone)]
pub(super) struct BoundService(Rc<Cell<Option<oneshot::Receiver<Service>>>>);

impl BoundService {
    pub(super) fn new(rx: oneshot::Receiver<Service>) -> Self {
        Self(Rc::new(Cell::new(Some(rx))))
    }
}

#[async_trait::async_trait(?Send)]
impl Extension for BoundService {
    async fn start(
        self: Rc<Self>,
        mut control: ControlChannel,
        effects: EffectHandler,
    ) -> Result<TerminalState, Error> {
        let exited = || Error::ExtensionExitedBeforeShutdown {
            extension: effects.extension_id().to_string(),
        };
        let rx = self.0.take().ok_or_else(exited)?;
        let run = async { rx.await.map_err(|_| exited())?.await };
        tokio::pin!(run);
        loop {
            tokio::select! {
                biased;
                msg = control.recv() => match msg {
                    Ok(ExtensionControlMsg::Shutdown { deadline, .. }) => return Ok(TerminalState::new(deadline, Vec::<MetricSetSnapshot>::new())),
                    Ok(ExtensionControlMsg::CollectTelemetry { .. } | ExtensionControlMsg::Config { .. }) => {}
                    Err(_) => return Err(exited()),
                },
                result = &mut run => { result?; return Err(exited()); }
            }
        }
    }
}
