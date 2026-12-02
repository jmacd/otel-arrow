// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::receivers::statsd_receiver::tests::counts_at;
use otel_arrow_dfe_channel::mpsc;
use otel_arrow_dfe_engine::control::{
    RuntimeControlMsg, RuntimeCtrlMsgReceiver, runtime_ctrl_msg_channel,
};
use otel_arrow_dfe_engine::local::message::{LocalReceiver, LocalSender};
use otel_arrow_dfe_engine::message::{Receiver, Sender};
use otel_arrow_dfe_engine::testing::{
    test_node, test_pipeline_ctx, test_pipeline_runtime_services,
};
use otel_arrow_dfe_pdata_codec::CodecService;
use otel_arrow_dfe_telemetry::metrics::MetricSetSnapshot;
use otel_arrow_dfe_telemetry::reporter::MetricsReporter;
use std::collections::{BTreeMap, HashMap};
use tokio::time::{advance, timeout};

const START: u64 = 2 * CELL_NS - 5_000_000;

struct Harness {
    control: mpsc::Sender<NodeControlMsg<OtapPdata>>,
    packets: tokio::sync::mpsc::Sender<&'static [u8]>,
    output: mpsc::Receiver<OtapPdata>,
    runtime: RuntimeCtrlMsgReceiver<OtapPdata>,
    reports: flume::Receiver<MetricSetSnapshot>,
}

fn harness() -> (Harness, impl Future<Output = Result<TerminalState, Error>>) {
    let (pipeline, _) = test_pipeline_ctx();
    let addr: SocketAddr = "127.0.0.1:8125".parse().unwrap();
    let node = StatsdReceiver::new(
        &pipeline,
        Config {
            listening_addr: addr,
            dialect: Dialect::DogStatsdV11,
        },
    )
    .unwrap();
    let (tx, output) = mpsc::Channel::new(1);
    let (requests, runtime) = runtime_ctrl_msg_channel(4);
    let (reports, reporter) = MetricsReporter::create_new_and_receiver(8);
    let effects = local::EffectHandler::new(
        test_node("statsd"),
        HashMap::from([("out".into(), Sender::Local(LocalSender::mpsc(tx)))]),
        Some("out".into()),
        requests,
        reporter,
        test_pipeline_runtime_services(),
    );
    let (control, rx) = mpsc::Channel::new(4);
    let channel = local::ControlChannel::new(Receiver::Local(LocalReceiver::mpsc(rx)));
    let (packets, mut feed) = tokio::sync::mpsc::channel::<&'static [u8]>(8);
    let start = Instant::now();
    let run = async move {
        node.run(
            channel,
            effects,
            async |buf| {
                let packet = feed.recv().await.expect("test feed stays open");
                buf[..packet.len()].copy_from_slice(packet);
                Ok((packet.len(), addr))
            },
            || Ok(START + start.elapsed().as_nanos() as u64),
        )
        .await
    };
    (
        Harness {
            control,
            packets,
            output,
            runtime,
            reports,
        },
        run,
    )
}

fn metric(state: &TerminalState, name: &str) -> u64 {
    field(
        state
            .metrics()
            .iter()
            .find(|s| s.descriptor().name == "receiver.statsd")
            .unwrap(),
        name,
    )
}

fn field(snapshot: &MetricSetSnapshot, name: &str) -> u64 {
    let index = snapshot
        .descriptor()
        .metrics
        .iter()
        .position(|f| f.name == name)
        .unwrap();
    snapshot.get_metrics()[index].to_u64_lossy()
}

/// Scenario: The output channel closes before a nonempty counter cell can be forwarded.
/// Guarantees: The node exits with the channel error and reports a failed handoff rather than a sent cell.
#[tokio::test(start_paused = true)]
async fn closed_output_preserves_failure_and_terminal_counts() {
    let (h, run) = harness();
    drop(h.output);
    h.packets.try_send(b"requests:7|c").unwrap();
    assert!(matches!(
        timeout(Duration::from_secs(1), run).await.unwrap(),
        Err(Error::ChannelSendError { closed: true, .. })
    ));
    let snapshot = h
        .reports
        .try_iter()
        .find(|s| s.descriptor().name == "receiver.statsd")
        .unwrap();
    assert_eq!(
        (
            field(&snapshot, "cells.failed"),
            field(&snapshot, "cells.sent")
        ),
        (1, 0)
    );
}

fn check_cell(mut batch: OtapPdata, end: u64, expected: i64) {
    let OtapArrowRecords::Metrics(records) = batch
        .take_payload()
        .try_into_otap(&CodecService::new().unwrap())
        .unwrap()
    else {
        panic!("expected native metrics")
    };
    assert_eq!(
        counts_at(records, end),
        BTreeMap::from([(("127.0.0.1".into(), vec![]), expected)])
    );
}

/// Scenario: Two datagrams arrive on either side of the timer's arming, the second exactly at the boundary, and a drain begins with another cell open.
/// Guarantees: The idle timer emits the complete seven, drain waits for the next natural end and sends only captured inputs before notifying the runtime.
#[tokio::test(start_paused = true)]
async fn flushes_on_idle_and_drains_at_natural_boundaries() {
    let (mut h, run) = harness();
    let mut run = Box::pin(run);
    h.packets.try_send(b"requests:3|c").unwrap();
    assert!(futures::poll!(&mut run).is_pending());
    advance(Duration::from_millis(5)).await;
    h.packets.try_send(b"requests:4|c").unwrap();
    assert!(futures::poll!(&mut run).is_pending());
    assert!(h.output.is_empty());
    let first = tokio::select! {
        result = &mut run => panic!("receiver stopped early: {:?}", result.err()),
        batch = timeout(Duration::from_secs(1), h.output.recv()) => batch.unwrap().unwrap(),
    };
    check_cell(first, 2 * CELL_NS, 7);
    h.packets.try_send(b"requests:2|c").unwrap();
    assert!(futures::poll!(&mut run).is_pending());
    h.control
        .send(NodeControlMsg::DrainIngress {
            deadline: (Instant::now() + Duration::from_secs(20)).into_std(),
            reason: "stop ingress".into(),
        })
        .unwrap();
    h.packets.try_send(b"requests:100|c").unwrap();
    let state = timeout(Duration::from_secs(15), run)
        .await
        .unwrap()
        .unwrap();
    check_cell(h.output.try_recv().unwrap(), 3 * CELL_NS, 2);
    assert_eq!(
        (
            metric(&state, "lines.accepted"),
            metric(&state, "cells.sent"),
            metric(&state, "points.abandoned")
        ),
        (3, 2, 0)
    );
    assert!(matches!(
        h.runtime.recv().await,
        Ok(RuntimeControlMsg::ReceiverDrained { .. })
    ));
}

/// Scenario: A full downstream channel blocks the second closed cell when drain and a later shutdown deadline arrive.
/// Guarantees: The receiver stops reading, honors the earlier deadline, reports the blocked point, and never claims the second cell was sent.
#[tokio::test(start_paused = true)]
async fn drain_deadline_interrupts_a_blocked_handoff() {
    let (mut h, run) = harness();
    let mut run = Box::pin(run);
    h.packets.try_send(b"requests:7|c").unwrap();
    assert!(futures::poll!(&mut run).is_pending());
    advance(Duration::from_secs(1)).await;
    h.packets.try_send(b"requests:2|c").unwrap();
    assert!(futures::poll!(&mut run).is_pending());
    assert!(!h.output.is_empty());
    advance(Duration::from_secs(10)).await;
    assert!(futures::poll!(&mut run).is_pending());
    let stop = Instant::now() + Duration::from_secs(1);
    h.control
        .send(NodeControlMsg::DrainIngress {
            deadline: stop.into_std(),
            reason: "drain".into(),
        })
        .unwrap();
    h.control
        .send(NodeControlMsg::Shutdown {
            deadline: (stop + Duration::from_secs(30)).into_std(),
            reason: "shutdown".into(),
        })
        .unwrap();
    h.packets.try_send(b"requests:100|c").unwrap();
    let state = timeout(Duration::from_secs(2), run).await.unwrap().unwrap();
    assert_eq!(state.deadline(), stop.into_std());
    assert_eq!(
        (
            metric(&state, "lines.accepted"),
            metric(&state, "cells.sent"),
            metric(&state, "points.abandoned")
        ),
        (2, 1, 1)
    );
    check_cell(h.output.try_recv().unwrap(), 2 * CELL_NS, 7);
    assert!(h.output.is_empty());
    assert!(matches!(
        h.runtime.recv().await,
        Ok(RuntimeControlMsg::ReceiverDrained { .. })
    ));
}

/// Scenario: Shutdown expires before the active counter reaches its event-time boundary.
/// Guarantees: The point is reported as abandoned and no shortened delta interval reaches the output.
#[tokio::test(start_paused = true)]
async fn shutdown_never_shortens_an_interval() {
    let (h, run) = harness();
    let mut run = Box::pin(run);
    h.packets.try_send(b"requests:1|c").unwrap();
    assert!(futures::poll!(&mut run).is_pending());
    h.control
        .send(NodeControlMsg::Shutdown {
            deadline: Instant::now().into_std(),
            reason: "immediate".into(),
        })
        .unwrap();
    let state = run.await.unwrap();
    assert_eq!(metric(&state, "points.abandoned"), 1);
    assert!(h.output.is_empty());
}

/// Scenario: An operator selects a sniffed dialect or assigns a receiver instance two cores.
/// Guarantees: Configuration never selects a grammar from input or silently splits a sender's partial cell across cores.
#[test]
fn rejects_unknown_dialects_and_multiple_owners() {
    let config = serde_json::json!({"listening_addr":"127.0.0.1:8125","dialect":"auto"});
    assert!((STATSD_RECEIVER.validate_config)(&config).is_err());
    let (_, registry) = test_pipeline_ctx();
    let ctx = otel_arrow_dfe_engine::context::ControllerContext::new(registry)
        .pipeline_context_with("g".into(), "p".into(), 0, 2, 0);
    assert!(
        StatsdReceiver::new(
            &ctx,
            Config {
                listening_addr: "127.0.0.1:8125".parse().unwrap(),
                dialect: Dialect::Statsd
            }
        )
        .is_err()
    );
}
