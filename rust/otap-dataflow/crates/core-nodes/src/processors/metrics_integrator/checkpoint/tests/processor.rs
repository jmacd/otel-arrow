// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::processors::metrics_integrator::processor::with_clock;
use otel_arrow_dfe_channel::mpsc::Channel;
use otel_arrow_dfe_config::node::NodeUserConfig;
use otel_arrow_dfe_engine::Interests;
use otel_arrow_dfe_engine::config::ProcessorConfig;
use otel_arrow_dfe_engine::control::{
    NodeControlMsg, PipelineCompletionMsg, PipelineCompletionMsgReceiver,
    pipeline_completion_msg_channel,
};
use otel_arrow_dfe_engine::local::message::{LocalReceiver, LocalSender};
use otel_arrow_dfe_engine::local::processor::Processor;
use otel_arrow_dfe_engine::message::{Message, Receiver, Sender};
use otel_arrow_dfe_engine::node::{NodeWithPDataReceiver, NodeWithPDataSender};
use otel_arrow_dfe_engine::processor::ProcessorWrapper;
use otel_arrow_dfe_engine::testing::{
    processor::TestContext, test_node, test_pipeline_runtime_services,
};
use otel_arrow_dfe_otap::pdata::OtapPdata;
use otel_arrow_dfe_pdata::otap::OtapArrowRecords;
use otel_arrow_dfe_telemetry::reporter::MetricsReporter;
use std::cell::Cell;
use std::rc::Rc;

mod push;

fn input(batch: Metrics) -> Message<OtapPdata> {
    subscribed(OtapPdata::new(
        Default::default(),
        OtapArrowRecords::Metrics(batch).into(),
    ))
}

fn subscribed(data: OtapPdata) -> Message<OtapPdata> {
    Message::PData(data.test_subscribe_to(
        Interests::ACKS | Interests::NACKS | Interests::RETURN_DATA,
        Default::default(),
        11,
    ))
}

fn wakeup(ctx: &mut TestContext<OtapPdata>) -> Message<OtapPdata> {
    let deadline = ctx
        .next_local_control_deadline()
        .expect("one cutoff turn armed");
    Message::Control(
        ctx.take_due_local_control(deadline)
            .expect("scheduled cutoff"),
    )
}

async fn context(
    processor: impl Processor<OtapPdata> + 'static,
) -> (
    TestContext<OtapPdata>,
    PipelineCompletionMsgReceiver<OtapPdata>,
) {
    context_with_output(processor, None).await
}

async fn context_with_output(
    processor: impl Processor<OtapPdata> + 'static,
    output: Option<otel_arrow_dfe_channel::mpsc::Sender<OtapPdata>>,
) -> (
    TestContext<OtapPdata>,
    PipelineCompletionMsgReceiver<OtapPdata>,
) {
    let node = test_node("counter");
    let mut wrapper = ProcessorWrapper::local(
        processor,
        node.clone(),
        Arc::new(NodeUserConfig::new_processor_config("metrics_integrator")),
        &ProcessorConfig::new("counter"),
    );
    let (_tx, rx) = Channel::new(1);
    if let Some(tx) = output {
        wrapper
            .set_pdata_sender(
                node.clone(),
                "region".into(),
                Sender::Local(LocalSender::mpsc(tx)),
            )
            .unwrap();
    }
    wrapper
        .set_pdata_receiver(node, Receiver::Local(LocalReceiver::mpsc(rx)))
        .expect("install test input");
    let (_metrics_rx, reporter) = MetricsReporter::create_new_and_receiver(8);
    let mut ctx = TestContext::new(
        wrapper
            .prepare_runtime(
                reporter,
                Interests::empty(),
                test_pipeline_runtime_services(),
            )
            .await
            .expect("prepare counter runtime"),
    );
    let (completions, rx) = pipeline_completion_msg_channel(4);
    ctx.set_pipeline_completion_sender(completions);
    (ctx, rx)
}

/// Scenario: A rolling service processor wakes one nanosecond before and exactly at a two-minute boundary plus five minutes of allowed lateness.
/// Guarantees: The first wake leaves acceptance open; the second publishes and releases the epoch once. Restart recovers that same decision without an additional grace timer.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn service_processor_uses_one_lateness_allowance() {
    use crate::processors::metrics_integrator::{
        ServiceCounterPublisher, processor::with_service_clock,
    };
    let parent = tempfile::tempdir().unwrap();
    let config = config(parent.path());
    let mut journal = InputJournal::create(config.clone(), INCARNATION, CAP)
        .await
        .unwrap();
    let _ = journal
        .admit_with_inactivity(
            vec![LocalInput::Cutoff {
                boundary_unix_nano: MINUTE,
            }],
            MINUTE,
            NonZeroU64::new(MINUTE).unwrap(),
        )
        .await
        .unwrap();
    let mut writer = journal
        .into_rolling_service_publisher("calls", "1", MINUTE.try_into().unwrap())
        .await
        .unwrap();
    let reader = writer.bind_reader(std::num::NonZeroU16::MIN).unwrap();
    let utc = Rc::new(Cell::new(7 * MINUTE - 1));
    let now = utc.clone();
    let processor = with_service_clock(writer, Duration::from_nanos(5 * MINUTE), move || {
        UNIX_EPOCH + Duration::from_nanos(now.get())
    })
    .unwrap();
    let (mut ctx, _completions) = context(processor).await;
    let tick = wakeup(&mut ctx);
    ctx.process(tick).await.unwrap();
    assert!(reader.try_pin(None).unwrap().is_none());
    utc.set(7 * MINUTE);
    let tick = wakeup(&mut ctx);
    ctx.process(tick).await.unwrap();
    let cut = reader.try_pin(None).unwrap().unwrap();
    assert_eq!(
        cut.service_rows().schema_ref().metadata()["next_start_time_unix_nano"],
        (2 * MINUTE).to_string()
    );
    assert!(ctx.accept_pdata());
    assert!(ctx.next_local_control_deadline().is_none());
    drop(ctx);
    let writer = ServiceCounterPublisher::resume(config, INCARNATION, CAP, "calls", "1")
        .await
        .unwrap();
    assert_eq!(writer.reclaimed_through().unwrap(), Some(cut.commit()));
}

/// Scenario: The local processor receives malformed future input, an encoded counter batch, and then a confirmed capacity refusal while the writer advances two minutes.
/// Guarantees: Only the durable batch is ACKed, returned payloads are preserved, stale wakeups cannot publish, and a reserved cutoff reopens pdata admission.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn routes_durable_completions_and_keeps_idle_control_live() {
    use otel_arrow_dfe_pdata::{OtlpProtoBytes, testing::round_trip::decode_metrics};
    use prost::Message as _;
    let parent = tempfile::tempdir().unwrap();
    let config = config(parent.path());
    let mut counter = FirstCounter::create(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let reader = counter.bind_reader(std::num::NonZeroU16::MIN).unwrap();
    let budget = counter.journal.engine.budget().clone();
    let utc = Rc::new(Cell::new(MINUTE));
    let clock = utc.clone();
    let processor = with_clock(
        counter,
        Duration::from_nanos(1),
        move || UNIX_EPOCH + Duration::from_nanos(clock.get()),
        None,
    )
    .unwrap();
    let (mut ctx, mut rx) = context(processor).await;
    let initial = wakeup(&mut ctx);
    let Message::Control(NodeControlMsg::Wakeup {
        slot,
        when,
        revision,
    }) = initial
    else {
        panic!("expected startup wakeup")
    };
    ctx.process(Message::Control(NodeControlMsg::Wakeup {
        slot,
        when,
        revision,
    }))
    .await
    .unwrap();
    ctx.process(input(cells([120, 110, 110, 110], [-1, 3, 4, 11])))
        .await
        .unwrap();
    let PipelineCompletionMsg::DeliverNack { mut nack } = rx.try_recv().unwrap() else {
        panic!("malformed future point was not refused")
    };
    assert!(nack.permanent);
    assert_eq!(nack.refused.num_items(), 4);
    let bytes = bytes::Bytes::from(decode_metrics(fixture().into()).encode_to_vec());
    let encoded = OtlpProtoBytes::ExportMetricsRequest(bytes.clone());
    ctx.process(subscribed(OtapPdata::new(
        Default::default(),
        encoded.into(),
    )))
    .await
    .unwrap();
    let PipelineCompletionMsg::DeliverAck { ack } = rx.try_recv().unwrap() else {
        panic!("missing durable ACK")
    };
    assert_eq!(
        ack.accepted
            .payload_ref()
            .clone()
            .into_encoded_bytes()
            .unwrap(),
        bytes
    );
    assert!(reader.try_pin(None).unwrap().is_none());
    utc.set(2 * MINUTE + 1);
    ctx.process(Message::Control(NodeControlMsg::Wakeup {
        slot,
        when,
        revision,
    }))
    .await
    .unwrap();
    assert!(reader.try_pin(None).unwrap().is_none());
    let tick = wakeup(&mut ctx);
    ctx.process(tick).await.unwrap();
    assert_eq!(
        reader
            .try_pin(None)
            .unwrap()
            .unwrap()
            .commit()
            .sequence
            .get(),
        1
    );

    let padding = budget.soft_cap() - budget.used();
    budget.add(padding);
    ctx.process(input(fixture())).await.unwrap();
    let PipelineCompletionMsg::DeliverNack { mut nack } = rx.try_recv().unwrap() else {
        panic!("capacity refusal was not a NACK")
    };
    assert!(!nack.permanent);
    assert_eq!(nack.refused.num_items(), 4);
    assert!(!ctx.accept_pdata());
    budget.remove(padding);
    utc.set(3 * MINUTE + 1);
    let tick = wakeup(&mut ctx);
    ctx.process(tick).await.unwrap();
    assert!(ctx.accept_pdata());
    drop(ctx);
    let resumed = FirstCounter::resume(config, INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let head = resumed.checkpoint().unwrap().unwrap();
    assert_eq!(
        head.processed_through.0.get(),
        3,
        "one accepted input and two cutoffs"
    );
    assert_eq!(
        head.point("api", CounterTemporality::Cumulative)
            .unwrap()
            .value,
        9
    );
}

/// Scenario: WAL admission succeeds but subsequent rotation fails before the processor receives its receipt.
/// Guarantees: The processor exits without either completion, and reopening seals the admitted input once without a resend.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn ambiguous_admission_emits_no_completion() {
    let parent = tempfile::tempdir().unwrap();
    let mut config = config(parent.path());
    config.wal.rotation_target_bytes = NonZeroU64::MIN;
    let counter = FirstCounter::create(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let (mut ctx, mut rx) = context(counter.into_processor(Duration::ZERO).unwrap()).await;
    let conflict = config.data_dir.join("wal").join("quiver.wal.1");
    fs::create_dir(&conflict).unwrap();
    let error = ctx.process(input(fixture())).await.unwrap_err();
    assert!(
        error.to_string().contains("uncertain input admission"),
        "{error}"
    );
    assert!(rx.try_recv().is_err());
    drop(ctx);
    fs::remove_dir(conflict).unwrap();
    let mut resumed = FirstCounter::resume(config, INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let head = resumed.on_wakeup(2 * MINUTE).await.unwrap().unwrap();
    assert_eq!(
        (head.processed_through.0.get(), head.by_service["api"]),
        (2, 7)
    );
}
