// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::receivers::statsd_receiver::{CounterIngress, Dialect};
use otel_arrow_dfe_engine::control::{AckMsg, NackMsg};
use otel_arrow_dfe_otap::testing::{next_ack, next_nack};
use std::num::NonZeroU16;

const EPOCH: u64 = 5 * MINUTE;

mod lifecycle;
#[cfg(feature = "otap")]
mod link;

async fn seed(config: QuiverConfig, writer: &str, packet: &[u8]) -> FirstCounter {
    let mut counter = FirstCounter::create(config, INCARNATION, CAP, EPOCH)
        .await
        .unwrap();
    counter.set_spatial_id(writer).unwrap();
    let mut ingress = CounterIngress::new(Dialect::DogStatsdV11);
    assert_eq!(
        ingress
            .observe(std::net::Ipv4Addr::LOCALHOST.into(), EPOCH + 1, packet)
            .unwrap()
            .accepted,
        1
    );
    let data = ingress.flush_next(EPOCH + MINUTE).unwrap().unwrap();
    let _ = counter
        .admit(vec![LocalInput::Metrics(data)])
        .await
        .unwrap();
    counter
}

async fn start(
    mut counter: FirstCounter,
    utc: &Rc<Cell<u64>>,
) -> (
    TestContext<OtapPdata>,
    otel_arrow_dfe_channel::mpsc::Receiver<OtapPdata>,
    CounterReader,
) {
    counter.configure_push(Some("region")).await.unwrap();
    let reader = counter.bind_reader(NonZeroU16::MIN).unwrap();
    let clock = utc.clone();
    let push =
        serde_json::from_value(serde_json::json!({"output":"region","ack_timeout_ms":u32::MAX}))
            .unwrap();
    let p = with_clock(
        counter,
        Duration::ZERO,
        move || UNIX_EPOCH + Duration::from_nanos(clock.get()),
        Some(push),
    )
    .unwrap();
    let (tx, rx) = Channel::new(1);
    let (ctx, _) = context_with_output(p, Some(tx)).await;
    (ctx, rx, reader)
}

async fn tick(ctx: &mut TestContext<OtapPdata>) -> Result<(), otel_arrow_dfe_engine::error::Error> {
    let wake = wakeup(ctx);
    ctx.process(wake).await
}

// Model the ordinary exporter/receiver receipt: only metric points cross the
// link, and its status is available only after regional durable admission.
async fn deliver(
    region: &mut TestContext<OtapPdata>,
    responses: &mut PipelineCompletionMsgReceiver<OtapPdata>,
    sent: OtapPdata,
) -> AckMsg<OtapPdata> {
    region
        .process(subscribed(sent.clone_without_context()))
        .await
        .unwrap();
    assert!(matches!(
        responses.try_recv(),
        Ok(PipelineCompletionMsg::DeliverAck { .. })
    ));
    next_ack(AckMsg::new(sent))
        .expect("edge subscribed to completion")
        .1
}

/// Scenario: West loses its ACK after regional admission, fills both retained slots, restarts and retries; east is independently accepted.
/// Guarantees: The edge resumes the same delta without waiting for input or a GET, ignores a stale attempt ACK, skips empty minutes locally and preserves the regional twelve.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn pushes_only_sealed_points_and_resumes_after_lost_ack() {
    let parent = tempfile::tempdir().unwrap();
    let store = |name| {
        QuiverConfig::builder()
            .data_dir(parent.path().join(name))
            .build()
            .unwrap()
    };
    let west_cfg = store("west");
    let utc = Rc::new(Cell::new(EPOCH + MINUTE));
    let west = seed(west_cfg.clone(), "west", b"requests:3:4|c|#service:api").await;
    let (mut edge, output, pull) = start(west, &utc).await;
    let mut region = CounterRule::RegionalRequestsByService
        .create(store("regional"), 1, CAP, EPOCH)
        .await
        .unwrap();
    let regional_reader = region.bind_reader(NonZeroU16::MIN).unwrap();
    let (mut region, mut replies) = context(
        with_clock(
            region,
            Duration::ZERO,
            || UNIX_EPOCH + Duration::from_nanos(EPOCH + 5 * MINUTE),
            None,
        )
        .unwrap(),
    )
    .await;
    tick(&mut edge).await.unwrap();
    let sent = output.try_recv().unwrap();
    let _lost = deliver(&mut region, &mut replies, sent).await;
    utc.set(EPOCH + 2 * MINUTE);
    tick(&mut edge).await.unwrap();
    assert!(!edge.accept_pdata());
    assert_eq!(
        pull.try_pin(None).unwrap().unwrap().commit().sequence.get(),
        2
    );
    assert!(output.try_recv().is_err());
    drop(edge);
    let mut west = FirstCounter::resume(west_cfg.clone(), INCARNATION, CAP, EPOCH)
        .await
        .unwrap();
    assert!(west.configure_push(None).await.is_err());
    assert!(west.configure_push(Some("other")).await.is_err());
    assert_eq!(west.push_next().unwrap(), Some(NonZeroU64::MIN));
    let (mut edge, output, _) = start(west, &utc).await;
    tick(&mut edge).await.unwrap();
    let sent = output.try_recv().unwrap();
    let stale = next_ack(AckMsg::new(sent.clone())).unwrap().1;
    let nack = next_nack(NackMsg::new("temporary", sent)).unwrap().1;
    edge.process(Message::Control(NodeControlMsg::Nack(nack)))
        .await
        .unwrap();
    assert!(output.try_recv().is_err());
    tick(&mut edge).await.unwrap();
    let sent = output.try_recv().unwrap();
    edge.process(Message::Control(NodeControlMsg::Ack(stale)))
        .await
        .unwrap();
    assert!(
        !edge.accept_pdata(),
        "stale attempt did not acknowledge the retry"
    );
    let ack = deliver(&mut region, &mut replies, sent).await;
    edge.process(Message::Control(NodeControlMsg::Ack(ack)))
        .await
        .unwrap();
    assert!(edge.accept_pdata());
    tick(&mut edge).await.unwrap();
    assert!(
        output.try_recv().is_err(),
        "an empty delta has no wire message"
    );
    drop(edge);
    let west = FirstCounter::resume(west_cfg, INCARNATION, CAP, EPOCH)
        .await
        .unwrap();
    assert!(
        west.push_next().unwrap().is_none(),
        "both cursor updates were durable"
    );

    utc.set(EPOCH + MINUTE);
    let east = seed(store("east"), "east", b"requests:5|c|#service:api").await;
    let (mut edge, output, _) = start(east, &utc).await;
    tick(&mut edge).await.unwrap();
    let ack = deliver(&mut region, &mut replies, output.try_recv().unwrap()).await;
    edge.process(Message::Control(NodeControlMsg::Ack(ack)))
        .await
        .unwrap();
    tick(&mut region).await.unwrap();
    let cut = regional_reader.try_pin(None).unwrap().unwrap();
    let snapshot = cut.snapshot(CounterTemporality::Delta).unwrap();
    let body = otel_arrow_dfe_pdata::testing::round_trip::decode_metrics(snapshot.metrics.into());
    use otel_arrow_dfe_pdata::proto::opentelemetry::metrics::v1::{metric, number_data_point};
    let Some(metric::Data::Sum(sum)) = &body.resource_metrics[0].scope_metrics[0].metrics[0].data
    else {
        panic!("expected a sum")
    };
    let [p] = sum.data_points.as_slice() else {
        panic!("expected one service")
    };
    assert_eq!(
        (p.start_time_unix_nano, p.time_unix_nano, p.value),
        (
            EPOCH,
            EPOCH + 5 * MINUTE,
            Some(number_data_point::Value::AsInt(12))
        )
    );
}

/// Scenario: A reader is first enabled after history expiry, or its pending send times out without a completion.
/// Guarantees: Registration reports the missing position; an ACK timeout cannot silently move the durable cursor or start concurrent attempts.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn gaps_and_uncertain_delivery_do_not_advance_the_cursor() {
    let parent = tempfile::tempdir().unwrap();
    let cfg = config(parent.path());
    let mut writer = seed(cfg.clone(), "west", b"requests:7|c|#service:api").await;
    for i in 1..=3 {
        let _ = writer.on_wakeup(EPOCH + i * MINUTE).await.unwrap().unwrap();
    }
    assert!(matches!(
        writer.configure_push(Some("region")).await,
        Err(JournalError::HistoryExpired {
            requested: 1,
            earliest: 2
        })
    ));
    drop(writer);

    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    let writer = seed(cfg.clone(), "west", b"requests:7|c|#service:api").await;
    let clock = Rc::new(Cell::new(EPOCH + 2 * MINUTE));
    let (mut ctx, rx, _) = start(writer, &clock).await;
    tick(&mut ctx).await.unwrap();
    let _waiting = rx.try_recv().unwrap();
    tick(&mut ctx).await.unwrap(); // Two unread windows; only the ACK deadline remains armed.
    assert!(
        tick(&mut ctx)
            .await
            .unwrap_err()
            .to_string()
            .contains("timed out")
    );
    drop(ctx);
    let writer = FirstCounter::resume(cfg, INCARNATION, CAP, EPOCH)
        .await
        .unwrap();
    assert_eq!(writer.push_next().unwrap(), Some(NonZeroU64::MIN));
}

/// Scenario: The output queue is full on the first attempt, then a confirmed downstream ACK cannot replace the cursor's staged head.
/// Guarantees: Capacity alone never counts as delivery; failed cursor persistence fences the writer and reopening retries the original point.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn full_output_and_failed_cursor_write_preserve_the_pending_delta() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    let mut counter = seed(cfg.clone(), "west", b"requests:7|c|#service:api").await;
    counter.configure_push(Some("region")).await.unwrap();
    let reader = counter.bind_reader(NonZeroU16::MIN).unwrap();
    let p = with_clock(
        counter,
        Duration::ZERO,
        || UNIX_EPOCH + Duration::from_nanos(EPOCH + MINUTE),
        Some(serde_json::from_value(serde_json::json!({"output":"region"})).unwrap()),
    )
    .unwrap();
    let (tx, rx) = Channel::new(1);
    tx.send(OtapPdata::new_default(
        OtapArrowRecords::Metrics(Metrics::default()).into(),
    ))
    .unwrap();
    let (mut ctx, _) = context_with_output(p, Some(tx)).await;
    tick(&mut ctx).await.unwrap();
    assert!(rx.try_recv().unwrap().is_empty());
    tick(&mut ctx).await.unwrap();
    let (_, ack) = next_ack(AckMsg::new(rx.try_recv().unwrap())).unwrap();
    let pin = reader.try_pin(None).unwrap().unwrap();
    let staging = cfg.data_dir.join(DIRECTORY).join(STAGING);
    fs::create_dir(&staging).unwrap();
    assert!(
        ctx.process(Message::Control(NodeControlMsg::Ack(ack)))
            .await
            .is_err()
    );
    assert!(pin.intermediate_snapshot(CounterTemporality::Delta).is_ok());
    assert!(matches!(
        reader.try_pin(None),
        Err(JournalError::PublicationUnresolved)
    ));
    drop(ctx);
    fs::remove_dir(staging).unwrap();
    let writer = FirstCounter::resume(cfg, INCARNATION, CAP, EPOCH)
        .await
        .unwrap();
    assert_eq!(writer.push_next().unwrap(), Some(NonZeroU64::MIN));
}
