// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use PushReaderEdit::{AbandonUnread, RegisterAfter, ResyncThrough, Retire};

fn cut(sequence: u64) -> CounterCommit {
    CounterCommit {
        incarnation: INCARNATION,
        sequence: sequence.try_into().unwrap(),
    }
}

fn guard(writer: &FirstCounter) -> PushReaderGuard {
    writer.push_reader_status().unwrap().guard
}

/// Scenario: A mature edge registers after a retained cut, agrees on a later baseline with its destination, then retires caught up.
/// Guarantees: Only a retained cut of this incarnation can advance the named reader; stale edits fail, and independent snapshots survive every edit and reopen.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn registers_and_resyncs_at_verified_cuts() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    let mut writer = seed(cfg.clone(), "west", b"requests:7|c|#service:api").await;
    let genesis = guard(&writer);
    for i in 1..=3 {
        let _ = writer.on_wakeup(EPOCH + i * MINUTE).await.unwrap().unwrap();
    }
    let blank = guard(&writer);
    let register = RegisterAfter(Some(cut(2)));
    assert!(
        writer
            .edit_push_reader("region", genesis, register)
            .await
            .is_err()
    );
    for bad in [
        None,
        Some(cut(1)),
        Some(cut(4)),
        Some(CounterCommit {
            incarnation: 9,
            ..cut(2)
        }),
    ] {
        assert!(
            writer
                .edit_push_reader("region", blank, RegisterAfter(bad))
                .await
                .is_err()
        );
    }
    assert_eq!(guard(&writer), blank);
    let reader = writer.bind_reader(NonZeroU16::MIN).unwrap();
    let pin = reader.try_pin(Some(cut(3))).unwrap().unwrap();
    let before = pin
        .snapshot(CounterTemporality::Cumulative)
        .unwrap()
        .metrics;
    writer
        .edit_push_reader("region", blank, register)
        .await
        .unwrap();
    let g = guard(&writer);
    assert_eq!(
        (g.through, writer.push_next().unwrap()),
        (2, Some(cut(3).sequence))
    );
    for (name, action) in [
        ("other", ResyncThrough(cut(3))),
        ("region", RegisterAfter(Some(cut(3)))),
        ("region", Retire),
        ("region", ResyncThrough(cut(2))),
    ] {
        assert!(writer.edit_push_reader(name, g, action).await.is_err());
    }
    writer
        .edit_push_reader("region", g, ResyncThrough(cut(3)))
        .await
        .unwrap();
    assert_eq!(
        pin.snapshot(CounterTemporality::Cumulative)
            .unwrap()
            .metrics,
        before
    );
    drop(pin);
    drop(writer);
    let mut writer = FirstCounter::resume(cfg.clone(), INCARNATION, CAP, EPOCH)
        .await
        .unwrap();
    let status = writer.push_reader_status().unwrap();
    assert_eq!(
        (status.baseline, status.guard.through, status.retired_at),
        (3, 3, None)
    );
    assert!(
        writer
            .edit_push_reader("region", g, AbandonUnread)
            .await
            .is_err()
    );
    writer
        .edit_push_reader("region", guard(&writer), Retire)
        .await
        .unwrap();
    drop(writer);
    let mut writer = FirstCounter::resume(cfg, INCARNATION, CAP, EPOCH)
        .await
        .unwrap();
    writer.configure_push(None).await.unwrap();
    assert!(writer.configure_push(Some("region")).await.is_err());
    assert_eq!(
        writer
            .snapshot(Some(cut(3)), CounterTemporality::Cumulative)
            .unwrap()
            .unwrap()
            .metrics,
        before
    );
    for i in 4..=6 {
        let _ = writer.on_wakeup(EPOCH + i * MINUTE).await.unwrap().unwrap();
    }
    let status = writer.push_reader_status().unwrap();
    assert_eq!(
        (status.retired_at, status.guard.through, status.guard.head),
        (Some(3), 3, 6)
    );
    writer
        .edit_push_reader("new-region", guard(&writer), RegisterAfter(Some(cut(5))))
        .await
        .unwrap();
    writer.configure_push(Some("new-region")).await.unwrap();
    assert_eq!(writer.push_next().unwrap(), Some(cut(6).sequence));
}

/// Scenario: A stopped edge abandons two unread windows and explicitly reuses the same output name, commit and attempt number.
/// Guarantees: Retirement releases backpressure without acknowledging a window; neither a stale guard nor the previous registration's ACK can consume the replacement's delta.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn reused_name_rejects_old_ack_and_guard() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    let writer = seed(cfg.clone(), "west", b"requests:7|c|#service:api").await;
    let clock = Rc::new(Cell::new(EPOCH + 2 * MINUTE));
    let (mut edge, output, _) = start(writer, &clock).await;
    tick(&mut edge).await.unwrap();
    let old = next_ack(AckMsg::new(output.try_recv().unwrap())).unwrap().1;
    tick(&mut edge).await.unwrap();
    assert!(!edge.accept_pdata());
    drop(edge);
    let mut writer = FirstCounter::resume(cfg.clone(), INCARNATION, CAP, EPOCH)
        .await
        .unwrap();
    let g = guard(&writer);
    assert_eq!((g.through, g.head), (0, 2));
    assert!(writer.edit_push_reader("region", g, Retire).await.is_err());
    writer
        .edit_push_reader("region", g, AbandonUnread)
        .await
        .unwrap();
    drop(writer);
    let mut writer = FirstCounter::resume(cfg.clone(), INCARNATION, CAP, EPOCH)
        .await
        .unwrap();
    let retired = writer.push_reader_status().unwrap();
    assert_eq!((retired.guard.through, retired.retired_at), (0, Some(2)));
    assert!(!writer.push_at_limit());
    assert!(writer.push_next().unwrap().is_none());
    writer
        .edit_push_reader("region", guard(&writer), RegisterAfter(None))
        .await
        .unwrap();
    assert!(
        writer
            .edit_push_reader("region", g, AbandonUnread)
            .await
            .is_err()
    );
    let (mut edge, output, _) = start(writer, &clock).await;
    tick(&mut edge).await.unwrap();
    let new = next_ack(AckMsg::new(output.try_recv().unwrap())).unwrap().1;
    edge.process(Message::Control(NodeControlMsg::Ack(old)))
        .await
        .unwrap();
    assert!(!edge.accept_pdata());
    edge.process(Message::Control(NodeControlMsg::Ack(new)))
        .await
        .unwrap();
    assert!(edge.accept_pdata());
    drop(edge);
    let writer = FirstCounter::resume(cfg, INCARNATION, CAP, EPOCH)
        .await
        .unwrap();
    assert_eq!(guard(&writer).through, 1);
}
