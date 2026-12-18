// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::processors::metrics_integrator::counter_pane::MINUTE;
use std::num::NonZeroU16;

const B: u64 = 2 * MINUTE;
const LATE: u64 = 5;

fn reading(instance: &str, end: u64, n: i64) -> LocalInput {
    series_batch(
        "api",
        instance,
        "/",
        Some(MINUTE as i64),
        end as i64,
        Integer(n),
        0,
    )
}

/// Scenario: The encoded identities of 256 active writers exceed the private seed budget at the first automatic rollover. They all expire by the next one.
/// Guarantees: The first cut still publishes and closes acceptance across restart while keeping raw history. The next smaller seed permits release without operator intervention.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn oversized_seed_keeps_raw_history_until_a_later_rollover() {
    let (_dir, config, mut writer) = rollover::rolling(MINUTE, MINUTE).await;
    // Each of these valid UTF-8 characters needs six bytes of JSON escaping.
    let long = "\u{0001}".repeat(124);
    for base in (0..256).step_by(32) {
        let group = (base..base + 32)
            .map(|i| {
                series_batch(
                    &long,
                    &format!("{long}{i}"),
                    &long,
                    Some(MINUTE as i64),
                    B as i64,
                    Integer(1),
                    0,
                )
            })
            .collect();
        let _ = writer.admit(group, B).await.unwrap();
    }
    assert!(writer.on_wakeup(B, B + LATE, false).await.unwrap());
    assert_eq!(writer.reclaimed_through().unwrap(), None);
    assert_eq!(
        writer.snapshot(None).unwrap().unwrap().window.services[&long].value,
        Some(Integer(256))
    );
    drop(writer);
    let mut writer = ServiceCounterPublisher::resume(config, INC, CAP, "calls", "1")
        .await
        .unwrap();
    assert!(matches!(
        writer
            .admit(
                vec![series_batch(
                    &long,
                    &format!("{long}0"),
                    &long,
                    Some(MINUTE as i64),
                    B as i64,
                    Integer(1),
                    0
                )],
                B + 6
            )
            .await,
        Err(JournalError::RejectedServiceInput(_))
    ));
    assert!(
        writer
            .on_wakeup(B + MINUTE, B + MINUTE + LATE, false)
            .await
            .unwrap()
    );
    assert_eq!(
        writer.reclaimed_through().unwrap().unwrap().sequence.get(),
        2
    );
}

/// Scenario: The old service has 256 contributors. A reading for the boundary arrives during the allowed lateness interval, along with a change belonging to the next epoch. All other writers time out.
/// Guarantees: A single timer cutoff closes acceptance, frees inactive slots, and preserves both the closing 358 and the future +2 through restart. Late retries are refused atomically without consuming ordinals.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn timer_closes_acceptance_and_keeps_future_changes() {
    let (_dir, config, mut writer) = rollover::rolling(MINUTE, MINUTE).await;
    for base in (0..256).step_by(32) {
        let group = (base..base + 32)
            .map(|n| reading(&n.to_string(), B - 10, if n == 0 { 100 } else { 1 }))
            .collect();
        let _ = writer.admit(group, B - 9).await.unwrap();
    }
    assert!(!writer.on_wakeup(B - 1, B + LATE - 1, false).await.unwrap());
    assert!(writer.snapshot(None).unwrap().is_none());
    let _ = writer
        .admit(
            vec![reading("0", B + 2, 105), reading("0", B, 103)],
            B + LATE - 1,
        )
        .await
        .unwrap();
    assert!(
        writer
            .admit(vec![reading("new", B + 3, 5)], B + LATE - 1)
            .await
            .is_err()
    );
    assert!(writer.on_wakeup(B, B + LATE, false).await.unwrap());
    let old = writer.snapshot(None).unwrap().unwrap();
    assert_eq!(
        old.window.services["api"],
        result(Some(Integer(358)), true, 0)
    );
    let token = old.commit;
    let closing = old.window.closing_cut;
    assert_eq!(writer.reclaimed_through().unwrap(), Some(token));
    let reader = writer.bind_reader(NonZeroU16::MIN).unwrap();
    let lease = reader.try_pin(Some(token)).unwrap().unwrap();
    drop(writer);

    let mut writer = ServiceCounterPublisher::resume(config, INC, CAP, "calls", "1")
        .await
        .unwrap();
    assert_eq!(writer.reclaimed_through().unwrap(), Some(token));
    assert!(matches!(
        writer
            .admit(
                vec![reading("0", B + 3, 106), reading("1", B, 1)],
                B + LATE + 1
            )
            .await,
        Err(JournalError::RejectedServiceInput(_))
    ));
    let new = series_batch(
        "api",
        "new",
        "/",
        Some(B as i64),
        (B + 3) as i64,
        Integer(5),
        0,
    );
    let range = writer
        .admit(vec![new, cutoff(B + 3)], B + LATE + 2)
        .await
        .unwrap();
    assert_eq!(Some(*range.start()), closing.next());
    let head = writer.publish_next().await.unwrap().unwrap();
    assert_eq!(
        head.window.services["api"],
        result(Some(Integer(7)), false, 0)
    );
    assert_eq!(head.window.start_unix_nano, B);
    assert_eq!(
        writer
            .snapshot(Some(token))
            .unwrap()
            .unwrap()
            .service_rows(),
        lease.service_rows()
    );
}

/// Scenario: A timer records an automatic rollover and checkpoint staging fails. The process reopens with a clock before the original boundary.
/// Guarantees: No later data can pass the pending closure. One replay publishes the original cut and reclaims it without waiting a second lateness period or changing the decision.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn pending_final_rollover_survives_recovery_before_clock_catches_up() {
    let (_dir, config, mut writer) = rollover::rolling(MINUTE, MINUTE).await;
    let _ = writer.admit(vec![reading("a", B, 103)], B).await.unwrap();
    let stage = config.data_dir.join("metrics_checkpoints").join("head.tmp");
    fs::create_dir(&stage).unwrap();
    assert!(writer.on_wakeup(B, B + LATE, false).await.is_err());
    drop(writer);
    fs::remove_dir(stage).unwrap();
    let mut writer = ServiceCounterPublisher::resume(config.clone(), INC, CAP, "calls", "1")
        .await
        .unwrap();
    assert!(writer.finalizing());
    assert!(
        writer
            .admit(vec![reading("a", B + 1, 105)], B + LATE + 1)
            .await
            .is_err()
    );
    assert!(writer.on_wakeup(MINUTE, MINUTE, false).await.unwrap());
    let token = writer.snapshot(None).unwrap().unwrap().commit;
    assert_eq!(writer.reclaimed_through().unwrap(), Some(token));
    assert!(!writer.finalizing());
    drop(writer);
    let mut writer = ServiceCounterPublisher::resume(config, INC, CAP, "calls", "1")
        .await
        .unwrap();
    assert!(writer.publish_next().await.unwrap().is_none());
    let _ = writer
        .admit(vec![reading("a", B + 1, 105), cutoff(B + 1)], B + LATE + 1)
        .await
        .unwrap();
    assert_eq!(
        writer
            .publish_next()
            .await
            .unwrap()
            .unwrap()
            .window
            .services["api"],
        result(Some(Integer(2)), false, 0)
    );
}

/// Scenario: A missing-start writer reports after the boundary, times out during the grace period and returns after the publisher restarts.
/// Guarantees: Reclamation keeps the future reading and its open receipt gap. The returning change is counted once but remains uncertain without confirmation of the input epoch.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn timeout_of_an_early_reading_is_carried_across_the_handoff() {
    let (_dir, config, mut writer) = rollover::rolling(MINUTE, MINUTE).await;
    let _ = writer
        .admit(
            vec![
                batch("a", "/", B as i64, 900.0, 0),
                batch("a", "/", (B + 1) as i64, 903.0, 0),
            ],
            B + 1,
        )
        .await
        .unwrap();
    assert!(writer.on_wakeup(B, B + 11, false).await.unwrap());
    drop(writer);
    let mut writer = ServiceCounterPublisher::resume(config, INC, CAP, "calls", "1")
        .await
        .unwrap();
    let _ = writer
        .admit(
            vec![batch("a", "/", (B + 2) as i64, 907.0, 0), cutoff(B + 2)],
            B + 12,
        )
        .await
        .unwrap();
    let result_after_return = writer.publish_next().await.unwrap().unwrap();
    assert_eq!(
        result_after_return.window.services["api"],
        result(Some(Double(7.0)), true, 0)
    );
}

/// Scenario: A live writer sends a future no-value marker with a numeric placeholder during the lateness period. Another writer already reports a new epoch starting exactly at the boundary.
/// Guarantees: Neither the placeholder nor the old lifetime total leaks into the new epoch. After reopening, the absence affects coverage until confirmed same-epoch measurements bridge it.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn early_absence_and_new_epoch_survive_automatic_release() {
    let (_dir, config, mut writer) = rollover::rolling(MINUTE, MINUTE).await;
    let _ = writer
        .admit(
            vec![
                reading("a", B, 100),
                series_batch(
                    "api",
                    "a",
                    "/",
                    Some(MINUTE as i64),
                    (B + 1) as i64,
                    Integer(-1),
                    1,
                ),
                series_batch(
                    "api",
                    "b",
                    "/",
                    Some(B as i64),
                    (B + 2) as i64,
                    Integer(7),
                    0,
                ),
            ],
            B + 2,
        )
        .await
        .unwrap();
    assert!(writer.on_wakeup(B, B + LATE, false).await.unwrap());
    assert_eq!(
        writer.snapshot(None).unwrap().unwrap().window.services["api"],
        result(Some(Integer(100)), false, 0)
    );
    drop(writer);
    let mut writer = ServiceCounterPublisher::resume(config, INC, CAP, "calls", "1")
        .await
        .unwrap();
    let _ = writer.admit(vec![cutoff(B + 2)], B + 6).await.unwrap();
    assert_eq!(
        writer
            .publish_next()
            .await
            .unwrap()
            .unwrap()
            .window
            .services["api"],
        result(Some(Integer(7)), true, 0)
    );
    let _ = writer
        .admit(vec![reading("a", B + 3, 102), cutoff(B + 3)], B + 7)
        .await
        .unwrap();
    assert_eq!(
        writer
            .publish_next()
            .await
            .unwrap()
            .unwrap()
            .window
            .services["api"],
        result(Some(Integer(9)), false, 0)
    );
}
