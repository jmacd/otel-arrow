// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;

pub(super) async fn rolling(
    start: u64,
    age: u64,
) -> (tempfile::TempDir, QuiverConfig, ServiceCounterPublisher) {
    let dir = tempfile::tempdir().unwrap();
    let config = QuiverConfig::builder()
        .data_dir(dir.path().join("input"))
        .build()
        .unwrap();
    let mut journal = InputJournal::create(config.clone(), INC, CAP)
        .await
        .unwrap();
    let _ = admit(&mut journal, 100, vec![cutoff(start)]).await;
    let writer = journal
        .into_rolling_service_publisher("calls", "1", age.try_into().unwrap())
        .await
        .unwrap();
    (dir, config, writer)
}

/// Scenario: B goes silent while A reaches 103. Several cutoffs, including two epoch handoffs, are durably admitted before publication; staging fails on the first handoff and the writer reopens on both sides of it.
/// Guarantees: The old uncertain 123 remains intact; each recorded handoff affects only subsequent windows. A continuing from 103 to 105 adds just two, and the same openings survive history eviction and restart.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn queued_rollovers_survive_interrupted_publication() {
    let (_dir, config, mut writer) = rolling(10, 20).await;
    let _ = writer
        .admit(
            vec![
                known("api", "a", 20, Integer(100)),
                known("api", "b", 20, Integer(20)),
            ],
            101,
        )
        .await
        .unwrap();
    let _ = writer
        .admit(vec![known("api", "a", 29, Integer(103))], 108)
        .await
        .unwrap();
    let _ = writer.admit(vec![cutoff(29)], 111).await.unwrap();
    let first = writer.publish_next().await.unwrap().unwrap();
    assert!(!first.opens_next_epoch);
    let original = first.commit;
    let total = result(Some(Integer(123)), true, 0);
    assert_eq!(first.window.services["api"], total);
    let reader = writer.bind_reader(std::num::NonZeroU16::MIN).unwrap();
    let lease = reader.try_pin(Some(original)).unwrap().unwrap();
    // A definite admission failure must not consume the handoff decision.
    assert!(writer.admit(vec![cutoff(30)], 110).await.is_err());
    let admitted = writer
        .admit(
            vec![
                known("api", "a", 30, Integer(103)),
                cutoff(30),
                known("api", "a", 40, Integer(105)),
                cutoff(40),
                known("api", "a", 55, Integer(106)),
                cutoff(55),
                known("api", "a", 60, Integer(109)),
                cutoff(60),
            ],
            112,
        )
        .await
        .unwrap();
    let handoff = admitted.start().next().unwrap();
    let stage = config.data_dir.join("metrics_checkpoints").join("head.tmp");
    fs::create_dir(&stage).unwrap();
    assert!(writer.publish_next().await.is_err());
    assert!(matches!(
        reader.try_pin(None),
        Err(JournalError::PublicationUnresolved)
    ));
    assert!(
        !lease
            .service_rows()
            .schema_ref()
            .metadata()
            .contains_key("next_start_time_unix_nano")
    );
    drop(writer);
    fs::remove_dir(&stage).unwrap();
    let mut writer = ServiceCounterPublisher::resume(config.clone(), INC, CAP, "calls", "1")
        .await
        .unwrap();
    assert_eq!(writer.snapshot(None).unwrap().unwrap().commit, original);
    let rolled = writer.publish_next().await.unwrap().unwrap();
    let old = rolled.commit;
    assert!(rolled.opens_next_epoch);
    assert_eq!(rolled.window.closing_cut, handoff);
    assert_eq!(rolled.window.services["api"], total);
    assert_eq!(
        rolled.service_rows().schema_ref().metadata()["start_time_unix_nano"],
        "10"
    );
    assert_eq!(
        rolled.service_rows().schema_ref().metadata()["next_start_time_unix_nano"],
        "30"
    );
    drop(writer);
    let mut writer = ServiceCounterPublisher::resume(config.clone(), INC, CAP, "calls", "1")
        .await
        .unwrap();
    assert_eq!(writer.snapshot(None).unwrap().unwrap().commit, old);
    let next = writer.publish_next().await.unwrap().unwrap();
    assert_eq!(
        (
            next.window.opening_cut,
            next.window.start_unix_nano,
            next.window.end_unix_nano
        ),
        (handoff, 30, 40)
    );
    assert_eq!(
        next.window.services["api"],
        result(Some(Integer(2)), true, 0)
    );
    assert!(!next.opens_next_epoch);
    assert_eq!(
        writer.snapshot(Some(old)).unwrap().unwrap().window.services["api"],
        total
    );
    let second = writer.publish_next().await.unwrap().unwrap();
    assert!(second.opens_next_epoch);
    assert_eq!(
        (second.window.start_unix_nano, second.window.end_unix_nano),
        (30, 55)
    );
    assert_eq!(
        second.window.services["api"],
        result(Some(Integer(3)), true, 0)
    );
    let second_handoff = second.window.closing_cut;
    let last = writer.publish_next().await.unwrap().unwrap();
    assert_eq!(
        last.window.services["api"],
        result(Some(Integer(3)), true, 0)
    );
    assert_eq!(
        (last.window.opening_cut, last.window.start_unix_nano),
        (second_handoff, 55)
    );
    assert_eq!(last.commit.sequence.get(), 5);
    drop(writer);
    let mut writer = ServiceCounterPublisher::resume(config, INC, CAP, "calls", "1")
        .await
        .unwrap();
    assert_eq!(
        writer.snapshot(None).unwrap().unwrap().window.opening_cut,
        second_handoff
    );
    assert!(writer.publish_next().await.unwrap().is_none());
    let _ = writer
        .admit(vec![known("api", "b", 65, Integer(24)), cutoff(65)], 113)
        .await
        .unwrap();
    let returned = writer.publish_next().await.unwrap().unwrap();
    // B's known +4 spans the new opening. Strict mode cannot place it after 55.
    assert_eq!(
        returned.window.services["api"],
        result(Some(Integer(3)), true, 1)
    );
}

/// Scenario: A quiet contributor's timeout has already been checked before the epoch age is due.
/// Guarantees: A nonempty old epoch schedules its handoff without another measurement, never rolls early, and does not manufacture successive empty epochs after rollover.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn idle_nonempty_epoch_gets_one_age_deadline() {
    use crate::processors::metrics_integrator::counter_pane::MINUTE;
    use otel_arrow_dfe_engine::state_dir::StateDirectory;
    use std::{os::unix::fs::PermissionsExt, time::Duration};
    let parent = tempfile::tempdir_in(
        std::env::var_os("OTAP_STATE_DIR_TEST_PARENT")
            .or_else(|| std::env::var_os("HOME"))
            .unwrap(),
    )
    .unwrap();
    fs::set_permissions(parent.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let root = StateDirectory::provision(&parent.path().join("state")).unwrap();
    let mut spec = StrictServiceConfig {
        name: "calls".into(),
        unit: "1".into(),
        inactivity_timeout: Duration::from_nanos(10),
        max_output_epoch_age: Some(Duration::from_nanos(3 * MINUTE)),
    };
    let mut writer = spec
        .provision_in(&root, "services", INC, CAP, MINUTE, 100)
        .await
        .unwrap();
    let _ = writer
        .admit(
            vec![series_batch(
                "api",
                "a",
                "/",
                Some(MINUTE as i64),
                2 * MINUTE as i64,
                Integer(11),
                0,
            )],
            101,
        )
        .await
        .unwrap();
    let _ = writer.admit(vec![cutoff(2 * MINUTE)], 111).await.unwrap();
    let _ = writer.publish_next().await.unwrap().unwrap();
    drop(writer);
    let age = spec.max_output_epoch_age.take();
    assert!(
        spec.resume_in(&root, "services", INC, CAP, MINUTE)
            .await
            .is_err()
    );
    spec.max_output_epoch_age = age;
    let mut writer = spec
        .resume_in(&root, "services", INC, CAP, MINUTE)
        .await
        .unwrap();
    assert_eq!(
        writer.wakeup_delay(2 * MINUTE, false).unwrap(),
        Some(Duration::from_nanos(2 * MINUTE))
    );
    assert!(
        !writer
            .on_wakeup(3 * MINUTE, 3 * MINUTE, false)
            .await
            .unwrap()
    );
    // A missed wake chooses the first actual cutoff, not a fictional seal at minute four.
    assert!(
        writer
            .on_wakeup(5 * MINUTE, 5 * MINUTE, false)
            .await
            .unwrap()
    );
    let head = writer.snapshot(None).unwrap().unwrap();
    assert_eq!(head.window.end_unix_nano, 5 * MINUTE);
    assert!(head.opens_next_epoch);
    assert_eq!(writer.reclaimed_through().unwrap(), Some(head.commit));
    assert_eq!(writer.wakeup_delay(6 * MINUTE, false).unwrap(), None);
    assert!(
        !writer
            .on_wakeup(10 * MINUTE, 10 * MINUTE, false)
            .await
            .unwrap()
    );
}

/// Scenario: A raw writer appends a structurally valid but unmarked cutoff at the configured handoff boundary.
/// Guarantees: Recovery refuses the inconsistent WAL decision instead of guessing an output start or cleaning staging.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn missing_durable_rollover_is_not_inferred_on_reopen() {
    let (_dir, config, writer) = rolling(10, 20).await;
    drop(writer);
    let mut raw = InputJournal::resume(config.clone(), INC, CAP)
        .await
        .unwrap();
    let _ = admit(&mut raw, 110, vec![cutoff(30)]).await;
    drop(raw);
    let stage = config.data_dir.join("metrics_checkpoints").join("head.tmp");
    fs::write(&stage, b"preserve until validated").unwrap();
    assert!(matches!(
        ServiceCounterPublisher::resume(config, INC, CAP, "calls", "1").await,
        Err(JournalError::Invalid(
            "raw rollover decision does not match the provisioned policy"
        ))
    ));
    assert_eq!(fs::read(stage).unwrap(), b"preserve until validated");
}
