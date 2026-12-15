// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::processors::metrics_integrator::epochs::MAX_INPUT_RECORDS;
use std::num::NonZeroU16;

/// Scenario: The new recovery head is durable but the bookmark cannot advance because its staging path is occupied.
/// Guarantees: The old pin protects the prefix and the public commit remains readable. Reopen reconciles the pin, releases the old segment and continues from the saved baseline exactly once.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn resume_reconciles_a_durable_seed_with_a_lagging_pin() {
    let (_dir, config, mut writer) = rollover::rolling(10, 20).await;
    let _ = writer
        .admit(vec![known("api", "a", 30, Integer(103)), cutoff(30)], 101)
        .await
        .unwrap();
    let token = writer.publish_next().await.unwrap().unwrap().commit;
    let old = config.data_dir.join("segments").join(format!(
        "{}.qseg",
        SegmentSeq::new(0).to_filename_component()
    ));
    let fault = config.data_dir.join("quiver.replay").join("bookmark.tmp");
    fs::create_dir(&fault).unwrap();
    assert!(matches!(
        writer.reclaim_through(token).await,
        Err(JournalError::PublishedRetention { sequence: 1, .. })
    ));
    assert!(old.exists());
    assert_eq!(writer.snapshot(None).unwrap().unwrap().commit, token);
    assert!(writer.admit(vec![cutoff(35)], 102).await.is_err());
    drop(writer);
    fs::remove_dir(fault).unwrap();
    let mut writer = ServiceCounterPublisher::resume(config, INC, CAP, "calls", "1")
        .await
        .unwrap();
    assert!(!old.exists());
    assert_eq!(writer.snapshot(None).unwrap().unwrap().commit, token);
    assert_eq!(writer.reclaimed_through().unwrap(), Some(token));
    let _ = writer
        .admit(vec![known("api", "a", 40, Integer(105)), cutoff(40)], 103)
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

/// Scenario: An unknown-start decrease establishes a new epoch, then the measurement proving the decrease is reclaimed and a delayed packet reports the original start.
/// Guarantees: The superseded packet cannot revive the old total; the succeeding change still uses the inferred epoch's valued baseline.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn inferred_epoch_survives_reclamation_of_the_pre_reset_reading() {
    let (_dir, config, mut writer) = rollover::rolling(10, 20).await;
    let _ = writer
        .admit(
            vec![
                known("api", "a", 20, Double(100.0)),
                batch("a", "/", 30, 2.0, 0),
                cutoff(30),
            ],
            101,
        )
        .await
        .unwrap();
    let token = writer.publish_next().await.unwrap().unwrap().commit;
    assert_eq!(writer.reclaim_through(token).await.unwrap(), 0);
    drop(writer);
    let mut writer = ServiceCounterPublisher::resume(config, INC, CAP, "calls", "1")
        .await
        .unwrap();
    let _ = writer
        .admit(
            vec![
                known("api", "a", 35, Double(120.0)),
                batch("a", "/", 40, 5.0, 0),
                cutoff(40),
            ],
            105,
        )
        .await
        .unwrap();
    let next = writer.publish_next().await.unwrap().unwrap();
    assert_eq!(
        next.window.services["api"],
        result(Some(Double(3.0)), false, 0)
    );
}

/// Scenario: A reports 103 exactly at rollover, B times out at 20. The owner releases the old epoch while a reader holds its uncertain 123, then B returns with an old start after restart.
/// Guarantees: Earlier raw segments disappear but the public cut and receipt clock survive. A adds only two; B contributes nothing at 24 and adds only three on advancing to 27.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn reclaim_keeps_live_baselines_and_closes_old_input() {
    let (_dir, config, mut writer) = rollover::rolling(10, 20).await;
    let first_segment = config.data_dir.join("segments").join(format!(
        "{}.qseg",
        SegmentSeq::new(0).to_filename_component()
    ));
    let _ = writer
        .admit(
            vec![
                known("api", "a", 20, Integer(100)),
                known("api", "b", 20, Integer(20)),
                cutoff(20),
            ],
            101,
        )
        .await
        .unwrap();
    let first = writer.publish_next().await.unwrap().unwrap().commit;
    assert!(first_segment.exists());
    assert!(writer.reclaim_through(first).await.is_err());
    let cut = *writer
        .admit(vec![known("api", "a", 30, Integer(103)), cutoff(30)], 111)
        .await
        .unwrap()
        .end();
    let token = writer.publish_next().await.unwrap().unwrap().commit;
    let reader = writer.bind_reader(NonZeroU16::MIN).unwrap();
    let lease = reader.try_pin(Some(token)).unwrap().unwrap();
    assert!(writer.reclaim_through(first).await.is_err());
    assert!(
        writer
            .reclaim_through(CounterCommit {
                incarnation: 1,
                ..token
            })
            .await
            .is_err()
    );
    assert_eq!(writer.reclaim_through(token).await.unwrap(), 1);
    assert!(!first_segment.exists());
    assert_eq!(writer.remaining_records().unwrap(), MAX_INPUT_RECORDS - 1);
    drop(writer);
    let mut writer = ServiceCounterPublisher::resume(config.clone(), INC, CAP, "calls", "1")
        .await
        .unwrap();
    let saved = writer.snapshot(Some(token)).unwrap().unwrap();
    assert_eq!(saved.service_rows(), lease.service_rows());
    assert_eq!(
        saved.window.services["api"],
        result(Some(Integer(123)), true, 0)
    );
    assert_eq!(
        writer
            .snapshot(Some(first))
            .unwrap()
            .unwrap()
            .window
            .services["api"]
            .value,
        Some(Integer(120))
    );
    assert!(writer.admit(vec![cutoff(31)], 110).await.is_err());
    assert!(
        writer
            .admit(vec![known("api", "b", 30, Integer(24)), cutoff(31)], 112)
            .await
            .is_err()
    );
    let range = writer
        .admit(vec![known("api", "a", 35, Integer(105)), cutoff(35)], 112)
        .await
        .unwrap();
    assert_eq!(Some(*range.start()), cut.next());
    let next = writer.publish_next().await.unwrap().unwrap();
    assert_eq!(
        next.window.services["api"],
        result(Some(Integer(2)), false, 0)
    );
    assert_eq!(next.window.start_unix_nano, 30);
    let _ = writer
        .admit(vec![known("api", "b", 40, Integer(24)), cutoff(40)], 113)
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
        result(Some(Integer(2)), true, 1)
    );
    drop(writer);
    // The seed must outlive eviction of the public commit that created it.
    let mut writer = ServiceCounterPublisher::resume(config, INC, CAP, "calls", "1")
        .await
        .unwrap();
    assert!(matches!(
        writer.snapshot(Some(token)),
        Err(JournalError::HistoryExpired { .. })
    ));
    assert_eq!(writer.reclaimed_through().unwrap(), Some(token));
    let _ = writer
        .admit(vec![known("api", "b", 45, Integer(27)), cutoff(45)], 114)
        .await
        .unwrap();
    let next = writer.publish_next().await.unwrap().unwrap();
    assert_eq!(
        next.window.services["api"],
        result(Some(Integer(5)), true, 1)
    );
    assert_eq!(next.commit.sequence.get(), 5);
}

/// Scenario: The same live writer crosses multiple rollovers without a start. The writer pauses near its deadline, and staging of a replacement recovery seed fails.
/// Guarantees: A failed replacement does not free a segment or reset the deadline. Recovery preserves the real predecessor and resumes ordinal and timeout tracking through repeated compaction.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn failed_reclaim_is_fenced_and_preserves_the_receipt_deadline() {
    let (_dir, config, mut writer) = rollover::rolling(10, 20).await;
    let _ = writer
        .admit(
            vec![
                batch("a", "/", 10, 900.0, 0),
                batch("a", "/", 30, 907.25, 0),
            ],
            101,
        )
        .await
        .unwrap();
    let _ = writer.admit(vec![cutoff(30)], 107).await.unwrap();
    let token = writer.publish_next().await.unwrap().unwrap().commit;
    let area = config.data_dir.join("metrics_checkpoints");
    let original = fs::read(area.join("head.qseg")).unwrap();
    let stage = area.join("head.tmp");
    fs::create_dir(&stage).unwrap();
    assert!(writer.reclaim_through(token).await.is_err());
    assert!(matches!(
        writer.snapshot(None),
        Err(JournalError::PublicationUnresolved)
    ));
    assert_eq!(fs::read(area.join("head.qseg")).unwrap(), original);
    drop(writer);
    fs::remove_dir(stage).unwrap();
    let mut writer = ServiceCounterPublisher::resume(config.clone(), INC, CAP, "calls", "1")
        .await
        .unwrap();
    assert_eq!(writer.reclaim_through(token).await.unwrap(), 0);
    drop(writer);
    let mut writer = ServiceCounterPublisher::resume(config.clone(), INC, CAP, "calls", "1")
        .await
        .unwrap();
    let _ = writer.admit(vec![cutoff(40)], 111).await.unwrap();
    assert_eq!(
        writer
            .publish_next()
            .await
            .unwrap()
            .unwrap()
            .window
            .services["api"],
        result(None, true, 0)
    );
    let _ = writer
        .admit(vec![batch("a", "/", 50, 909.75, 0), cutoff(50)], 112)
        .await
        .unwrap();
    let returned = writer.publish_next().await.unwrap().unwrap();
    assert_eq!(
        returned.window.services["api"],
        result(Some(Double(2.5)), true, 0)
    );
    let token = returned.commit;
    assert_eq!(writer.reclaim_through(token).await.unwrap(), 0);
    drop(writer);
    let mut writer = ServiceCounterPublisher::resume(config, INC, CAP, "calls", "1")
        .await
        .unwrap();
    let _ = writer
        .admit(vec![batch("a", "/", 55, 910.0, 0), cutoff(55)], 113)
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
        result(Some(Double(0.25)), false, 0)
    );
}

/// Scenario: One sample lies beyond the rollover, and a later rollover already has unpublished input behind it.
/// Guarantees: Both release attempts fail before staging and the future observation still supplies its full change to the correct epoch.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn future_and_unpublished_evidence_prevent_release() {
    let (_dir, _, mut writer) = rollover::rolling(10, 20).await;
    let _ = writer
        .admit(
            vec![
                known("api", "a", 30, Integer(100)),
                known("api", "a", 40, Integer(104)),
                cutoff(30),
            ],
            101,
        )
        .await
        .unwrap();
    let first = writer.publish_next().await.unwrap().unwrap().commit;
    assert!(writer.reclaim_through(first).await.is_err());
    let _ = writer
        .admit(vec![cutoff(50), known("api", "a", 55, Integer(105))], 102)
        .await
        .unwrap();
    let next = writer.publish_next().await.unwrap().unwrap();
    assert_eq!(
        next.window.services["api"],
        result(Some(Integer(4)), false, 0)
    );
    let second = next.commit;
    assert!(writer.reclaim_through(second).await.is_err());
    assert_eq!(writer.snapshot(None).unwrap().unwrap().commit, second);
}
