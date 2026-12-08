// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::receivers::statsd_receiver::{CounterIngress, Dialect};
use arrow::datatypes::UInt8Type;
use std::num::NonZeroU16;

fn input(start: u64, services: std::ops::Range<usize>, value: i64) -> LocalInput {
    let mut ingress = CounterIngress::new(Dialect::DogStatsdV11);
    for i in services {
        let line = format!("requests:{value}|c|#service:svc-{i:03}");
        assert_eq!(
            ingress
                .observe(
                    std::net::Ipv4Addr::LOCALHOST.into(),
                    start + 1,
                    line.as_bytes()
                )
                .unwrap()
                .accepted,
            1
        );
    }
    LocalInput::Metrics(ingress.flush_next(start + MINUTE).unwrap().unwrap())
}

fn slots(dir: &Path) -> Vec<Vec<u8>> {
    let head = SegmentReader::open(dir.join(HEAD)).unwrap();
    head.manifest()
        .iter()
        .map(|entry| {
            let bundle = head.read_bundle(entry).unwrap();
            let index = bundle.payload(RESULT).unwrap();
            assert!(index.schema_ref().metadata().contains_key(ranges::INDEX));
            index
                .column(0)
                .as_primitive::<UInt8Type>()
                .values()
                .to_vec()
        })
        .collect()
}

fn object(dir: &Path, slot: u8) -> std::path::PathBuf {
    dir.join(format!("object-{slot:02x}.qseg"))
}

/// Scenario: A reader pins 65 services in two ranges; later seals change only the first range and recycle its old disk slot.
/// Guarantees: Unchanged ranges are shared, the current and preceding cuts survive restart, and evicting or reusing files cannot retarget the original lease.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn pinned_ranges_survive_slot_reuse_and_restart() {
    let parent = tempfile::tempdir().unwrap();
    let config = config(parent.path());
    let dir = config.data_dir.join(DIRECTORY);
    let mut writer = FirstCounter::create(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let reader = writer.bind_reader(NonZeroU16::MIN).unwrap();
    let _ = writer.admit(vec![input(MINUTE, 0..65, 1)]).await.unwrap();
    let _ = writer.on_wakeup(2 * MINUTE).await.unwrap().unwrap();
    let pinned = reader.try_pin(None).unwrap().unwrap();
    assert_eq!(
        pinned
            .service_ranges()
            .map(RecordBatch::num_rows)
            .collect::<Vec<_>>(),
        [64, 1]
    );
    let first = slots(&dir).pop().unwrap();
    let _ = writer.on_wakeup(3 * MINUTE).await.unwrap().unwrap();
    let idle = slots(&dir).pop().unwrap();
    let _ = writer
        .admit(vec![input(3 * MINUTE, 0..1, 7)])
        .await
        .unwrap();
    let _ = writer.on_wakeup(4 * MINUTE).await.unwrap().unwrap();
    let heads = slots(&dir);
    assert_eq!(heads[0], idle);
    assert_ne!(heads[1][0], idle[0]);
    assert_eq!(heads[1][1], idle[1]);
    assert!(first.iter().all(|&s| !object(&dir, s).exists()));
    let _ = writer
        .admit(vec![input(4 * MINUTE, 0..1, 7)])
        .await
        .unwrap();
    let _ = writer.on_wakeup(5 * MINUTE).await.unwrap().unwrap();
    assert!(first.contains(&slots(&dir)[1][0]));
    drop(writer);

    let writer = FirstCounter::resume(config, INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let current = writer.checkpoint().unwrap().unwrap();
    assert_eq!(current.sequence, 4);
    assert_eq!(
        current
            .point("svc-000", CounterTemporality::Cumulative)
            .unwrap()
            .value,
        15
    );
    assert_eq!(current.point("svc-064", CounterTemporality::Delta), None);
    let previous = writer
        .checkpoint_at(NonZeroU64::new(3).unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(
        previous
            .point("svc-000", CounterTemporality::Cumulative)
            .unwrap()
            .value,
        8
    );
    assert_eq!(pinned.commit().sequence.get(), 1);
    for batch in pinned.service_ranges() {
        for column in [1, 2] {
            assert!(
                batch
                    .column(column)
                    .as_primitive::<Int64Type>()
                    .iter()
                    .all(|v| v == Some(1))
            );
        }
    }
}

/// Scenario: Range creation succeeds but the head cannot be staged; a different valid range then occupies the published slot on restart.
/// Guarantees: Recovery checks logical digests before touching speculative files or raw data. Restoring the original range recovers the old cut and publishes the recorded successor once.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn uncommitted_ranges_do_not_replace_a_published_cut() {
    let parent = tempfile::tempdir().unwrap();
    let config = config(parent.path());
    let dir = config.data_dir.join(DIRECTORY);
    let mut writer = FirstCounter::create(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let _ = writer
        .admit(vec![LocalInput::Metrics(fixture())])
        .await
        .unwrap();
    let _ = writer.on_wakeup(2 * MINUTE).await.unwrap().unwrap();
    let live_slot = slots(&dir)[0][0];
    let live = object(&dir, live_slot);
    let original = fs::read(&live).unwrap();
    let head = fs::read(dir.join(HEAD)).unwrap();
    fs::create_dir(dir.join(STAGING)).unwrap();
    assert!(writer.on_wakeup(3 * MINUTE).await.is_err());
    assert_eq!(fs::read(dir.join(HEAD)).unwrap(), head);
    drop(writer);
    fs::remove_dir(dir.join(STAGING)).unwrap();
    fs::write(dir.join(STAGING), b"staging evidence").unwrap();
    let orphan = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| {
            p != &live
                && p.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("object-")
        })
        .unwrap();
    let raw = raw_segment(&config, 0);
    fs::rename(&live, parent.path().join("missing")).unwrap();
    assert!(
        FirstCounter::resume(config.clone(), INCARNATION, CAP, MINUTE)
            .await
            .is_err()
    );
    assert!(orphan.exists() && raw.exists() && dir.join(STAGING).exists());
    let _ = fs::copy(&orphan, &live).unwrap();
    assert!(matches!(
        FirstCounter::resume(config.clone(), INCARNATION, CAP, MINUTE).await,
        Err(JournalError::Invalid(
            "service range does not match checkpoint index"
        ))
    ));
    assert!(orphan.exists() && raw.exists() && dir.join(STAGING).exists());
    fs::write(&live, original).unwrap();
    let mut resumed = FirstCounter::resume(config, INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    assert_eq!(resumed.checkpoint().unwrap().unwrap().sequence, 1);
    assert!(!orphan.exists() && !dir.join(STAGING).exists());
    let next = resumed.on_wakeup(MINUTE).await.unwrap().unwrap();
    assert_eq!((next.sequence, next.by_service["api"]), (2, 2));
    assert!(resumed.evaluate_next().await.unwrap().is_none());
}
