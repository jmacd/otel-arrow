// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::processors::metrics_integrator::CounterCommit;
use arrow::array::{Array, AsArray};
use arrow::datatypes::{Float64Type, Int64Type, UInt32Type};
use std::fs;

mod automatic;
mod http;
mod reclaim;
mod rollover;

const CAP: u64 = 256 << 20;
const INC: u128 = u128::MAX - 42;

async fn provision() -> (tempfile::TempDir, QuiverConfig, ServiceCounterPublisher) {
    let dir = tempfile::tempdir().unwrap();
    let config = QuiverConfig::builder()
        .data_dir(dir.path().join("input"))
        .build()
        .unwrap();
    let mut journal = InputJournal::create(config.clone(), INC, CAP)
        .await
        .unwrap();
    let _ = admit(&mut journal, 100, vec![cutoff(10)]).await;
    let publisher = journal.into_service_publisher("calls", "1").await.unwrap();
    (dir, config, publisher)
}

fn known(job: &str, instance: &str, end: i64, v: Value) -> LocalInput {
    series_batch(job, instance, "/", Some(10), end, v, 0)
}

fn result(
    value: Option<Value>,
    uncertain: bool,
    unallocated_intervals: usize,
) -> ServiceCounterTotal {
    ServiceCounterTotal {
        value,
        uncertain,
        unallocated_intervals,
    }
}

/// Scenario: A and B have contributed 100 and 20. A adds 3 while B goes silent. B returns at 24, and the process exits with the return cutoff only in the raw journal.
/// Guarantees: Resume serves the original uncertain 123 and distinguishes integer, zero, no-value and skipped intervals. The pending commit publishes 127 once and retains the prior cut until eviction.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn committed_subtotals_and_coverage_reopen_together() {
    let (_dir, config, mut writer) = provision().await;
    assert!(writer.snapshot(None).unwrap().is_none());
    let big = (1 << 54) + 1;
    let _ = writer
        .admit(
            vec![
                known("api", "a", 20, Double(100.0)),
                known("api", "b", 20, Double(20.0)),
                known("large", "a", 20, Integer(big)),
            ],
            101,
        )
        .await
        .unwrap();
    let _ = writer
        .admit(
            vec![
                known("api", "a", 30, Double(103.0)),
                known("zero", "a", 30, Integer(0)),
                known("crossing", "a", 40, Integer(9)),
                series_batch("none", "a", "/", None, 25, Integer(-1), 1),
            ],
            108,
        )
        .await
        .unwrap();
    let missing = *writer.admit(vec![cutoff(30)], 111).await.unwrap().end();
    let first = writer.publish_next().await.unwrap().unwrap();
    assert_eq!(first.window.closing_cut, missing);
    let token = first.commit;
    let old = first.window.services.clone();
    let rows = first.service_rows().clone();
    assert_eq!(old["api"], result(Some(Double(123.0)), true, 0));
    assert_eq!(old["large"], result(Some(Integer(big)), true, 0));
    assert_eq!(old["zero"], result(Some(Integer(0)), false, 0));
    assert_eq!(old["none"], result(None, true, 0));
    assert_eq!(old["crossing"], result(None, true, 1));
    let _ = writer
        .admit(vec![known("api", "b", 35, Double(24.0)), cutoff(35)], 114)
        .await
        .unwrap();
    drop(writer);

    assert!(
        ServiceCounterPublisher::resume(config.clone(), INC, CAP, "other", "1")
            .await
            .is_err()
    );
    let mut writer = ServiceCounterPublisher::resume(config.clone(), INC, CAP, "calls", "1")
        .await
        .unwrap();
    assert_eq!(writer.snapshot(None).unwrap().unwrap().window.services, old);
    assert_eq!(
        writer.snapshot(None).unwrap().unwrap().service_rows(),
        &rows
    );
    let second = writer.publish_next().await.unwrap().unwrap();
    assert_eq!(second.commit.sequence.get(), 2);
    assert_eq!(
        second.window.services["api"],
        result(Some(Double(127.0)), false, 0)
    );
    let next = second.commit;
    assert!(writer.publish_next().await.unwrap().is_none());
    drop(writer);
    let mut writer = ServiceCounterPublisher::resume(config, INC, CAP, "calls", "1")
        .await
        .unwrap();
    assert_eq!(writer.snapshot(None).unwrap().unwrap().commit, next);
    assert_eq!(
        writer
            .snapshot(Some(token))
            .unwrap()
            .unwrap()
            .window
            .services,
        old
    );
    assert!(
        writer
            .snapshot(Some(CounterCommit {
                incarnation: 7,
                ..next
            }))
            .is_err()
    );
    let _ = writer.admit(vec![cutoff(40)], 115).await.unwrap();
    assert_eq!(
        writer
            .publish_next()
            .await
            .unwrap()
            .unwrap()
            .commit
            .sequence
            .get(),
        3
    );
    assert!(matches!(
        writer.snapshot(Some(token)),
        Err(JournalError::HistoryExpired {
            requested: 1,
            earliest: 2
        })
    ));
    drop(writer);
    // The exported cut owns its buffers, not a catalog lease or the private head schema.
    let meta = rows.schema_ref().metadata();
    assert_eq!(meta["metrics_integrator.service_rows.version"], "1");
    assert_eq!(meta["incarnation"], INC.to_string());
    assert_eq!(
        (
            meta["commit_sequence"].as_str(),
            meta["metric_name"].as_str(),
            meta["unit"].as_str(),
            meta["start_time_unix_nano"].as_str(),
            meta["time_unix_nano"].as_str()
        ),
        ("1", "calls", "1", "10", "30")
    );
    assert_eq!(meta.len(), 7);
    let keys = rows.column_by_name("service").unwrap().as_string::<i32>();
    let ints = rows
        .column_by_name("int_value")
        .unwrap()
        .as_primitive::<Int64Type>();
    let doubles = rows
        .column_by_name("double_value")
        .unwrap()
        .as_primitive::<Float64Type>();
    let uncertain = rows.column_by_name("uncertain").unwrap().as_boolean();
    let skipped = rows
        .column_by_name("unallocated_intervals")
        .unwrap()
        .as_primitive::<UInt32Type>();
    let i = |key| keys.iter().position(|k| k == Some(key)).unwrap();
    assert_eq!(
        (doubles.value(i("api")), uncertain.value(i("api"))),
        (123.0, true)
    );
    assert_eq!(ints.value(i("large")), big);
    assert!(ints.is_valid(i("zero")) && ints.value(i("zero")) == 0 && !uncertain.value(i("zero")));
    assert!(ints.is_null(i("none")) && doubles.is_null(i("none")) && uncertain.value(i("none")));
    assert_eq!(skipped.value(i("crossing")), 1);
}

/// Scenario: A staging collision interrupts publishing the first, empty service cut after its raw cutoff is durable.
/// Guarantees: The ambiguous writer serves no guessed head and admits no input. Recovery selects genesis, removes validated stale staging, and publishes the empty cut rather than a numeric zero.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn failed_replacement_preserves_genesis_and_owed_cut() {
    let (_dir, config, mut writer) = provision().await;
    let reader = writer.bind_reader(std::num::NonZeroU16::MIN).unwrap();
    let area = config.data_dir.join("metrics_checkpoints");
    let head = area.join("head.qseg");
    let stage = area.join("head.tmp");
    let genesis = fs::read(&head).unwrap();
    let cut = *writer.admit(vec![cutoff(20)], 110).await.unwrap().end();
    fs::create_dir(&stage).unwrap();
    assert!(writer.publish_next().await.is_err());
    assert!(matches!(
        reader.try_pin(None),
        Err(JournalError::PublicationUnresolved)
    ));
    assert!(matches!(
        writer.snapshot(None),
        Err(JournalError::PublicationUnresolved)
    ));
    assert!(matches!(
        writer.admit(vec![cutoff(30)], 120).await,
        Err(JournalError::PublicationUnresolved)
    ));
    drop(writer);
    assert_eq!(fs::read(&head).unwrap(), genesis);
    fs::remove_dir(&stage).unwrap();
    fs::write(&stage, b"not a published service checkpoint").unwrap();
    let mut writer = ServiceCounterPublisher::resume(config.clone(), INC, CAP, "calls", "1")
        .await
        .unwrap();
    assert!(!stage.exists());
    assert!(writer.snapshot(None).unwrap().is_none());
    let first = writer.publish_next().await.unwrap().unwrap();
    assert_eq!(
        (first.commit.sequence.get(), first.window.closing_cut),
        (1, cut)
    );
    assert!(first.window.services.is_empty());
    drop(writer);
    let writer = ServiceCounterPublisher::resume(config, INC, CAP, "calls", "1")
        .await
        .unwrap();
    assert!(
        writer
            .snapshot(None)
            .unwrap()
            .unwrap()
            .window
            .services
            .is_empty()
    );
}

/// Scenario: A well-formed service head with the right selector and incarnation names the wrong boundary for its raw cutoff.
/// Guarantees: Resume refuses the mismatched dependency and leaves the stale staging file alone instead of using it or cleaning it prematurely.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn recovery_matches_the_service_cut_to_its_journal() {
    let (_left, a, mut writer) = provision().await;
    let _ = writer.admit(vec![cutoff(20)], 110).await.unwrap();
    let _ = writer.publish_next().await.unwrap().unwrap();
    drop(writer);
    let (_right, b, mut writer) = provision().await;
    let _ = writer.admit(vec![cutoff(30)], 110).await.unwrap();
    drop(writer);
    let dest = b.data_dir.join("metrics_checkpoints");
    let _ = fs::copy(
        a.data_dir.join("metrics_checkpoints").join("head.qseg"),
        dest.join("head.qseg"),
    )
    .unwrap();
    let staging = dest.join("head.tmp");
    fs::write(&staging, b"preserve until validated").unwrap();
    assert!(matches!(
        ServiceCounterPublisher::resume(b, INC, CAP, "calls", "1").await,
        Err(JournalError::Invalid(
            "service publication does not match raw cutoff"
        ))
    ));
    assert_eq!(fs::read(staging).unwrap(), b"preserve until validated");
}

/// Scenario: A single service fills the contributor limit, times out and rolls its output epoch while the raw genesis prefix remains pinned.
/// Guarantees: Neither timeout nor rollover releases reserved keys prematurely. Explicit reclamation makes 255 slots reusable after restart and preserves the continuing key's predecessor.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn recovered_admission_keeps_inactive_identities_reserved() {
    let (_dir, config, mut writer) = rollover::rolling(10, 25).await;
    for base in (0..256).step_by(32) {
        let group = (base..base + 32)
            .map(|id| series_batch("api", "a", &id.to_string(), Some(10), 20, Integer(1), 0))
            .collect();
        let _ = writer.admit(group, 101).await.unwrap();
    }
    let old = *writer.admit(vec![cutoff(30)], 111).await.unwrap().end();
    assert_eq!(
        writer
            .publish_next()
            .await
            .unwrap()
            .unwrap()
            .window
            .services["api"],
        result(Some(Integer(256)), true, 0)
    );
    drop(writer);
    let mut writer = ServiceCounterPublisher::resume(config.clone(), INC, CAP, "calls", "1")
        .await
        .unwrap();
    let extra = series_batch("api", "a", "new", Some(10), 35, Integer(7), 0);
    assert!(writer.admit(vec![extra, cutoff(35)], 115).await.is_err());
    let known = series_batch("api", "a", "0", Some(10), 35, Integer(2), 0);
    let range = writer.admit(vec![known, cutoff(35)], 115).await.unwrap();
    assert_eq!(Some(*range.start()), old.next());
    let rolled = writer.publish_next().await.unwrap().unwrap();
    assert!(rolled.opens_next_epoch);
    assert_eq!(
        rolled.window.services["api"],
        result(Some(Integer(257)), true, 0)
    );
    drop(writer);
    let mut writer = ServiceCounterPublisher::resume(config.clone(), INC, CAP, "calls", "1")
        .await
        .unwrap();
    assert!(
        writer
            .admit(
                vec![series_batch("api", "a", "new", Some(10), 40, Integer(8), 0)],
                116
            )
            .await
            .is_err()
    );
    let _ = writer
        .admit(
            vec![
                series_batch("api", "a", "0", Some(10), 40, Integer(3), 0),
                cutoff(40),
            ],
            116,
        )
        .await
        .unwrap();
    let next = writer.publish_next().await.unwrap().unwrap();
    assert_eq!(next.window.start_unix_nano, 35);
    assert_eq!(
        next.window.services["api"],
        result(Some(Integer(1)), true, 0)
    );
    let _ = writer
        .admit(
            vec![
                series_batch("api", "a", "0", Some(10), 60, Integer(5), 0),
                cutoff(60),
            ],
            120,
        )
        .await
        .unwrap();
    let token = writer.publish_next().await.unwrap().unwrap().commit;
    assert_eq!(writer.reclaim_through(token).await.unwrap(), 255);
    drop(writer);
    let mut writer = ServiceCounterPublisher::resume(config, INC, CAP, "calls", "1")
        .await
        .unwrap();
    assert_eq!(writer.reclaim_through(token).await.unwrap(), 0);
    let _ = writer
        .admit(
            vec![
                series_batch("api", "a", "new", Some(60), 70, Integer(8), 0),
                series_batch("api", "a", "0", Some(10), 70, Integer(7), 0),
                cutoff(70),
            ],
            121,
        )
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
        result(Some(Integer(10)), false, 0)
    );
}
