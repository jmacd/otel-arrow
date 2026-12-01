// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use otel_arrow_dfe_pdata::otap::{Metrics, OtapBatchStore};
use otel_arrow_dfe_pdata::otlp::attributes::AttributeValueType;
use otel_arrow_dfe_pdata::otlp::metrics::MetricType;
use otel_arrow_dfe_pdata::{metrics, record_batch};
use otel_arrow_dfe_quiver::SegmentConfig;
use std::time::Duration;

const CAP: u64 = 256 << 20;
const INCARNATION: u128 = u128::MAX - 12;

fn config(parent: &Path) -> QuiverConfig {
    QuiverConfig::builder()
        .data_dir(parent.join("input"))
        .segment(SegmentConfig {
            max_open_duration: Duration::MAX,
            ..Default::default()
        })
        .build()
        .unwrap()
}

fn fixture() -> Metrics {
    let string = AttributeValueType::Str as u8;
    let sum = MetricType::Sum as u8;
    let s = 1_000_000_000i64;
    metrics!(
        (
            UnivariateMetrics,
            ("id", UInt16, [0, 1]),
            ("resource.id", UInt16, [7, 9]),
            ("scope.id", UInt16, [0, 1]),
            ("scope.name", Utf8, ["statsd", "statsd"]),
            ("metric_type", UInt8, [sum, sum]),
            ("name", Utf8, ["requests", "requests"]),
            ("unit", Utf8, ["1", "1"]),
            ("aggregation_temporality", Int32, [1, 1]),
            ("is_monotonic", Boolean, [true, true])
        ),
        (
            ResourceAttrs,
            ("parent_id", UInt16, [7, 9]),
            (
                "key",
                Utf8,
                ["network.peer.address", "network.peer.address"]
            ),
            ("type", UInt8, [string, string]),
            ("str", Utf8, ["east", "west"])
        ),
        (
            NumberDataPoints,
            ("id", UInt32, [0, 1, 2, 3]),
            ("parent_id", UInt16, [1, 0, 1, 1]),
            (
                "start_time_unix_nano",
                TimestampNs,
                [120 * s, 110 * s, 110 * s, 110 * s]
            ),
            (
                "time_unix_nano",
                TimestampNs,
                [130 * s, 120 * s, 120 * s, 120 * s]
            ),
            ("int_value", Int64, [2, 3, 4, 11])
        ),
        (
            NumberDpAttrs,
            ("parent_id", UInt32, [0, 1, 2, 3]),
            ("key", Utf8, ["service", "service", "service", "service"]),
            ("type", UInt8, [string, string, string, string]),
            ("str", Utf8, ["api", "api", "api", "db"])
        )
    )
}

fn cutoff() -> LocalInput {
    LocalInput::Cutoff {
        boundary_unix_nano: 2 * MINUTE,
    }
}

/// Scenario: Two senders report 3 and 4 for api; a db cell shares their minute and an api cell for the following minute arrives early.
/// Guarantees: Only eligible cells contribute, grouped by service, and repeating a source cell is an explicit error.
#[test]
fn groups_before_projecting_away_sender() {
    let mut pane = FirstPane::default();
    let metrics = fixture();
    pane.observe(metrics.clone(), MINUTE).unwrap();
    assert_eq!(
        pane.totals,
        BTreeMap::from([("api".into(), 7), ("db".into(), 11)])
    );
    assert!(matches!(
        pane.observe(metrics, MINUTE),
        Err(JournalError::Invalid("duplicate sender/service cell"))
    ));
}

/// Scenario: Accept metrics before a restart, then admit a cutoff and another copy of the input after the cutoff in one group.
/// Guarantees: Only the marker publishes; C ends at the marker, and repeated reads, evaluation and restart return api=7 and db=11.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn first_cut_is_atomic_and_repeatable() {
    let parent = tempfile::tempdir().unwrap();
    let config = config(parent.path());
    {
        let mut instance = FirstCounter::create(config.clone(), INCARNATION, CAP, MINUTE)
            .await
            .unwrap();
        let _range = instance
            .admit(vec![LocalInput::Metrics(fixture())])
            .await
            .unwrap();
        assert!(instance.checkpoint().unwrap().is_none());
    }
    let mut instance = FirstCounter::resume(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    assert!(instance.evaluate_first().await.unwrap().is_none());
    let range = instance
        .admit(vec![cutoff(), LocalInput::Metrics(fixture())])
        .await
        .unwrap();
    let expected = BTreeMap::from([("api".into(), 7), ("db".into(), 11)]);
    let check = |head: &CounterCheckpoint| {
        assert_eq!(head.processed_through, *range.start());
        assert_eq!((head.epoch_start, head.boundary), (MINUTE, 2 * MINUTE));
        assert_eq!(head.by_service, expected);
    };
    check(instance.evaluate_first().await.unwrap().unwrap());
    check(instance.checkpoint().unwrap().unwrap());
    drop(instance);
    let mut instance = FirstCounter::resume(config, INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    check(instance.checkpoint().unwrap().unwrap());
    check(instance.evaluate_first().await.unwrap().unwrap());
}

/// Scenario: A valid cutoff arrives with no metrics; staging fails and the process restarts with a non-authoritative temporary file.
/// Guarantees: Only the checked head controls visibility, an empty seal invents no zero, and loss of that head is not treated as genesis.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn staging_is_not_a_published_cutoff() {
    let parent = tempfile::tempdir().unwrap();
    let config = config(parent.path());
    let dir = config.data_dir.join(DIRECTORY);
    let tmp = dir.join(STAGING);
    let mut instance = FirstCounter::create(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let _range = instance.admit(vec![cutoff()]).await.unwrap();
    fs::create_dir(&tmp).unwrap();
    assert!(instance.evaluate_first().await.is_err());
    assert!(instance.checkpoint().is_err());
    drop(instance);
    fs::remove_dir(&tmp).unwrap();
    fs::write(&tmp, b"partial checkpoint").unwrap();
    let mut instance = FirstCounter::resume(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    assert!(instance.checkpoint().unwrap().is_none());
    let sealed = instance.evaluate_first().await.unwrap().unwrap();
    assert_eq!(sealed.processed_through, InputOrdinal::FIRST);
    assert!(sealed.by_service.is_empty());
    drop(instance);
    assert!(
        FirstCounter::resume(config.clone(), INCARNATION, CAP, 2 * MINUTE)
            .await
            .is_err()
    );
    let path = dir.join(HEAD);
    fs::rename(&path, &tmp).unwrap();
    assert!(
        FirstCounter::resume(config.clone(), INCARNATION, CAP, MINUTE)
            .await
            .is_err()
    );
    assert!(
        tmp.exists(),
        "preserve staging when the authoritative head is missing"
    );
    let mut damaged = fs::read(&tmp).unwrap();
    *damaged.last_mut().unwrap() ^= 1;
    fs::write(&path, damaged).unwrap();
    assert!(matches!(
        FirstCounter::resume(config, INCARNATION, CAP, MINUTE).await,
        Err(JournalError::CheckpointSegment(
            otel_arrow_dfe_quiver::SegmentError::ChecksumMismatch { .. }
        ))
    ));
}
