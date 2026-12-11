// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use CounterEvidence::{Absent, Baseline, Gap, Interval, Overlap};
use Value::{Double, Integer};
use otel_arrow_dfe_pdata::otap::OtapBatchStore;
use otel_arrow_dfe_pdata::otlp::{attributes::AttributeValueType, metrics::MetricType};
use otel_arrow_dfe_pdata::{metrics, record_batch};
use otel_arrow_dfe_quiver::QuiverConfig;

fn sample(start: Option<u64>, end: u64, n: i64) -> Sample {
    Sample {
        start,
        end,
        value: Some(Integer(n)),
    }
}

fn interval(epoch: u64, from: u64, to: u64, increase: Value) -> CounterEvidence {
    Interval {
        epoch,
        from,
        to,
        increase,
        retain_through: to,
        spans_absence: false,
    }
}

/// Scenario: A counter without starts falls, then a later reading reports a new known zero.
/// Guarantees: Only adjacent increases and the known-zero interval support rates; both uncovered intervals remain explicit.
#[test]
fn unknown_and_known_resets_leave_different_coverage() {
    let rows = vec![
        sample(None, 40, 5),
        sample(None, 10, 900),
        sample(None, 30, 2),
        sample(Some(45), 50, 2),
        sample(None, 20, 907),
        sample(None, 20, 907),
    ];
    assert_eq!(
        resolve(rows).unwrap(),
        [
            Baseline {
                at: 10,
                value: Integer(900)
            },
            interval(10, 10, 20, Integer(7)),
            Gap { from: 20, to: 30 },
            Baseline {
                at: 30,
                value: Integer(2)
            },
            interval(30, 30, 40, Integer(3)),
            Gap { from: 40, to: 45 },
            interval(45, 45, 50, Integer(2)),
        ]
    );
}

/// Scenario: An old epoch straddles a younger known start, and another old reading arrives after that crossing.
/// Guarantees: The allocator gets the old interval's original denominator and only its prefix; the younger increase is counted in full.
#[test]
fn overlap_retains_only_the_older_prefix() {
    assert_eq!(
        resolve(vec![
            sample(Some(25), 35, 3),
            sample(Some(5), 40, 120),
            sample(Some(5), 20, 100),
            sample(Some(5), 45, 130),
            sample(None, 50, 8),
        ])
        .unwrap(),
        [
            interval(5, 5, 20, Integer(100)),
            Interval {
                epoch: 5,
                from: 20,
                to: 40,
                increase: Integer(20),
                retain_through: 25,
                spans_absence: false
            },
            Overlap {
                older: 5,
                younger: 25
            },
            interval(25, 25, 35, Integer(3)),
            interval(25, 35, 50, Integer(5)),
        ]
    );
}

/// Scenario: A late old-epoch reading extends beyond a reset detected only by a missing-start decrease.
/// Guarantees: The older tail cannot turn the gap before the new baseline into a measured rate.
#[test]
fn older_tail_cannot_locate_an_inferred_reset() {
    assert_eq!(
        resolve(vec![
            sample(Some(5), 20, 100),
            sample(Some(5), 40, 120),
            sample(None, 30, 2),
        ])
        .unwrap(),
        [
            interval(5, 5, 20, Integer(100)),
            Overlap {
                older: 5,
                younger: 30
            },
            Gap { from: 20, to: 30 },
            Baseline {
                at: 30,
                value: Integer(2)
            },
        ]
    );
}

/// Scenario: An explicit epoch decreases, two copies disagree at one endpoint, or an integer exceeds double precision.
/// Guarantees: Inconsistent evidence is rejected in either receipt order and integer differencing retains the least significant bit.
#[test]
fn conflicts_are_not_inferred_resets() {
    for pair in [
        [sample(Some(5), 10, 8), sample(Some(5), 20, 3)],
        [sample(None, 20, 8), sample(Some(5), 20, 3)],
    ] {
        assert!(resolve(pair.to_vec()).is_err());
        assert!(resolve(pair.into_iter().rev().collect()).is_err());
    }
    let n = 1 << 54;
    assert_eq!(
        resolve(vec![sample(Some(10), 10, n), sample(Some(10), 20, n + 1)]).unwrap(),
        [
            Baseline {
                at: 10,
                value: Integer(n)
            },
            interval(10, 10, 20, Integer(1))
        ]
    );
}

fn batch(instance: &str, path: &str, end: i64, value: f64, flags: u32) -> LocalInput {
    let string = AttributeValueType::Str as u8;
    LocalInput::Metrics(metrics!(
        (
            UnivariateMetrics,
            ("id", UInt16, [0]),
            ("resource.id", UInt16, [0]),
            ("scope.id", UInt16, [0]),
            ("scope.name", Utf8, ["scraper"]),
            ("metric_type", UInt8, [MetricType::Sum as u8]),
            ("name", Utf8, ["calls"]),
            ("unit", Utf8, ["1"]),
            ("aggregation_temporality", Int32, [2]),
            ("is_monotonic", Boolean, [true])
        ),
        (
            ResourceAttrs,
            ("parent_id", UInt16, [0, 0]),
            ("key", Utf8, ["service.name", "service.instance.id"]),
            ("type", UInt8, [string, string]),
            ("str", Utf8, ["api", instance])
        ),
        (
            NumberDataPoints,
            ("id", UInt32, [0]),
            ("parent_id", UInt16, [0]),
            ("time_unix_nano", TimestampNs, [end]),
            ("double_value", Float64, [value]),
            ("flags", UInt32, [flags])
        ),
        (
            NumberDpAttrs,
            ("parent_id", UInt32, [0]),
            ("key", Utf8, ["path"]),
            ("type", UInt8, [string]),
            ("str", Utf8, [path])
        )
    ))
}

/// Scenario: A cut contains two scrape targets and two labeled series on one target. A later WAL batch fills a missing predecessor around an explicit absence.
/// Guarantees: Replay at the earlier cut is unchanged after restart; only the affected series' edge is replaced, and the absence placeholder never contributes.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn replay_keeps_cuts_and_contributors_separate() {
    let parent = tempfile::tempdir().unwrap();
    let config = QuiverConfig::builder()
        .data_dir(parent.path().join("input"))
        .build()
        .unwrap();
    let mut journal = InputJournal::create(config.clone(), 42, 256 << 20)
        .await
        .unwrap();
    let cut = *journal
        .admit(vec![
            batch("a", "/", 20, 907.5, 0),
            batch("b", "/", 15, 2.0, 0),
            batch("a", "/other", 15, 3.0, 0),
            batch("a", "/", 10, 900.0, 0),
        ])
        .await
        .unwrap()
        .end();
    let before = journal
        .resolve_counter_epochs(cut, "calls", "1")
        .await
        .unwrap();
    let key = CounterContributor {
        job: "api".into(),
        instance: "a".into(),
        scope: ("scraper".into(), String::new()),
        labels: vec![("path".into(), "/".into())],
    };
    assert_eq!(before.len(), 3);
    assert_eq!(
        before[&key],
        [
            Baseline {
                at: 10,
                value: Double(900.0)
            },
            interval(10, 10, 20, Double(7.5))
        ]
    );
    let next = *journal
        .admit(vec![
            batch("a", "/", 13, -1.0, 1),
            batch("a", "/", 15, 903.0, 0),
        ])
        .await
        .unwrap()
        .end();
    drop(journal);
    let mut journal = InputJournal::resume(config, 42, 256 << 20).await.unwrap();
    assert_eq!(
        journal
            .resolve_counter_epochs(cut, "calls", "1")
            .await
            .unwrap(),
        before
    );
    let mut expected = before;
    *expected.get_mut(&key).unwrap() = vec![
        Baseline {
            at: 10,
            value: Double(900.0),
        },
        Absent { at: 13 },
        Interval {
            epoch: 10,
            from: 10,
            to: 15,
            increase: Double(3.0),
            retain_through: 15,
            spans_absence: true,
        },
        interval(10, 15, 20, Double(4.5)),
    ];
    assert_eq!(
        journal
            .resolve_counter_epochs(next, "calls", "1")
            .await
            .unwrap(),
        expected
    );
}
