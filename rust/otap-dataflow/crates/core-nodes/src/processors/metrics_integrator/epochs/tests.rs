// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::super::ReceiptClock;
use super::*;
use CounterEvidence::{Absent, Baseline, Gap, Interval, Overlap};
use Value::{Double, Integer};
use otel_arrow_dfe_pdata::otap::OtapBatchStore;
use otel_arrow_dfe_pdata::otlp::{attributes::AttributeValueType, metrics::MetricType};
use otel_arrow_dfe_pdata::{metrics, record_batch};
use otel_arrow_dfe_quiver::QuiverConfig;
use std::num::NonZeroU64;

mod service;
mod service_head;
mod timeout_view;

fn sample(start: Option<u64>, end: u64, n: i64) -> Sample {
    Sample {
        start,
        end,
        value: Some(Integer(n)),
    }
}

fn resolve(samples: Vec<Sample>) -> Result<Vec<CounterEvidence>, JournalError> {
    let mut rows = Vec::new();
    visit_intervals(samples, &BTreeSet::new(), |e| {
        rows.push(e);
        Ok(())
    })?;
    Ok(rows)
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
                spans_absence: false,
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

/// Scenario: After a missing-start decrease times out, a delayed packet extends the superseded reported epoch; the next live value reports a new known zero.
/// Guarantees: The older tail cannot clear the timeout. The known-zero interval contributes in full without inheriting timing uncertainty from the previous epoch.
#[test]
fn timeout_follows_the_resolved_epoch() {
    let mut receipts = inactivity::Receipts::default();
    let mut rows = Vec::new();
    let mut work = 128;
    let mut ordinal = InputOrdinal::FIRST;
    for (at, row) in [
        (100, Some(sample(Some(5), 20, 100))),
        (101, Some(sample(None, 30, 2))),
        (111, None),
        (112, Some(sample(Some(5), 40, 120))),
        (114, Some(sample(Some(35), 50, 3))),
    ] {
        rows.extend(row);
        receipts
            .advance(
                ReceiptClock {
                    at,
                    timeout: NonZeroU64::new(10).unwrap(),
                },
                ordinal,
                row.is_none(),
                &rows,
                &mut work,
            )
            .unwrap();
        ordinal = ordinal.next().unwrap();
    }
    let [gap] = receipts.history.as_slice() else {
        panic!("expected one timeout")
    };
    assert_eq!(gap.last_measurement_unix_nano, 30);
    assert_eq!(gap.next_valued_receipt.unwrap().0.get(), 5);
    let mut evidence = Vec::new();
    visit_intervals(
        rows,
        &BTreeSet::from([gap.last_measurement_unix_nano]),
        |e| {
            evidence.push(e);
            Ok(())
        },
    )
    .unwrap();
    assert!(evidence.contains(&interval(35, 35, 50, Integer(3))));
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
    series_batch("api", instance, path, None, end, Double(value), flags)
}

fn series_batch(
    job: &str,
    instance: &str,
    path: &str,
    start: Option<i64>,
    end: i64,
    value: Value,
    flags: u32,
) -> LocalInput {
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
            ("str", Utf8, [job, instance])
        ),
        (
            NumberDataPoints,
            ("id", UInt32, [0]),
            ("parent_id", UInt16, [0]),
            ("start_time_unix_nano", TimestampNs, [start]),
            ("time_unix_nano", TimestampNs, [end]),
            ("double_value", Float64, [value.as_double()]),
            ("int_value", Int64, [value.as_integer()]),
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

fn cutoff(boundary_unix_nano: u64) -> LocalInput {
    LocalInput::Cutoff { boundary_unix_nano }
}

async fn admit(journal: &mut InputJournal, at: u64, inputs: Vec<LocalInput>) -> InputOrdinal {
    *journal
        .admit_with_inactivity(inputs, at, NonZeroU64::new(10).unwrap())
        .await
        .unwrap()
        .end()
}

fn evidence<'a>(
    series: &'a BTreeMap<CounterContributor, Vec<CounterEvidence>>,
    instance: &str,
) -> &'a [CounterEvidence] {
    series
        .iter()
        .find(|(k, _)| k.instance == instance)
        .unwrap()
        .1
}

fn timeouts(points: &[CounterEvidence]) -> Vec<CounterTimeout> {
    points
        .iter()
        .filter_map(|p| match p {
            CounterEvidence::Inactivity(gap) => Some(*gap),
            _ => None,
        })
        .collect()
}

/// Scenario: Two writers share a job. A stays active while B goes quiet, sends backfill and a retry, then returns. An explicit absence later arrives for A.
/// Guarantees: Only B times out; its original decision survives repeated cutoffs and restart. Returning B adds just four and can time out again without erasing the first gap.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn receipt_silence_replays_per_contributor() {
    let parent = tempfile::tempdir().unwrap();
    let config = QuiverConfig::builder()
        .data_dir(parent.path().join("input"))
        .build()
        .unwrap();
    let mut journal = InputJournal::create(config.clone(), 42, 256 << 20)
        .await
        .unwrap();
    let first_b = admit(
        &mut journal,
        100,
        vec![
            batch("a", "/", 1000, 100.0, 0),
            batch("b", "/", 2000, 20.0, 0),
        ],
    )
    .await;
    let before = admit(&mut journal, 109, vec![batch("a", "/", 1001, 103.0, 0)]).await;
    let expired = admit(&mut journal, 110, vec![cutoff(5000)]).await;
    let gap = CounterTimeout {
        last_receipt: first_b,
        last_measurement_unix_nano: 2000,
        deadline_unix_nano: 110,
        detected_unix_nano: 110,
        decision: expired,
        next_valued_receipt: None,
    };
    let original = journal
        .resolve_counter_epochs(expired, "calls", "1")
        .await
        .unwrap();
    assert_eq!(timeouts(evidence(&original, "b")), [gap]);
    assert!(timeouts(evidence(&original, "a")).is_empty());
    let _ = admit(&mut journal, 111, vec![cutoff(6000)]).await;
    let retry = admit(
        &mut journal,
        112,
        vec![
            batch("b", "/", 1999, 18.0, 0),
            batch("b", "/", 2000, 20.0, 0),
        ],
    )
    .await;
    let returned = admit(&mut journal, 114, vec![batch("b", "/", 2010, 24.0, 0)]).await;
    // At the exact deadline this data record precedes any cutoff. Its explicit
    // absence disarms A instead of producing another, inferred no-value transition.
    let _ = admit(&mut journal, 119, vec![batch("a", "/", 1002, -1.0, 1)]).await;
    let end = admit(&mut journal, 124, vec![cutoff(7000)]).await;
    drop(journal);
    let mut journal = InputJournal::resume(config, 42, 256 << 20).await.unwrap();
    let early = journal
        .resolve_counter_epochs(before, "calls", "1")
        .await
        .unwrap();
    assert!(timeouts(evidence(&early, "b")).is_empty());
    assert_eq!(
        journal
            .resolve_counter_epochs(expired, "calls", "1")
            .await
            .unwrap(),
        original
    );
    let still_missing = journal
        .resolve_counter_epochs(retry, "calls", "1")
        .await
        .unwrap();
    assert_eq!(timeouts(evidence(&still_missing, "b")), [gap]);
    let result = journal
        .resolve_counter_epochs(end, "calls", "1")
        .await
        .unwrap();
    assert!(timeouts(evidence(&result, "a")).is_empty());
    let b = evidence(&result, "b");
    assert_eq!(
        timeouts(b),
        [
            CounterTimeout {
                next_valued_receipt: Some(returned),
                ..gap
            },
            CounterTimeout {
                last_receipt: returned,
                last_measurement_unix_nano: 2010,
                deadline_unix_nano: 124,
                detected_unix_nano: 124,
                decision: end,
                next_valued_receipt: None
            },
        ]
    );
    assert!(b.contains(&Interval {
        epoch: 1999,
        from: 2000,
        to: 2010,
        retain_through: 2010,
        increase: Double(4.0),
        spans_absence: true,
    }));
}

/// Scenario: A clocked journal reopens during a silence; callers try an untimed record, a different timeout and an earlier receipt before supplying a late value.
/// Guarantees: Invalid admissions leave the cut untouched; the first valid receipt records the missed deadline even without an intervening idle cutoff.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn late_receipt_cannot_hide_a_deadline_or_change_the_policy() {
    let parent = tempfile::tempdir().unwrap();
    let config = QuiverConfig::builder()
        .data_dir(parent.path().join("input"))
        .build()
        .unwrap();
    let mut journal = InputJournal::create(config.clone(), 42, 256 << 20)
        .await
        .unwrap();
    let first = admit(&mut journal, 100, vec![batch("a", "/", 30, 2.0, 0)]).await;
    drop(journal);
    let mut journal = InputJournal::resume(config, 42, 256 << 20).await.unwrap();
    assert!(journal.admit(vec![cutoff(40)]).await.is_err());
    for (at, timeout) in [(99, 10), (100, 11)] {
        assert!(
            journal
                .admit_with_inactivity(vec![cutoff(40)], at, NonZeroU64::new(timeout).unwrap())
                .await
                .is_err()
        );
    }
    let next = admit(&mut journal, 150, vec![batch("a", "/", 40, 5.0, 0)]).await;
    assert_eq!(Some(next), first.next());
    let result = journal
        .resolve_counter_epochs(next, "calls", "1")
        .await
        .unwrap();
    assert_eq!(
        timeouts(evidence(&result, "a")),
        [CounterTimeout {
            last_receipt: first,
            last_measurement_unix_nano: 30,
            deadline_unix_nano: 110,
            detected_unix_nano: 150,
            decision: next,
            next_valued_receipt: Some(next),
        }]
    );
    let view = journal
        .evaluate_counter_timeouts(next, "calls", "1")
        .await
        .unwrap();
    assert_eq!(view.visible(NonZeroU64::MAX).count(), 0);
    let owed = view.next_batch(None).unwrap().unwrap();
    assert_eq!(
        owed.markers().map(|m| m.decision).collect::<Vec<_>>(),
        [next]
    );
}
