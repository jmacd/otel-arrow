// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::processors::metrics_integrator::epochs::service::WriterWindow;

fn known(job: &str, instance: &str, end: i64, n: f64) -> LocalInput {
    series_batch(job, instance, "/", Some(10), end, Double(n), 0)
}

fn subtotal(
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

/// Scenario: Two writers supply 100 and 20 to one service. Only A advances by 3 before B's timeout; B later returns at 24 with the original start, then repeats the reading.
/// Guarantees: The old cut retains an uncertain 123 after restart, the recovered cumulative subtotal is 127, and the shorter range cannot claim the four accrued wholly after the gap.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn missing_writer_stays_in_the_service_total() {
    let parent = tempfile::tempdir().unwrap();
    let config = QuiverConfig::builder()
        .data_dir(parent.path().join("input"))
        .build()
        .unwrap();
    let mut journal = InputJournal::create(config.clone(), 42, 256 << 20)
        .await
        .unwrap();
    let opening = admit(&mut journal, 100, vec![cutoff(10)]).await;
    let data = admit(
        &mut journal,
        101,
        vec![known("api", "a", 20, 100.0), known("api", "b", 20, 20.0)],
    )
    .await;
    let _ = admit(
        &mut journal,
        108,
        vec![known("api", "a", 30, 103.0), known("db", "a", 30, 0.0)],
    )
    .await;
    let missing = admit(&mut journal, 111, vec![cutoff(30)]).await;
    let old = journal
        .evaluate_service_counters(opening, missing, "calls", "1")
        .await
        .unwrap();
    assert_eq!(old.services["api"], subtotal(Some(Double(123.0)), true, 0));
    assert_eq!(old.services["db"], subtotal(Some(Double(0.0)), false, 0));
    assert_eq!((old.start_unix_nano, old.end_unix_nano), (10, 30));
    assert!(
        journal
            .evaluate_service_counters(data, missing, "calls", "1")
            .await
            .is_err()
    );
    let _ = admit(
        &mut journal,
        113,
        vec![known("api", "b", 35, 24.0), known("api", "b", 35, 24.0)],
    )
    .await;
    let recovered = admit(&mut journal, 114, vec![cutoff(35)]).await;
    drop(journal);
    let mut journal = InputJournal::resume(config, 42, 256 << 20).await.unwrap();
    assert_eq!(
        journal
            .evaluate_service_counters(opening, missing, "calls", "1")
            .await
            .unwrap(),
        old
    );
    let total = journal
        .evaluate_service_counters(opening, recovered, "calls", "1")
        .await
        .unwrap();
    assert_eq!(
        total.services["api"],
        subtotal(Some(Double(127.0)), false, 0)
    );
    let tail = journal
        .evaluate_service_counters(missing, recovered, "calls", "1")
        .await
        .unwrap();
    assert_eq!(tail.services["api"], subtotal(None, true, 1));
}

fn fold(start: u64, end: u64, rows: Vec<Sample>) -> Result<ServiceCounterTotal, JournalError> {
    let epochs = partition(rows)?;
    let mut writer = WriterWindow::new(start, end, &epochs, &[]);
    visit_partition(epochs, &BTreeSet::new(), |e| writer.observe(e))?;
    Ok(writer.finish())
}

/// Scenario: A placeholder marks explicit absence; the following cumulative reading has either a confirmed or missing start. A separate unknown-start counter decreases.
/// Guarantees: Absence alone yields no number, an inferred bridge remains uncertain, and a reset loses only unsupported coverage without subtracting from measured changes.
#[test]
fn incomplete_measurements_do_not_become_zero_or_lifetime_totals() {
    let absent = Sample {
        start: None,
        end: 15,
        value: None,
    };
    assert_eq!(fold(10, 20, vec![absent]).unwrap(), subtotal(None, true, 0));
    assert_eq!(
        fold(10, 20, vec![sample(None, 15, 900)]).unwrap(),
        subtotal(None, true, 0)
    );
    for (start, uncertain) in [(Some(10), false), (None, true)] {
        assert_eq!(
            fold(
                10,
                20,
                vec![sample(start, 10, 900), absent, sample(start, 20, 907)]
            )
            .unwrap(),
            subtotal(Some(Integer(7)), uncertain, 0)
        );
    }
    let rows = vec![
        sample(None, 10, 900),
        sample(None, 20, 907),
        sample(None, 30, 2),
        sample(None, 40, 5),
    ];
    assert_eq!(
        fold(10, 40, rows.clone()).unwrap(),
        subtotal(Some(Integer(10)), true, 0)
    );
    assert_eq!(
        fold(30, 40, rows).unwrap(),
        subtotal(Some(Integer(3)), false, 0)
    );
}

/// Scenario: A reading without a start follows an explicit absence between two readings reporting the same epoch.
/// Guarantees: Both reported endpoints establish the whole increase, but the shorter window ending at the undated reading retains its uncertainty.
#[test]
fn same_epoch_anchors_repair_only_the_enclosing_total() {
    let rows = vec![
        sample(Some(10), 10, 900),
        Sample {
            start: None,
            end: 15,
            value: None,
        },
        sample(None, 20, 903),
        sample(Some(10), 30, 907),
    ];
    assert_eq!(
        fold(10, 30, rows.clone()).unwrap(),
        subtotal(Some(Integer(7)), false, 0)
    );
    assert_eq!(
        fold(10, 20, rows).unwrap(),
        subtotal(Some(Integer(3)), true, 0)
    );
}

/// Scenario: Two writers report whole changes to the same service, including an integer above double precision, an unrepresentable sum, or unlike numeric types.
/// Guarantees: Grouping retains low integer bits, and rejects overflow and lossy coercion instead of returning a partial service total.
#[test]
fn service_reduction_preserves_numeric_types() {
    let opening = InputOrdinal::FIRST;
    let project = |a, b| {
        let mut ledger = input::Ledger::new("calls", "1")?;
        for (writer, value) in [("a", a), ("b", b)] {
            let LocalInput::Metrics(metrics) =
                series_batch("api", writer, "/", Some(10), 20, value, 0)
            else {
                unreachable!()
            };
            ledger.observe(metrics)?;
        }
        ledger.group_by_service(opening, opening.next().unwrap(), 10, 20)
    };
    let large = 1 << 54;
    assert_eq!(
        project(Integer(large), Integer(1)).unwrap().services["api"],
        subtotal(Some(Integer(large + 1)), false, 0)
    );
    assert!(project(Integer(i64::MAX), Integer(1)).is_err());
    assert!(project(Integer(large), Double(1.0)).is_err());
    assert!(project(Double(f64::MAX), Double(f64::MAX)).is_err());
}

/// Scenario: A younger epoch takes over exactly at a reading or clips a crossing interval; separately, two epochs sum beyond the integer range.
/// Guarantees: An exact handoff preserves coverage, the strict subtotal reports a skipped crossing, and overflow fails instead of wrapping the count.
#[test]
fn clipped_and_overflowing_intervals_cannot_inflate_a_group() {
    assert_eq!(
        fold(
            5,
            30,
            vec![
                sample(Some(5), 20, 100),
                sample(Some(20), 20, 7),
                sample(Some(20), 30, 10)
            ]
        )
        .unwrap(),
        subtotal(Some(Integer(103)), false, 0)
    );
    assert_eq!(
        fold(
            5,
            50,
            vec![
                sample(Some(5), 20, 100),
                sample(Some(5), 40, 120),
                sample(Some(25), 35, 3)
            ]
        )
        .unwrap(),
        subtotal(Some(Integer(103)), true, 1)
    );
    assert!(
        fold(
            5,
            30,
            vec![sample(Some(5), 20, i64::MAX), sample(Some(20), 30, 1)]
        )
        .is_err()
    );
}
