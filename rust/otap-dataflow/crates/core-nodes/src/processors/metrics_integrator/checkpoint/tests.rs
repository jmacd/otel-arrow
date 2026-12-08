// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use otel_arrow_dfe_pdata::otap::{Metrics, OtapBatchStore};
use otel_arrow_dfe_pdata::otlp::attributes::AttributeValueType;
use otel_arrow_dfe_pdata::otlp::metrics::MetricType;
use otel_arrow_dfe_pdata::{metrics, record_batch};
use otel_arrow_dfe_quiver::SegmentConfig;
use otel_arrow_dfe_quiver::segment::SegmentWriter;
use std::fs;
use std::path::Path;
use std::time::Duration;

mod processor;
mod service_ranges;

const DIRECTORY: &str = "metrics_checkpoints";
const HEAD: &str = "head.qseg";
const STAGING: &str = "head.tmp";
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

fn raw_segment(config: &QuiverConfig, seq: u64) -> std::path::PathBuf {
    let stem = SegmentSeq::new(seq).to_filename_component();
    config
        .data_dir
        .join("segments")
        .join(format!("{stem}.qseg"))
}

fn fixture() -> Metrics {
    cells([120, 110, 110, 110], [2, 3, 4, 11])
}

fn cells(start: [i64; 4], counts: [i64; 4]) -> Metrics {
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
                start.map(|t| t * s).to_vec()
            ),
            (
                "time_unix_nano",
                TimestampNs,
                start.map(|t| (t + 10) * s).to_vec()
            ),
            ("int_value", Int64, counts.to_vec())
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

/// Scenario: A Linux state root is renamed and its old pathname replaced before the integrator publishes and reopens.
/// Guarantees: Only the held root is used; resume never provisions missing state, and the original instance retains its exclusive lock, identity and sealed value.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn state_root_survives_rename_and_selects_only_the_named_instance() {
    use std::os::unix::fs::PermissionsExt;
    let trusted = std::env::var_os("OTAP_STATE_DIR_TEST_PARENT")
        .or_else(|| std::env::var_os("HOME"))
        .unwrap();
    let parent = tempfile::tempdir_in(trusted).unwrap();
    fs::set_permissions(parent.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let path = parent.path().join("state");
    let held = parent.path().join("held");
    let root = StateDirectory::provision(&path).unwrap();
    fs::rename(&path, &held).unwrap();
    fs::create_dir(&path).unwrap();
    assert!(
        FirstCounter::resume_in(&root, "edge", INCARNATION, CAP, MINUTE)
            .await
            .is_err()
    );
    assert!(!held.join("metrics_integrator.edge").exists());
    let mut counter = FirstCounter::create_in(&root, "edge", INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    assert!(
        FirstCounter::resume_in(&root, "edge", INCARNATION, CAP, MINUTE)
            .await
            .is_err()
    );
    assert!(matches!(
        counter.journal.engine.register_subscriber(
            otel_arrow_dfe_quiver::SubscriberId::new("not-a-follower").unwrap()
        ),
        Err(otel_arrow_dfe_quiver::SubscriberError::OwnerOnly)
    ));
    let _ = counter
        .admit(vec![LocalInput::Metrics(fixture())])
        .await
        .unwrap();
    let _ = counter.on_wakeup(2 * MINUTE).await.unwrap().unwrap();
    drop(counter);
    let ns = held.join("metrics_integrator.edge");
    let alias = held.join("metrics_integrator.another");
    fs::rename(&ns, &alias).unwrap();
    assert!(
        FirstCounter::resume_in(&root, "another", INCARNATION, CAP, MINUTE)
            .await
            .is_err()
    );
    fs::rename(&alias, &ns).unwrap();
    let stale = ns.join(DIRECTORY).join(STAGING);
    fs::write(&stale, b"preserve until validation").unwrap();
    fs::set_permissions(&stale, fs::Permissions::from_mode(0o600)).unwrap();
    let progress = ns.join("quiver.sub.delivery");
    fs::write(&progress, b"foreign progress").unwrap();
    assert!(
        FirstCounter::resume_in(&root, "edge", INCARNATION, CAP, MINUTE)
            .await
            .is_err()
    );
    assert_eq!(fs::read(&stale).unwrap(), b"preserve until validation");
    fs::remove_file(progress).unwrap();
    let counter = FirstCounter::resume_in(&root, "edge", INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    assert_eq!(
        counter
            .checkpoint()
            .unwrap()
            .unwrap()
            .point("api", CounterTemporality::Cumulative)
            .unwrap()
            .value,
        7
    );
    assert!(!stale.exists());
    assert!(fs::read_dir(path).unwrap().next().is_none());
}

/// Scenario: A reader selects the first commit, the writer advances and restarts, then publishes an idle third minute.
/// Guarantees: Owned native snapshots outlive the writer; replay returns the same as-of data, and an empty seal, a future commit, a foreign token and expired history remain distinct.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn reads_native_snapshots_by_incarnation_and_commit() {
    use CounterTemporality::{Cumulative, Delta};
    use otel_arrow_dfe_pdata::testing::round_trip::decode_metrics;
    let parent = tempfile::tempdir().unwrap();
    let config = config(parent.path());
    let mut counter = FirstCounter::create(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let _ = counter
        .admit(vec![LocalInput::Metrics(fixture())])
        .await
        .unwrap();
    assert!(
        counter.snapshot(None, Cumulative).unwrap().is_none(),
        "a read must not seal raw input"
    );
    let _ = counter.on_wakeup(2 * MINUTE).await.unwrap().unwrap();
    let first = counter.snapshot(None, Cumulative).unwrap().unwrap();
    assert_eq!(
        (
            first.commit.incarnation,
            first.commit.sequence.get(),
            first.boundary
        ),
        (INCARNATION, 1, 2 * MINUTE)
    );
    let second_id = CounterCommit {
        sequence: NonZeroU64::new(2).unwrap(),
        ..first.commit
    };
    assert!(counter.snapshot(Some(second_id), Delta).unwrap().is_none());
    let _ = counter.on_wakeup(3 * MINUTE).await.unwrap().unwrap();
    let second = counter.snapshot(Some(second_id), Delta).unwrap().unwrap();
    assert_eq!(second.metrics.num_items(), 1);
    drop(counter);
    let mut counter = FirstCounter::resume(config, INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let prior = counter
        .snapshot(Some(first.commit), Cumulative)
        .unwrap()
        .unwrap();
    assert_eq!(prior.commit, first.commit);
    assert_eq!(
        decode_metrics(prior.metrics.into()),
        decode_metrics(first.metrics.into())
    );
    assert_eq!(
        counter
            .snapshot(None, Cumulative)
            .unwrap()
            .unwrap()
            .metrics
            .num_items(),
        2
    );
    let foreign = CounterCommit {
        incarnation: 42,
        ..second_id
    };
    assert!(matches!(
        counter.snapshot(Some(foreign), Delta),
        Err(JournalError::SnapshotIncarnation { .. })
    ));
    let _ = counter.on_wakeup(4 * MINUTE).await.unwrap().unwrap();
    let idle = counter.snapshot(None, Delta).unwrap().unwrap();
    assert_eq!((idle.commit.sequence.get(), idle.boundary), (3, 4 * MINUTE));
    assert!(
        decode_metrics(idle.metrics.into())
            .resource_metrics
            .is_empty()
    );
    assert!(matches!(
        counter.snapshot(Some(first.commit), Cumulative),
        Err(JournalError::HistoryExpired {
            requested: 1,
            earliest: 2
        })
    ));
    assert_eq!(
        counter.journal.accepted_through().unwrap().unwrap().0.get(),
        4
    );
}

/// Scenario: A protobuf GET spans another publication, a second GET competes for its lease, and encoding is attempted with an undersized response budget.
/// Guarantees: Each success decodes to one commit, concurrent reads backpressure until the last body clone drops, and failed encoding releases the lease without a partial body.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn http_pull_serves_one_codec_encoded_commit() {
    use crate::exporters::http_pull::{SnapshotRoute, SnapshotRouteConfig};
    use http::{Request, StatusCode, header};
    use otel_arrow_dfe_otap::http::otlp::PROTOBUF_CONTENT_TYPE;
    use otel_arrow_dfe_pdata::proto::opentelemetry::{
        collector::metrics::v1::ExportMetricsServiceRequest,
        common::v1::any_value,
        metrics::v1::{metric, number_data_point},
    };
    use otel_arrow_dfe_pdata_codec::{CodecService, PdataEncoding};
    use prost::Message;
    use std::num::{NonZeroU16, NonZeroUsize};

    let parent = tempfile::tempdir().unwrap();
    let mut counter = FirstCounter::create(config(parent.path()), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let reader = counter.bind_reader(NonZeroU16::MIN).unwrap();
    let service = CodecService::new().unwrap();
    let path = "/snapshot/metrics";
    let bind = |limit| {
        SnapshotRoute::bind(
            path,
            reader.clone().http_source(CounterTemporality::Cumulative),
            service.clone(),
            &[(PROTOBUF_CONTENT_TYPE, PdataEncoding::OTLP)],
            limit,
        )
        .unwrap()
    };
    let route = bind(NonZeroUsize::new(4096).unwrap());
    let get = Request::get(path)
        .header(header::ACCEPT, PROTOBUF_CONTENT_TYPE)
        .body(())
        .unwrap();
    assert_eq!(
        route.respond(&get).unwrap().status(),
        StatusCode::NO_CONTENT
    );
    let _ = counter
        .admit(vec![LocalInput::Metrics(fixture())])
        .await
        .unwrap();
    let _ = counter.on_wakeup(2 * MINUTE).await.unwrap();
    let first = route.respond(&get).unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(first.headers()[header::CONTENT_TYPE], PROTOBUF_CONTENT_TYPE);
    let slow = first.body().clone();
    drop(first);
    // Binding the delta route while the only lease is held must not itself
    // read a checkpoint or take a second slot.
    let declaration: SnapshotRouteConfig<CounterSourceConfig> =
        serde_json::from_value(serde_json::json!({
            "path": path, "source": {"instance": "edge", "temporality": "delta"},
            "offers": [{"media_type": PROTOBUF_CONTENT_TYPE, "encoding": "otlp-bytes"}],
            "max_response_bytes": 4096
        }))
        .unwrap();
    let readers = BTreeMap::from([("edge".into(), reader.clone())]);
    let delta = declaration
        .bind(&service, |source| source.resolve(&readers))
        .unwrap();
    let _ = counter.on_wakeup(3 * MINUTE).await.unwrap();
    assert_eq!(
        delta.respond(&get).unwrap_err().response().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );

    let read = |bytes| {
        let request = ExportMetricsServiceRequest::decode(bytes).unwrap();
        let metric = &request.resource_metrics[0].scope_metrics[0].metrics[0];
        let Some(metric::Data::Sum(sum)) = &metric.data else {
            panic!("expected cumulative requests")
        };
        let api = sum.data_points.iter().find(|p| p.attributes.iter().any(|a| a.key == "service" &&
            matches!(a.value.as_ref().and_then(|v| v.value.as_ref()), Some(any_value::Value::StringValue(v)) if v == "api"))).unwrap();
        (api.start_time_unix_nano, api.time_unix_nano, api.value)
    };
    assert_eq!(
        read(slow),
        (MINUTE, 2 * MINUTE, Some(number_data_point::Value::AsInt(7)))
    );
    let tiny = bind(NonZeroUsize::MIN);
    let failure = tiny.respond(&get).unwrap_err().response();
    assert_eq!(failure.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(failure.body().is_empty());
    assert_eq!(
        read(route.respond(&get).unwrap().into_body()),
        (MINUTE, 3 * MINUTE, Some(number_data_point::Value::AsInt(9)))
    );
    let _ = counter.on_wakeup(4 * MINUTE).await.unwrap();
    let idle = delta.respond(&get).unwrap();
    assert_eq!(idle.status(), StatusCode::OK);
    assert!(
        ExportMetricsServiceRequest::decode(idle.into_body())
            .unwrap()
            .resource_metrics
            .is_empty()
    );
    drop(counter);
    assert_eq!(
        route.respond(&get).unwrap_err().response().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
}

/// Scenario: Two routes bind one reader slot; a cancelled read frees it and an as-of read of commit one spans eviction and a writer restart.
/// Guarantees: Handles share admission, an outstanding lease keeps exactly its original projection after history eviction, and closed handles cannot serve the reopened writer.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn detached_readers_share_slots_and_pin_one_cut() {
    use std::num::NonZeroU16;
    let parent = tempfile::tempdir().unwrap();
    let config = config(parent.path());
    let mut counter = FirstCounter::create(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let reader = counter.bind_reader(NonZeroU16::MIN).unwrap();
    let route = counter.bind_reader(NonZeroU16::MIN).unwrap();
    assert!(counter.bind_reader(NonZeroU16::new(2).unwrap()).is_err());
    assert!(reader.try_pin(None).unwrap().is_none());
    let _ = counter
        .admit(vec![LocalInput::Metrics(fixture())])
        .await
        .unwrap();
    let _ = counter.on_wakeup(2 * MINUTE).await.unwrap();
    {
        let response = async {
            let _lease = route.try_pin(None).unwrap().unwrap();
            std::future::pending::<()>().await;
        };
        tokio::pin!(response);
        assert!(futures::poll!(response.as_mut()).is_pending());
        assert!(matches!(
            reader.try_pin(None),
            Err(JournalError::ReadLimit { limit: 1 })
        ));
    }

    let first = reader.try_pin(None).unwrap().unwrap().commit();
    let _ = counter.on_wakeup(3 * MINUTE).await.unwrap();
    let slow = route.try_pin(Some(first)).unwrap().unwrap();
    assert_eq!(slow.commit(), first);
    let expected = counter
        .snapshot(Some(first), CounterTemporality::Delta)
        .unwrap()
        .unwrap();
    let _ = counter.on_wakeup(4 * MINUTE).await.unwrap();
    assert!(matches!(
        route.try_pin(Some(slow.commit())),
        Err(JournalError::HistoryExpired {
            requested: 1,
            earliest: 2
        })
    ));
    assert!(matches!(
        route.try_pin(None),
        Err(JournalError::ReadLimit { limit: 1 })
    ));
    drop(counter);
    let mut reopened = FirstCounter::resume(config, INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    assert!(matches!(
        reader.try_pin(None),
        Err(JournalError::ReaderClosed)
    ));
    let current = reopened.bind_reader(NonZeroU16::MIN).unwrap();
    assert_eq!(
        current
            .try_pin(None)
            .unwrap()
            .unwrap()
            .commit()
            .sequence
            .get(),
        3
    );
    let actual = slow.snapshot(CounterTemporality::Delta).unwrap();
    assert_eq!(
        (actual.commit, actual.boundary, actual.metrics),
        (expected.commit, expected.boundary, expected.metrics)
    );
}

/// Scenario: Metric WAL writes, rotations and segments fill the ordinary raw quota before the first timer deadline.
/// Guarantees: Rejected groups do not schedule a cutoff; the due timer seals 7 using the reserve and intake resumes at the next ordinal after restart.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn cutoff_progresses_after_metric_intake_fills() {
    let parent = tempfile::tempdir().unwrap();
    let mut config = config(parent.path());
    config.segment.target_size_bytes = NonZeroU64::new(64 << 10).unwrap();
    config.wal.max_size_bytes = NonZeroU64::new(128 << 10).unwrap();
    config.wal.rotation_target_bytes = NonZeroU64::MIN;
    config.wal.max_rotated_files = 1;
    let cap = 256 << 10;
    let mut counter = FirstCounter::create(config.clone(), INCARNATION, cap, MINUTE)
        .await
        .unwrap();
    let _first = counter
        .admit(vec![LocalInput::Metrics(cells(
            [90, 110, 100, 110],
            [0, 3, 4, 11],
        ))])
        .await
        .unwrap();
    let padding = "q".repeat(8 << 10);
    let filler = metrics!((
        UnivariateMetrics,
        ("id", UInt16, [0]),
        ("resource.id", UInt16, [0]),
        ("scope.id", UInt16, [0]),
        ("name", Utf8, ["other"]),
        ("description", Utf8, [padding.as_str()])
    ));
    let mut last = InputOrdinal::FIRST;
    loop {
        assert!(
            last.0.get() < 64,
            "retained input must backpressure this finite store"
        );
        match counter
            .admit(vec![LocalInput::Metrics(filler.clone())])
            .await
        {
            Ok(range) => last = *range.end(),
            Err(JournalError::Storage(e)) if e.is_at_capacity() => break,
            other => panic!("unexpected admission: {other:?}"),
        }
    }
    assert!(
        matches!(counter.admit(vec![LocalInput::Metrics(filler.clone()), cutoff()]).await,
        Err(JournalError::Storage(e)) if e.is_at_capacity())
    );
    assert_eq!(counter.journal.accepted_through().unwrap(), Some(last));
    assert_eq!(
        counter.wakeup_delay(2 * MINUTE - 1).unwrap(),
        Duration::from_nanos(1),
        "the rejected mixed group did not record its cutoff"
    );
    let marker = last.next().unwrap();
    let sealed = counter.on_wakeup(2 * MINUTE).await.unwrap().unwrap();
    assert_eq!(
        (sealed.processed_through, sealed.by_service["api"]),
        (marker, 7)
    );
    drop(counter);

    let mut counter = FirstCounter::resume(config, INCARNATION, cap, MINUTE)
        .await
        .unwrap();
    assert!(counter.on_wakeup(MINUTE).await.unwrap().is_none());
    let sealed = counter.checkpoint().unwrap().unwrap();
    assert_eq!(
        (sealed.processed_through, sealed.by_service["api"]),
        (marker, 7)
    );
    let next = marker.next().unwrap();
    assert_eq!(
        counter
            .admit(vec![LocalInput::Metrics(filler)])
            .await
            .unwrap(),
        next..=next
    );
}

/// Scenario: Two senders report 3 and 4 for api; a db cell shares their minute and an api cell for the following minute arrives early.
/// Guarantees: Only eligible cells contribute, grouped by service, and repeating a source cell is an explicit error.
#[test]
fn groups_before_projecting_away_sender() {
    let mut pane = CounterPane::default();
    let metrics = fixture();
    assert!(pane.observe(metrics.clone(), MINUTE, MINUTE, true).unwrap());
    assert_eq!(
        pane.totals,
        BTreeMap::from([("api".into(), 7), ("db".into(), 11)])
    );
    assert!(matches!(
        pane.observe(metrics, MINUTE, MINUTE, true),
        Err(JournalError::Invalid("duplicate sender/service cell"))
    ));
}

/// Scenario: Metrics reach only the WAL before shutdown; no new input arrives and the owner services an early, then on-time, then overdue wakeup.
/// Guarantees: The first due turn seals 7 once, a repeated wakeup consumes no ordinal, and catch-up publishes at most one minute per turn.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn idle_wakeup_seals_recovered_metrics_once() {
    let parent = tempfile::tempdir().unwrap();
    let config = config(parent.path());
    let mut counter = FirstCounter::create(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    assert_eq!(
        counter.wakeup_delay(MINUTE).unwrap(),
        Duration::from_nanos(MINUTE)
    );
    let _ = counter
        .admit(vec![LocalInput::Metrics(cells(
            [90, 110, 100, 110],
            [0, 3, 4, 11],
        ))])
        .await
        .unwrap();
    drop(counter);

    let mut counter = FirstCounter::resume(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let first = InputOrdinal::FIRST;
    assert!(counter.on_wakeup(2 * MINUTE - 1).await.unwrap().is_none());
    assert_eq!(counter.journal.accepted_through().unwrap(), Some(first));
    let sealed = counter.on_wakeup(2 * MINUTE).await.unwrap().unwrap();
    assert_eq!(
        (sealed.processed_through, sealed.by_service["api"]),
        (first.next().unwrap(), 7)
    );
    assert!(counter.on_wakeup(2 * MINUTE).await.unwrap().is_none());
    assert_eq!(
        counter.wakeup_delay(2 * MINUTE).unwrap(),
        Duration::from_nanos(MINUTE)
    );
    drop(counter);

    let mut counter = FirstCounter::resume(config, INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    assert!(
        counter.on_wakeup(MINUTE).await.unwrap().is_none(),
        "a clock rollback does not reopen a seal"
    );
    let second = counter.on_wakeup(5 * MINUTE).await.unwrap().unwrap();
    assert_eq!(
        (
            second.sequence,
            second.processed_through.0.get(),
            second.boundary
        ),
        (2, 3, 3 * MINUTE)
    );
    assert!(second.by_service.is_empty());
    assert_eq!(
        second
            .point("api", CounterTemporality::Cumulative)
            .unwrap()
            .value,
        7
    );
    assert_eq!(counter.wakeup_delay(5 * MINUTE).unwrap(), Duration::ZERO);
}

/// Scenario: A single recoverable group has two cutoffs followed by a metric bundle, and the wall clock moves backwards.
/// Guarantees: Each wakeup publishes the earliest recorded cut regardless of the clock; the trailing metric neither requests an immediate wakeup nor changes either cut.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn recovered_cutoffs_take_priority_over_clock() {
    let parent = tempfile::tempdir().unwrap();
    let config = config(parent.path());
    let mut counter = FirstCounter::create(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let group = counter
        .admit(vec![
            cutoff(),
            LocalInput::Cutoff {
                boundary_unix_nano: 3 * MINUTE,
            },
            LocalInput::Metrics(cells([180, 180, 190, 190], [2, 3, 4, 11])),
        ])
        .await
        .unwrap();
    assert_eq!(counter.wakeup_delay(0).unwrap(), Duration::ZERO);
    drop(counter);
    let mut counter = FirstCounter::resume(config, INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    for (sequence, end) in [(1, 2 * MINUTE), (2, 3 * MINUTE)] {
        assert_eq!(counter.wakeup_delay(0).unwrap(), Duration::ZERO);
        let sealed = counter.on_wakeup(0).await.unwrap().unwrap();
        assert_eq!(
            (
                sealed.sequence,
                sealed.processed_through.0.get(),
                sealed.boundary
            ),
            (sequence, sequence, end)
        );
        assert!(sealed.by_service.is_empty());
    }
    assert_eq!(
        counter.journal.accepted_through().unwrap(),
        Some(*group.end())
    );
    assert_eq!(
        counter.wakeup_delay(4 * MINUTE - 1).unwrap(),
        Duration::from_nanos(1)
    );
    let third = counter.on_wakeup(4 * MINUTE).await.unwrap().unwrap();
    assert_eq!(
        (third.processed_through.0.get(), third.by_service["api"]),
        (4, 9)
    );
}

/// Scenario: Minute two arrives early; after the first seal three stale points and a genuine minute-three zero arrive before two more cutoffs.
/// Guarantees: Restarts preserve delta 7,2 and cumulative 7,9, history is isolated, and missing, zero and late input stay distinct.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn successive_seals_retain_reader_projections() {
    use CounterTemporality::{Cumulative, Delta};
    let parent = tempfile::tempdir().unwrap();
    let config = config(parent.path());
    let mut instance = FirstCounter::create(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let _group = instance
        .admit(vec![LocalInput::Metrics(fixture()), cutoff()])
        .await
        .unwrap();
    let first = instance.evaluate_next().await.unwrap().unwrap();
    assert_eq!(
        first.keep_from, 0,
        "an early minute-two cell still needs segment zero"
    );
    assert_eq!(
        first.point("api", Delta),
        Some(CounterPoint {
            start: MINUTE,
            end: 2 * MINUTE,
            value: 7
        })
    );
    drop(instance);

    let mut instance = FirstCounter::resume(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    assert!(instance.evaluate_next().await.unwrap().is_none());
    let _group = instance
        .admit(vec![
            LocalInput::Metrics(cells([180, 70, 70, 70], [0, 20, 30, 40])),
            LocalInput::Cutoff {
                boundary_unix_nano: 3 * MINUTE,
            },
            LocalInput::Cutoff {
                boundary_unix_nano: 4 * MINUTE,
            },
        ])
        .await
        .unwrap();
    let check_second = |s: &CounterCheckpoint| {
        assert_eq!(
            (s.sequence, s.processed_through.0.get(), s.late_points),
            (2, 4, 3)
        );
        assert_eq!(
            s.point("api", Cumulative),
            Some(CounterPoint {
                start: MINUTE,
                end: 3 * MINUTE,
                value: 9
            })
        );
        assert_eq!(
            s.point("api", Delta),
            Some(CounterPoint {
                start: 2 * MINUTE,
                end: 3 * MINUTE,
                value: 2
            })
        );
        assert_eq!(s.point("db", Delta), None);
        assert_eq!(s.point("db", Cumulative).unwrap().value, 11);
    };
    check_second(instance.evaluate_next().await.unwrap().unwrap());
    assert_eq!(
        instance.journal.engine.segment_store().segment_sequences(),
        [SegmentSeq::new(1)]
    );
    drop(instance);
    let mut instance = FirstCounter::resume(config, INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    check_second(instance.checkpoint().unwrap().unwrap());
    assert_eq!(
        instance
            .evaluate_first()
            .await
            .unwrap()
            .unwrap()
            .point("api", Cumulative)
            .unwrap()
            .value,
        7
    );
    let third = instance.evaluate_next().await.unwrap().unwrap();
    assert_eq!((third.sequence, third.late_points), (3, 0));
    assert_eq!(third.point("api", Delta).unwrap().value, 0);
    assert_eq!(third.point("api", Cumulative).unwrap().value, 9);
    assert!(
        instance
            .journal
            .engine
            .segment_store()
            .segment_sequences()
            .is_empty()
    );
    check_second(
        instance
            .checkpoint_at(NonZeroU64::new(2).unwrap())
            .unwrap()
            .unwrap(),
    );
    assert!(matches!(
        instance.checkpoint_at(NonZeroU64::MIN),
        Err(JournalError::HistoryExpired {
            requested: 1,
            earliest: 2
        })
    ));
    assert!(
        instance
            .checkpoint_at(NonZeroU64::new(4).unwrap())
            .unwrap()
            .is_none()
    );
    assert!(instance.evaluate_next().await.unwrap().is_none());
}

/// Scenario: Raw intake is at capacity with an accepted cutoff, and the next two cutoffs later share a segment.
/// Guarantees: Publishing frees the processed segment and admits the next ordinal. Restart keeps a partially processed segment and recovers a WAL-only tail after full cleanup.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn releasing_input_restores_capacity_and_preserves_partial_segments() {
    let parent = tempfile::tempdir().unwrap();
    let config = config(parent.path());
    let mut counter = FirstCounter::create(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let seal = |n| LocalInput::Cutoff {
        boundary_unix_nano: n * MINUTE,
    };
    let _ = counter.admit(vec![seal(2)]).await.unwrap();
    counter.journal.engine.flush().await.unwrap();
    let budget = Arc::clone(counter.journal.engine.budget());
    let other_usage = budget.soft_cap_headroom();
    budget.add(other_usage);
    assert!(
        matches!(counter.admit(vec![seal(3)]).await, Err(JournalError::Storage(e)) if e.is_at_capacity())
    );
    assert_eq!(counter.evaluate_next().await.unwrap().unwrap().keep_from, 1);
    assert_eq!(counter.journal.engine.segment_store().segment_count(), 0);
    let admitted = counter.admit(vec![seal(3)]).await.unwrap();
    assert_eq!(admitted.start().0.get(), 2);
    budget.remove(other_usage);
    let _ = counter.admit(vec![seal(4)]).await.unwrap();
    let second = counter.evaluate_next().await.unwrap().unwrap();
    assert_eq!((second.sequence, second.keep_from), (2, 1));
    drop(counter);

    let mut counter = FirstCounter::resume(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    assert_eq!(
        counter
            .checkpoint_at(NonZeroU64::MIN)
            .unwrap()
            .unwrap()
            .sequence,
        1
    );
    let third = counter.evaluate_next().await.unwrap().unwrap();
    assert_eq!(
        (
            third.sequence,
            third.processed_through.0.get(),
            third.keep_from
        ),
        (3, 3, 2)
    );
    let _ = counter.admit(vec![seal(5)]).await.unwrap();
    assert!(
        counter
            .journal
            .engine
            .segment_store()
            .segment_sequences()
            .is_empty(),
        "fourth cutoff is only in the WAL"
    );
    drop(counter);
    let mut counter = FirstCounter::resume(config, INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    assert_eq!(
        counter.journal.accepted_through().unwrap().unwrap().0.get(),
        4
    );
    assert_eq!(counter.evaluate_next().await.unwrap().unwrap().sequence, 4);
    assert!(counter.evaluate_next().await.unwrap().is_none());
}

/// Scenario: The checkpoint publishes but its following bookmark replacement fails.
/// Guarantees: The old pin protects input; resume reconciles the already published sequence, reclaims its segment, and continues after the released ordinal.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn published_head_reconciles_a_lagging_pin() {
    let parent = tempfile::tempdir().unwrap();
    let config = config(parent.path());
    let mut instance = FirstCounter::create(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let reader = instance.bind_reader(std::num::NonZeroU16::MIN).unwrap();
    let _ = instance.admit(vec![cutoff()]).await.unwrap();
    instance.journal.engine.flush().await.unwrap();
    let segment = raw_segment(&config, 0);
    let fault = config.data_dir.join("quiver.replay").join("bookmark.tmp");
    fs::create_dir(&fault).unwrap();
    assert!(matches!(
        instance.evaluate_next().await,
        Err(JournalError::PublishedRetention { sequence: 1, .. })
    ));
    assert_eq!(
        reader
            .try_pin(None)
            .unwrap()
            .unwrap()
            .commit()
            .sequence
            .get(),
        1
    );
    assert_eq!(
        instance.checkpoint().unwrap().unwrap().sequence,
        1,
        "the published view remains readable"
    );
    assert!(
        instance.admit(vec![cutoff()]).await.is_err(),
        "resume before new writes"
    );
    assert_eq!(
        instance.journal.engine.replay_keep_from(),
        Some(SegmentSeq::new(0))
    );
    assert!(segment.is_file());
    drop(instance);
    fs::remove_dir(fault).unwrap();
    let mut instance = FirstCounter::resume(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    assert_eq!(instance.checkpoint().unwrap().unwrap().sequence, 1);
    assert!(instance.evaluate_next().await.unwrap().is_none());
    assert!(!segment.exists());
    drop(instance);
    let mut instance = FirstCounter::resume(config, INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    assert_eq!(
        instance
            .admit(vec![LocalInput::Cutoff {
                boundary_unix_nano: 3 * MINUTE
            }])
            .await
            .unwrap()
            .start()
            .0
            .get(),
        2
    );
}

/// Scenario: All raw segments have been reclaimed; the next physical WAL frame skips one logical input ordinal.
/// Guarantees: Resume starts at the durable cutoff and refuses the gap rather than deriving a new ordinal from the surviving record.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn refuses_gap_after_released_prefix() {
    let parent = tempfile::tempdir().unwrap();
    let config = config(parent.path());
    let mut counter = FirstCounter::create(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let _ = counter.admit(vec![cutoff()]).await.unwrap();
    let _ = counter.evaluate_next().await.unwrap().unwrap();
    let next = InputOrdinal::FIRST.next().unwrap();
    let invalid = cutoff().into_bundle(next.next().unwrap()).unwrap();
    let _ = counter
        .journal
        .engine
        .ingest_group(&[invalid])
        .await
        .unwrap();
    drop(counter);
    assert!(
        matches!(FirstCounter::resume(config.clone(), INCARNATION, CAP, MINUTE).await,
        Err(JournalError::Ordinal { expected, found: 3 }) if expected == next)
    );
    assert!(
        raw_segment(&config, 1).is_file(),
        "keep the required suffix for diagnosis"
    );
}

/// Scenario: The raw bookmark has been advanced past the checkpoint, with an unpublished segment still on disk.
/// Guarantees: Owner validation fails under lock before Quiver discards the unpublished segment or deletes any released files.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn ahead_pin_preserves_startup_evidence() {
    let parent = tempfile::tempdir().unwrap();
    let config = config(parent.path());
    let mut instance = FirstCounter::create(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let _ = instance.admit(vec![cutoff()]).await.unwrap();
    let engine = &instance.journal.engine;
    engine.flush().await.unwrap();
    engine
        .advance_replay_bookmark(SegmentSeq::new(1))
        .await
        .unwrap();
    let old = raw_segment(&config, 0);
    let tmp = raw_segment(&config, 1);
    drop(instance);
    fs::write(&tmp, b"unpublished").unwrap();
    assert!(matches!(
        FirstCounter::resume(config, INCARNATION, CAP, MINUTE).await,
        Err(JournalError::Invalid(
            "raw bookmark does not cover the checkpoint recovery range"
        ))
    ));
    assert!(old.is_file());
    assert_eq!(fs::read(tmp).unwrap(), b"unpublished");
}

/// Scenario: Two complete minutes share one admission; the second delta fits on its own but overflows the published epoch total.
/// Guarantees: Evaluation resumes after the prior marker in the same segment and rejects the second commit without changing durable history.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn cumulative_overflow_leaves_predecessor_readable() {
    let parent = tempfile::tempdir().unwrap();
    let config = config(parent.path());
    let mut instance = FirstCounter::create(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let _group = instance
        .admit(vec![
            LocalInput::Metrics(cells([100, 110, 110, 110], [0, i64::MAX, 0, 0])),
            cutoff(),
            LocalInput::Metrics(cells([120, 120, 130, 130], [1, 0, 0, 0])),
            LocalInput::Cutoff {
                boundary_unix_nano: 3 * MINUTE,
            },
        ])
        .await
        .unwrap();
    assert_eq!(
        instance.evaluate_next().await.unwrap().unwrap().by_service["api"],
        i64::MAX
    );
    assert!(matches!(
        instance.evaluate_next().await,
        Err(JournalError::Invalid("cumulative requests overflow"))
    ));
    drop(instance);
    let instance = FirstCounter::resume(config, INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    let first = instance.checkpoint().unwrap().unwrap();
    assert_eq!((first.sequence, first.by_service["api"]), (1, i64::MAX));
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

/// Scenario: A byte-identical head or directory replaces the one selected at startup before a durable cutoff is published.
/// Guarantees: The writer neither publishes into the replacement nor frees raw evidence; restoring the original permits the recorded minute to publish once.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn swapped_checkpoint_identity_fences_publication() {
    for replace_directory in [false, true] {
        let parent = tempfile::tempdir().unwrap();
        let config = config(parent.path());
        let mut writer = FirstCounter::create(config.clone(), INCARNATION, CAP, MINUTE)
            .await
            .unwrap();
        let reader = writer.bind_reader(std::num::NonZeroU16::MIN).unwrap();
        let _ = writer.admit(vec![cutoff()]).await.unwrap();
        let dir = config.data_dir.join(DIRECTORY);
        let head = dir.join(HEAD);
        let old = parent.path().join("original");
        let genesis = fs::read(&head).unwrap();
        if replace_directory {
            fs::rename(&dir, &old).unwrap();
            fs::create_dir(&dir).unwrap();
        } else {
            fs::rename(&head, &old).unwrap();
        }
        fs::write(&head, &genesis).unwrap();
        assert!(writer.evaluate_next().await.is_err());
        assert!(matches!(
            reader.try_pin(None),
            Err(JournalError::PublicationUnresolved)
        ));
        assert_eq!(
            writer.journal.engine.replay_keep_from(),
            Some(SegmentSeq::new(0))
        );
        assert_eq!(fs::read(&head).unwrap(), genesis);
        drop(writer);
        fs::remove_file(&head).unwrap();
        if replace_directory {
            fs::remove_dir(&dir).unwrap();
            fs::rename(old, dir).unwrap();
        } else {
            fs::rename(old, head).unwrap();
        }
        let mut resumed = FirstCounter::resume(config, INCARNATION, CAP, MINUTE)
            .await
            .unwrap();
        assert!(resumed.checkpoint().unwrap().is_none());
        assert_eq!(
            resumed
                .on_wakeup(MINUTE)
                .await
                .unwrap()
                .unwrap()
                .processed_through,
            InputOrdinal::FIRST
        );
        assert!(resumed.evaluate_next().await.unwrap().is_none());
    }
}

/// Scenario: A valid checkpoint head acquires a second hard link while staging and an unpublished raw segment remain on disk.
/// Guarantees: Reopen rejects the aliased head before either file can be discarded; it does not treat matching checkpoint bytes as sufficient authority.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn linked_checkpoint_preserves_startup_evidence() {
    let parent = tempfile::tempdir().unwrap();
    let config = config(parent.path());
    drop(
        FirstCounter::create(config.clone(), INCARNATION, CAP, MINUTE)
            .await
            .unwrap(),
    );
    let dir = config.data_dir.join(DIRECTORY);
    fs::hard_link(dir.join(HEAD), parent.path().join("alias")).unwrap();
    let speculative = raw_segment(&config, 0);
    fs::write(&speculative, b"unpublished").unwrap();
    fs::write(dir.join(STAGING), b"partial head").unwrap();
    assert!(
        FirstCounter::resume(config, INCARNATION, CAP, MINUTE)
            .await
            .is_err()
    );
    assert_eq!(fs::read(dir.join(STAGING)).unwrap(), b"partial head");
    assert_eq!(fs::read(speculative).unwrap(), b"unpublished");
}

/// Scenario: An idle wakeup admits its cutoff but checkpoint staging fails; the writer resumes after the clock moves backwards.
/// Guarantees: Recovery publishes the recorded empty minute without a second marker; only the checked head controls visibility.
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
    let reader = instance.bind_reader(std::num::NonZeroU16::MIN).unwrap();
    fs::create_dir(&tmp).unwrap();
    assert!(instance.on_wakeup(2 * MINUTE).await.is_err());
    assert_eq!(
        instance.journal.accepted_through().unwrap(),
        Some(InputOrdinal::FIRST)
    );
    assert!(instance.checkpoint().is_err());
    assert!(matches!(
        reader.try_pin(None),
        Err(JournalError::PublicationUnresolved)
    ));
    drop(instance);
    fs::remove_dir(&tmp).unwrap();
    fs::write(&tmp, b"partial checkpoint").unwrap();
    let mut instance = FirstCounter::resume(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    assert!(instance.checkpoint().unwrap().is_none());
    assert_eq!(instance.wakeup_delay(MINUTE).unwrap(), Duration::ZERO);
    let sealed = instance.on_wakeup(MINUTE).await.unwrap().unwrap();
    assert_eq!(sealed.processed_through, InputOrdinal::FIRST);
    assert!(sealed.by_service.is_empty());
    assert_eq!(
        instance.journal.accepted_through().unwrap(),
        Some(InputOrdinal::FIRST)
    );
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

/// Scenario: A v1 or v2 inline first-minute head has early input and publication of its range-backed successor is interrupted before rename.
/// Guarantees: The inline head stays authoritative on failure; a retry migrates both cuts together and recovers the early delta exactly once after restart.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn upgrade_first_minute_after_failed_successor() {
    for profile in [LEGACY_PROFILE, PROFILE] {
        upgrade_inline(profile).await;
    }
}

async fn upgrade_inline(profile: &str) {
    let parent = tempfile::tempdir().unwrap();
    let config = config(parent.path());
    let dir = config.data_dir.join(DIRECTORY);
    let mut journal = InputJournal::create(config.clone(), INCARNATION, CAP)
        .await
        .unwrap();
    let _group = journal
        .admit(vec![
            LocalInput::Metrics(fixture()),
            cutoff(),
            LocalInput::Cutoff {
                boundary_unix_nano: 3 * MINUTE,
            },
        ])
        .await
        .unwrap();
    journal.engine.flush().await.unwrap();
    fs::create_dir(&dir).unwrap();
    let commit = if profile == LEGACY_PROFILE {
        r#"{"First":{"ordinal":2,"segment":0,"bundle":1}}"#
    } else {
        r#"{"Sealed":{"sequence":1,"cutoff":{"ordinal":2,"segment":0,"bundle":1},"replay_from":{"ordinal":1,"segment":0,"bundle":0},"late_points":0}}"#
    };
    let header =
        format!(r#"{{"incarnation":{INCARNATION},"epoch_start":{MINUTE},"commit":{commit}}}"#);
    let fingerprint = *blake3::hash(header.as_bytes()).as_bytes();
    let mut columns: Vec<arrow::array::ArrayRef> = vec![
        Arc::new(StringArray::from(vec!["api", "db"])),
        Arc::new(Int64Array::from(vec![7, 11])),
    ];
    let fields = if profile == LEGACY_PROFILE {
        LEGACY_FIELDS.clone()
    } else {
        columns.push(columns[1].clone());
        FIELDS.clone()
    };
    let schema = Schema::new_with_metadata(fields, HashMap::from([(profile.into(), header)]));
    let rows = RecordBatch::try_new(Arc::new(schema), columns).unwrap();
    let mut segment = OpenSegment::new();
    let _ = segment.append(&HeadBundle(rows, fingerprint)).unwrap();
    let _ = SegmentWriter::new(SegmentSeq::new(1), false)
        .write_segment(dir.join(HEAD), segment)
        .await
        .unwrap();
    drop(journal);
    let inline = fs::read(dir.join(HEAD)).unwrap();
    let mut instance = FirstCounter::resume(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    fs::create_dir(dir.join(STAGING)).unwrap();
    assert!(instance.evaluate_next().await.is_err());
    drop(instance);
    assert_eq!(fs::read(dir.join(HEAD)).unwrap(), inline);
    fs::remove_dir(dir.join(STAGING)).unwrap();
    let mut instance = FirstCounter::resume(config.clone(), INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    assert_eq!(instance.checkpoint().unwrap().unwrap().sequence, 1);
    let second = instance.evaluate_next().await.unwrap().unwrap();
    assert_eq!(
        second
            .point("api", CounterTemporality::Delta)
            .unwrap()
            .value,
        2
    );
    assert_eq!(
        second
            .point("api", CounterTemporality::Cumulative)
            .unwrap()
            .value,
        9
    );
    let first = instance.checkpoint_at(NonZeroU64::MIN).unwrap().unwrap();
    assert_eq!(first.by_service["api"], 7);
    drop(instance);
    let mut resumed = FirstCounter::resume(config, INCARNATION, CAP, MINUTE)
        .await
        .unwrap();
    assert!(resumed.evaluate_next().await.unwrap().is_none());
    assert_eq!(resumed.checkpoint().unwrap().unwrap().sequence, 2);
    let reader = resumed.bind_reader(std::num::NonZeroU16::MIN).unwrap();
    let first = reader
        .try_pin(Some(CounterCommit {
            incarnation: INCARNATION,
            sequence: NonZeroU64::MIN,
        }))
        .unwrap()
        .unwrap();
    assert!(first.snapshot(CounterTemporality::Delta).is_ok());
    assert!(
        first
            .intermediate_snapshot(CounterTemporality::Delta)
            .is_err()
    );
    drop(first);
    assert!(
        reader
            .try_pin(None)
            .unwrap()
            .unwrap()
            .intermediate_snapshot(CounterTemporality::Delta)
            .is_ok()
    );
}
