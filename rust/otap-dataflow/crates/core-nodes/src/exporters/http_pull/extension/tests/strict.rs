// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::processors::metrics_integrator::{
    LocalInput, METRICS_INTEGRATOR_FACTORY, METRICS_INTEGRATOR_URN, ServiceCounterReader,
    StrictServiceConfig,
};
use arrow::array::AsArray;
use arrow::datatypes::Int64Type;
use arrow_ipc::reader::StreamReader;
use otel_arrow_dfe_channel::mpsc::Channel;
use otel_arrow_dfe_config::node::{NodeKind, NodeUserConfig};
use otel_arrow_dfe_engine::{
    Interests,
    capability::registry::Capabilities,
    config::ProcessorConfig,
    context::ControllerContext,
    control::{PipelineCompletionMsg, pipeline_completion_msg_channel},
    local::message::LocalReceiver,
    message::{Message, Receiver},
    node::NodeWithPDataReceiver,
    state_dir::StateDirectory,
    testing::{processor::TestContext, test_node, test_pipeline_runtime_services},
};
use otel_arrow_dfe_otap::pdata::OtapPdata;
use otel_arrow_dfe_pdata::{
    otap::OtapArrowRecords,
    proto::opentelemetry::{
        common::v1::{AnyValue, KeyValue, any_value},
        metrics::v1::{metric, number_data_point},
    },
    testing::{fixtures::metrics_sum_with_full_resource_and_scope, round_trip::encode_metrics},
};
use otel_arrow_dfe_telemetry::{registry::TelemetryRegistryHandle, reporter::MetricsReporter};
use std::{fs, os::unix::fs::PermissionsExt, sync::Arc, time::Duration};

const MINUTE: u64 = 60_000_000_000;
const CAP: u64 = 256 << 20;

fn data(instance: &str, end: u64, n: i64) -> OtapArrowRecords {
    let mut data = metrics_sum_with_full_resource_and_scope();
    let r = &mut data.resource_metrics[0];
    r.resource.as_mut().unwrap().attributes =
        [("service.name", "api"), ("service.instance.id", instance)]
            .into_iter()
            .map(|(key, value)| KeyValue {
                key: key.into(),
                value: Some(AnyValue {
                    value: Some(any_value::Value::StringValue(value.into())),
                }),
            })
            .collect();
    let m = &mut r.scope_metrics[0].metrics[0];
    m.name = "calls".into();
    m.unit = "1".into();
    let Some(metric::Data::Sum(sum)) = &mut m.data else {
        panic!("expected cumulative sum")
    };
    sum.data_points.truncate(1);
    let p = &mut sum.data_points[0];
    p.start_time_unix_nano = MINUTE;
    p.time_unix_nano = end;
    p.value = Some(number_data_point::Value::AsInt(n));
    encode_metrics(&data)
}

fn input(instance: &str, end: u64, n: i64) -> LocalInput {
    let OtapArrowRecords::Metrics(metrics) = data(instance, end, n) else {
        unreachable!()
    };
    LocalInput::Metrics(metrics)
}

async fn start(
    root: &StateDirectory,
    services: &PipelineRuntimeServices,
    config: &Value,
) -> Result<TestContext<OtapPdata>, Error> {
    let pipeline = ControllerContext::new(TelemetryRegistryHandle::new())
        .with_state_directory(root.clone())
        .pipeline_context_with("g".into(), "p".into(), 0, 1, 0)
        .with_node_context(
            "record".into(),
            METRICS_INTEGRATOR_URN.into(),
            NodeKind::Processor,
            Default::default(),
        );
    let node = test_node("record");
    let mut wrapper = (METRICS_INTEGRATOR_FACTORY.create)(
        pipeline,
        node.clone(),
        Arc::new(NodeUserConfig::with_user_config(
            METRICS_INTEGRATOR_URN.into(),
            config.clone(),
        )),
        &ProcessorConfig::new("record"),
        &Capabilities::empty(),
    )
    .unwrap();
    let (_tx, rx) = Channel::new(1);
    wrapper
        .set_pdata_receiver(node, Receiver::Local(LocalReceiver::mpsc(rx)))
        .unwrap();
    let (_rx, reporter) = MetricsReporter::create_new_and_receiver(4);
    wrapper
        .prepare_runtime(reporter, Interests::empty(), services.clone())
        .await
        .map(TestContext::new)
}

async fn wake(ctx: &mut TestContext<OtapPdata>) {
    let due = ctx
        .next_local_control_deadline()
        .expect("cutoff driver is armed");
    let msg = ctx.take_due_local_control(due).unwrap();
    ctx.process(Message::Control(msg)).await.unwrap();
}

async fn read(addr: SocketAddr) -> (String, i64, bool) {
    let reply = get(addr, "/coverage", "application/vnd.apache.arrow.stream").await;
    assert!(reply.starts_with(b"HTTP/1.1 200 "));
    let split = reply.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
    let mut stream = StreamReader::try_new(&reply[split..], None).unwrap();
    let rows = stream.next().unwrap().unwrap();
    assert!(stream.next().is_none());
    assert_eq!(rows.num_rows(), 1);
    (
        rows.schema_ref().metadata()["commit_sequence"].clone(),
        rows.column_by_name("int_value")
            .unwrap()
            .as_primitive::<Int64Type>()
            .value(0),
        rows.column_by_name("uncertain")
            .unwrap()
            .as_boolean()
            .value(0),
    )
}

/// Scenario: The sample pipeline reopens a named writer with a pending timeout cutoff, admits a returning writer through the registered processor, and serves both cuts through its configured HTTP extension.
/// Guarantees: Startup cannot provision or change the epoch/clock policy, malformed input is permanently NACKed without an ordinal, and the recovered uncertain 123 and later 127 reach Arrow clients without an OTLP fallback.
#[tokio::test]
async fn configured_service_coverage_follows_the_registered_writer() {
    let parent = tempfile::tempdir_in(
        std::env::var_os("OTAP_STATE_DIR_TEST_PARENT")
            .or_else(|| std::env::var_os("HOME"))
            .unwrap(),
    )
    .unwrap();
    fs::set_permissions(parent.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let root = StateDirectory::provision(&parent.path().join("state")).unwrap();
    let services = test_pipeline_runtime_services();
    let p = coverage_pipeline();
    let mut config = p["nodes"]["record"]["config"].clone();
    config["epoch_start_unix_nano"] = json!(MINUTE);
    let http = || {
        let mut v = p["extensions"]["snapshot"]["config"].clone();
        v["listening_addr"] = json!("127.0.0.1:0");
        Config::parse(&v).unwrap()
    };
    assert!(start(&root, &services, &config).await.is_err());
    assert!(!root.path().join("metrics_integrator.services").exists());
    let spec: StrictServiceConfig =
        serde_json::from_value(config["strict_service"].clone()).unwrap();
    let mut writer = spec
        .provision_in(&root, "services", 44, CAP, MINUTE, 1)
        .await
        .unwrap();
    assert!(
        writer
            .admit(
                vec![LocalInput::Cutoff {
                    boundary_unix_nano: MINUTE + 1
                }],
                1
            )
            .await
            .is_err()
    );
    let _ = writer
        .admit(
            vec![input("a", 2 * MINUTE, 100), input("b", 2 * MINUTE, 20)],
            100,
        )
        .await
        .unwrap();
    let _ = writer
        .admit(vec![input("a", 3 * MINUTE, 103)], 30_000_000_090)
        .await
        .unwrap();
    let _ = writer
        .admit(
            vec![LocalInput::Cutoff {
                boundary_unix_nano: 3 * MINUTE,
            }],
            60_000_000_100,
        )
        .await
        .unwrap();
    drop(writer);
    for (field, v) in [
        ("/epoch_start_unix_nano", json!(2 * MINUTE)),
        ("/strict_service/inactivity_timeout", json!("1s")),
        ("/strict_service/name", json!("other")),
    ] {
        let mut wrong = config.clone();
        *wrong.pointer_mut(field).unwrap() = v;
        assert!(start(&root, &services, &wrong).await.is_err());
        assert!(
            services
                .snapshot_readers()
                .resolve::<ServiceCounterReader>("services")
                .unwrap()
                .is_none()
        );
    }
    let mut ctx = start(&root, &services, &config).await.unwrap();
    let (tx, mut completions) = pipeline_completion_msg_channel(4);
    ctx.set_pipeline_completion_sender(tx);
    let mut wrong = declaration();
    wrong["routes"][0]["source"]["instance"] = json!("services");
    assert!(
        matches!(Config::parse(&wrong).unwrap().bind(&services, "snap".into()).err(), Some(Error::ExtensionService { source, .. })
        if matches!(source.downcast_ref::<SnapshotHttpError>(), Some(SnapshotHttpError::ReaderBinding(_))))
    );
    let (addr, run) = http().bind(&services, "snap".into()).unwrap();
    let client = async {
        assert!(
            get(addr, "/coverage", "*/*")
                .await
                .starts_with(b"HTTP/1.1 204 ")
        );
        wake(&mut ctx).await;
        assert_eq!(read(addr).await, ("1".into(), 123, true));
        assert!(
            ctx.next_local_control_deadline().is_none(),
            "fully idle writer must preserve its raw cutoff budget"
        );
        assert!(
            get(addr, "/coverage", "application/x-protobuf")
                .await
                .starts_with(b"HTTP/1.1 406 ")
        );
        for value in [-1, 24] {
            let pdata = OtapPdata::new_default(data("b", 4 * MINUTE, value).into())
                .test_subscribe_to(Interests::ACKS | Interests::NACKS, Default::default(), 11);
            ctx.process(Message::PData(pdata)).await.unwrap();
            match completions.try_recv().unwrap() {
                PipelineCompletionMsg::DeliverNack { nack } if value < 0 => assert!(nack.permanent),
                PipelineCompletionMsg::DeliverAck { .. } if value == 24 => (),
                _ => panic!("unexpected admission outcome"),
            }
        }
        assert_eq!(read(addr).await, ("1".into(), 123, true));
        wake(&mut ctx).await;
        let (seq, total, _) = read(addr).await;
        assert_eq!((seq.as_str(), total), ("2", 127));
        drop(ctx);
        assert!(
            get(addr, "/coverage", "*/*")
                .await
                .starts_with(b"HTTP/1.1 503 ")
        );
    };
    tokio::select! {
        result = run => panic!("listener exited during coverage reads: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(60), client) => result.expect("service coverage exchange timed out"),
    }
    assert!(http().bind(&services, "snap".into()).is_err());
    let writer = spec
        .resume_in(&root, "services", 44, CAP, MINUTE)
        .await
        .unwrap();
    assert_eq!(
        writer
            .snapshot(None)
            .unwrap()
            .unwrap()
            .window
            .closing_cut
            .0
            .get(),
        7
    );
}
