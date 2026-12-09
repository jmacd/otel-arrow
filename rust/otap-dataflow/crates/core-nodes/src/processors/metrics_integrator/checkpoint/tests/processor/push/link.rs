// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::exporters::otap_exporter::OTAPExporter;
use otel_arrow_dfe_engine::{
    config::ExporterConfig,
    control::{Controllable, runtime_ctrl_msg_channel},
    exporter::ExporterWrapper,
    shared::{message::SharedSender, receiver::EffectHandler},
    testing::test_pipeline_ctx,
};
use otel_arrow_dfe_otap::grpc::otap::{
    ack::RouteResponse,
    server::{ArrowMetricsServiceImpl, OtapStreamTaskManager, Settings},
};
use otel_arrow_dfe_pdata::proto::opentelemetry::arrow::v1::arrow_metrics_service_server::ArrowMetricsServiceServer;
use tokio_stream::wrappers::TcpListenerStream;

/// Scenario: The live OTAP stream returns success after regional admission, but the edge restarts before recording that completion.
/// Guarantees: Retrying west's seven and delivering east's five through the ordinary exporter yields twelve; a matching wire receipt durably advances the edge cursor.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn wire_receipt_after_regional_admission() {
    // The exporter runs on a LocalSet; real loopback I/O uses an OS-assigned
    // listener held throughout the test, not a probed port or a timed sleep.
    tokio::task::LocalSet::new()
        .run_until(async {
            let parent = tempfile::tempdir().unwrap();
            let cfg = config(parent.path());
            let west = seed(cfg.clone(), "west", b"requests:3:4|c|#service:api").await;
            let dir = tempfile::tempdir().unwrap();
            let mut region = CounterRule::RegionalRequestsByService
                .create(config(dir.path()), 1, CAP, EPOCH)
                .await
                .unwrap();
            let reader = region.bind_reader(NonZeroU16::MIN).unwrap();
            let (mut region, mut replies) = context(
                with_clock(
                    region,
                    Duration::ZERO,
                    || UNIX_EPOCH + Duration::from_nanos(EPOCH + 5 * MINUTE),
                    None,
                )
                .unwrap(),
            )
            .await;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let (runtime_tx, _runtime_rx) = runtime_ctrl_msg_channel(16);
            let (_metrics_rx, reporter) = MetricsReporter::create_new_and_receiver(16);
            let (tx, mut incoming) = tokio::sync::mpsc::channel(1);
            let handler = EffectHandler::new(
                test_node("receive"),
                HashMap::from([("out".into(), SharedSender::mpsc(tx))]),
                Some("out".into()),
                runtime_tx.clone(),
                reporter.clone(),
                test_pipeline_runtime_services(),
            );
            let tasks = OtapStreamTaskManager::new();
            let service = ArrowMetricsServiceImpl::new(
                handler,
                &Settings {
                    response_stream_channel_size: 1,
                    max_concurrent_requests: 1,
                    max_concurrent_requests_per_stream: 1,
                    wait_for_result: true,
                    admission_state: Default::default(),
                    receiver_metrics: None,
                    stream_tasks: tasks.clone(),
                },
            );
            let slots = service.state().unwrap();
            let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
            let server = tonic::transport::Server::builder()
                .add_service(ArrowMetricsServiceServer::new(service))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stopped.await;
                });

            let exporter_node = test_node("forward");
            let mut exporter = ExporterWrapper::local(
                OTAPExporter::from_config(
                    test_pipeline_ctx().0,
                    &serde_json::json!({
                        "grpc_endpoint":endpoint,"compression_method":"none","streams_per_signal":1
                    }),
                )
                .unwrap(),
                exporter_node.clone(),
                Arc::new(NodeUserConfig::new_exporter_config("exporter:otap")),
                &ExporterConfig::new("forward"),
            );
            let ctrl = exporter.control_sender();
            let (tx, rx) = Channel::new(1);
            exporter
                .set_pdata_receiver(exporter_node, Receiver::Local(LocalReceiver::mpsc(rx)))
                .unwrap();
            let (wire_tx, mut wire_rx) = pipeline_completion_msg_channel(2);
            let run = async {
                let result = exporter
                    .start(
                        runtime_tx,
                        wire_tx,
                        reporter,
                        Interests::empty(),
                        test_pipeline_runtime_services(),
                    )
                    .await;
                tasks.close();
                tasks.cancel();
                stop.send(()).expect("serving future still open");
                result.unwrap()
            };
            let scenario = async {
                let clock = Rc::new(Cell::new(EPOCH + MINUTE));
                let mut first = Some(west);
                for attempt in 0..3 {
                    let writer = match attempt {
                        0 => first.take().unwrap(),
                        1 => FirstCounter::resume(cfg.clone(), INCARNATION, CAP, EPOCH)
                            .await
                            .unwrap(),
                        _ => {
                            seed(
                                QuiverConfig::builder()
                                    .data_dir(parent.path().join("east"))
                                    .build()
                                    .unwrap(),
                                "east",
                                b"requests:5|c|#service:api",
                            )
                            .await
                        }
                    };
                    let (mut edge, out, _) = start(writer, &clock).await;
                    tick(&mut edge).await.unwrap();
                    tx.send(out.try_recv().unwrap()).unwrap();
                    region
                        .process(Message::PData(
                            incoming.recv().await.expect("receiver decoded push"),
                        ))
                        .await
                        .unwrap();
                    let PipelineCompletionMsg::DeliverAck { ack } = replies.try_recv().unwrap()
                    else {
                        panic!("regional admission failed")
                    };
                    let (_, ack) = next_ack(ack).unwrap();
                    assert!(matches!(
                        slots.route_response(ack.unwind.route.calldata, Ok(())),
                        RouteResponse::Sent
                    ));
                    let PipelineCompletionMsg::DeliverAck { ack } = wire_rx.recv().await.unwrap()
                    else {
                        panic!("exporter did not receive success")
                    };
                    if attempt != 0 {
                        edge.process(Message::Control(NodeControlMsg::Ack(
                            next_ack(ack).unwrap().1,
                        )))
                        .await
                        .unwrap();
                    }
                }
                tick(&mut region).await.unwrap();
                let cut = reader
                    .try_pin(None)
                    .unwrap()
                    .unwrap()
                    .snapshot(CounterTemporality::Delta)
                    .unwrap();
                let body =
                    otel_arrow_dfe_pdata::testing::round_trip::decode_metrics(cut.metrics.into());
                use otel_arrow_dfe_pdata::proto::opentelemetry::metrics::v1::{
                    metric, number_data_point,
                };
                let Some(metric::Data::Sum(sum)) =
                    &body.resource_metrics[0].scope_metrics[0].metrics[0].data
                else {
                    panic!("expected a sum")
                };
                assert_eq!(
                    sum.data_points[0].value,
                    Some(number_data_point::Value::AsInt(12))
                );
                assert!(
                    FirstCounter::resume(cfg, INCARNATION, CAP, EPOCH)
                        .await
                        .unwrap()
                        .push_next()
                        .unwrap()
                        .is_none()
                );
                ctrl.send(NodeControlMsg::Shutdown {
                    deadline: std::time::Instant::now() + Duration::from_secs(60),
                    reason: "completed push".into(),
                })
                .await
                .unwrap();
            };
            tokio::time::timeout(Duration::from_secs(120), async {
                let (served, _, ()) = tokio::join!(server, run, scenario);
                served.unwrap();
                tasks.wait().await;
            })
            .await
            .expect("OTAP delivery, replay and shutdown should complete");
        })
        .await;
}
