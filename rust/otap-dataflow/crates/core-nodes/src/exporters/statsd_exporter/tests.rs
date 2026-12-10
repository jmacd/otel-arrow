// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::receivers::statsd_receiver::{CELL_NS, CounterIngress};
use otel_arrow_dfe_engine::{
    Interests,
    control::{PipelineCompletionMsg, pipeline_completion_msg_channel},
    testing::{
        exporter::{TestRuntime, create_exporter_from_factory},
        test_node, test_pipeline_ctx, test_pipeline_runtime_services,
    },
};
use otel_arrow_dfe_pdata::{OtapArrowRecords, OtlpProtoBytes, TryIntoWithOptions, otap::Metrics};
use otel_arrow_dfe_pdata_codec::OtapPayload;
use otel_arrow_dfe_telemetry::reporter::MetricsReporter;
use serde_json::json;
use std::{cell::Cell, net::IpAddr, time::Instant as StdInstant};

fn cell(packet: &[u8], peer: IpAddr, end: u64) -> Metrics {
    let mut ingress = CounterIngress::new(Dialect::DogStatsdV11);
    assert_eq!(
        ingress.observe(peer, end, packet).unwrap().accepted,
        packet.split(|&b| b == b'\n').count()
    );
    ingress.flush_next(end).unwrap().unwrap()
}

fn subscribed(payload: impl Into<OtapPayload>) -> OtapPdata {
    OtapPdata::new_default(payload.into()).test_subscribe_to(
        Interests::ACKS | Interests::NACKS | Interests::RETURN_DATA,
        Default::default(),
        11,
    )
}

/// Scenario: A registered exporter receives one DogStatsD cell as OTLP bytes, splits three tagged increments over two loopback packets, then receives an empty cell.
/// Guarantees: Both inputs are acknowledged, and a fresh receiver observes exactly the three increments with their original tags but its own receipt time and peer.
#[test]
fn sends_whole_lines_from_one_socket_and_acks_empty_without_sending() {
    let listener = std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let width = 2 * b"requests:7|c|#id:a".len() + 1;
    let exporter = create_exporter_from_factory(
        &STATSD_EXPORTER,
        json!({
            "endpoint": listener.local_addr().unwrap().to_string(),
            "dialect": "dogstatsd-v1.1",
            "max_datagram_bytes": width,
        }),
    )
    .unwrap();
    let batch = cell(
        b"requests:3:4|c|#id:a\nrequests:2|c|@0.5|#id:b\nrequests:0|c|#id:c",
        IpAddr::from([192, 0, 2, 7]),
        CELL_NS,
    );
    let encoded: OtlpProtoBytes = OtapArrowRecords::from(batch)
        .try_into_with_options(Default::default())
        .unwrap();
    let original = encoded.clone().into_bytes();
    TestRuntime::new()
        .set_exporter(exporter)
        .run_test(move |ctx| async move {
            ctx.send_pdata(subscribed(encoded)).await.unwrap();
            ctx.send_pdata(subscribed(OtapArrowRecords::Metrics(Metrics::default())))
                .await
                .unwrap();
            ctx.send_shutdown(StdInstant::now() + Duration::from_secs(60), "done")
                .await
                .unwrap();
        })
        .run_validation(move |mut ctx, result| async move {
            result.unwrap();
            let mut replies = ctx.take_pipeline_completion_receiver().unwrap();
            for count in [3, 0] {
                let PipelineCompletionMsg::DeliverAck { mut ack } = replies.try_recv().unwrap()
                else {
                    panic!("expected local transmission ACK")
                };
                assert_eq!(ack.accepted.num_items(), count);
                if count != 0 {
                    assert_eq!(ack.accepted.payload_ref().encoded_bytes(), Some(&original));
                }
            }
            assert!(replies.try_recv().is_err());
            let socket = UdpSocket::from_std(listener).unwrap();
            let mut buf = [0; 1024];
            let mut fresh = CounterIngress::new(Dialect::DogStatsdV11);
            let mut source = None;
            let mut sizes = Vec::new();
            let end = 3 * CELL_NS;
            for _ in 0..2 {
                let (n, addr) =
                    tokio::time::timeout(Duration::from_secs(60), socket.recv_from(&mut buf))
                        .await
                        .expect("missing StatsD datagram")
                        .unwrap();
                assert_eq!(addr.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
                assert_eq!(*source.get_or_insert(addr), addr);
                sizes.push(n);
                let counts = fresh.observe(addr.ip(), end, &buf[..n]).unwrap();
                assert_eq!(counts.accepted, buf[..n].split(|&b| b == b'\n').count());
            }
            sizes.sort_unstable();
            assert_eq!(sizes, [b"requests:7|c|#id:a".len(), width]);
            let expected = cell(
                b"requests:7|c|#id:a\nrequests:4|c|#id:b\nrequests:0|c|#id:c",
                Ipv4Addr::LOCALHOST.into(),
                end,
            );
            assert_eq!(fresh.flush_next(end).unwrap().unwrap(), expected);
        });
}

/// Scenario: An empty batch precedes an oversized line, a first-send error, a second-send timeout, and a short send.
/// Guarantees: Empty and invalid batches never call send; only failure before transmission is retryable, and NACKs preserve the requested input and confirmed-prefix accounting.
#[tokio::test(start_paused = true)]
async fn preflight_and_partial_sends_produce_distinct_completions() {
    let (pipeline, _) = test_pipeline_ctx();
    let mut exporter = StatsdExporter {
        config: Config::parse(
            &json!({"endpoint":"127.0.0.1:8125","dialect":"statsd","max_datagram_bytes":5}),
        )
        .unwrap(),
        boundary: ExporterMetrics::register(&pipeline),
        metrics: StatsdMetrics::register(&pipeline),
    };
    let (_rx, reporter) = MetricsReporter::create_new_and_receiver(1);
    let mut effects = EffectHandler::new(
        test_node("egress"),
        reporter,
        test_pipeline_runtime_services(),
    );
    let (tx, mut rx) = pipeline_completion_msg_channel(1);
    effects.set_pipeline_completion_msg_sender(tx);
    let plan = exporter.config.plan(&effects).unwrap();
    exporter
        .export(
            subscribed(OtapArrowRecords::Metrics(Metrics::default())),
            &effects,
            &plan,
            async |_| panic!("an empty projection must not send"),
        )
        .await
        .unwrap();
    assert!(matches!(
        rx.try_recv(),
        Ok(PipelineCompletionMsg::DeliverAck { .. })
    ));
    for (input, fail_at, short, expected_calls, permanent) in [
        (&b"a:1|c\nzz:2|c"[..], 0, false, 0, true),
        (&b"a:1|c\nb:2|c"[..], 0, false, 1, false),
        (&b"a:1|c\nb:2|c"[..], 1, false, 2, true),
        (&b"a:1|c\nb:2|c"[..], 0, true, 1, true),
    ] {
        let calls = Cell::new(0);
        let records: OtapArrowRecords = cell(input, Ipv4Addr::LOCALHOST.into(), CELL_NS).into();
        exporter
            .export(subscribed(records.clone()), &effects, &plan, async |p| {
                let i = calls.get();
                calls.set(i + 1);
                if i != fail_at {
                    Ok(p.len())
                } else if short {
                    Ok(1)
                } else if i == 1 {
                    std::future::pending().await
                } else {
                    Err(io::ErrorKind::WouldBlock.into())
                }
            })
            .await
            .unwrap();
        assert_eq!(calls.get(), expected_calls);
        let PipelineCompletionMsg::DeliverNack { nack } = rx.try_recv().unwrap() else {
            panic!("failed export was acknowledged")
        };
        assert_eq!(nack.permanent, permanent);
        assert_eq!(nack.refused.payload_ref().otap_ref(), Some(&records));
    }
    assert_eq!(exporter.metrics.datagrams_sent.get(), 1);
    assert_eq!(exporter.metrics.datagrams_failed.get(), 3);
    assert_eq!(exporter.metrics.batches_partial.get(), 2);
    assert_eq!(exporter.metrics.batches_rejected.get(), 1);
}

/// Scenario: A deployment names an unusable destination, an unknown dialect or a packet size outside the codec limit.
/// Guarantees: Both factory validation and construction reject the configuration without opening a socket.
#[test]
fn rejects_invalid_config_before_startup() {
    for (endpoint, dialect, max) in [
        ("0.0.0.0:8125", "statsd", 1200),
        ("[::1]:0", "statsd", 1200),
        ("127.0.0.1:8125", "auto", 1200),
        ("127.0.0.1:8125", "statsd", 0),
        ("127.0.0.1:8125", "dogstatsd-v1.1", 8193),
    ] {
        let raw = json!({"endpoint":endpoint,"dialect":dialect,"max_datagram_bytes":max});
        assert!((STATSD_EXPORTER.validate_config)(&raw).is_err());
        assert!(create_exporter_from_factory(&STATSD_EXPORTER, raw).is_err());
    }
}
