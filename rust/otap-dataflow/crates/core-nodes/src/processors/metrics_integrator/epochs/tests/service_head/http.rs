// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{Double, Integer, cutoff, known, provision};
use crate::exporters::http_pull::{ServiceCounterRoute, SnapshotHttpError};
use crate::processors::metrics_integrator::JournalError;
use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::Float64Type;
use arrow_ipc::reader::StreamReader;
use http::{Request, StatusCode};
use std::{
    io::Cursor,
    net::SocketAddr,
    num::{NonZeroU16, NonZeroU32, NonZeroUsize},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

const IPC: &str = "application/vnd.apache.arrow.stream";

fn decode(bytes: &[u8]) -> RecordBatch {
    let mut ipc = StreamReader::try_new(Cursor::new(bytes), None).unwrap();
    let batch = ipc.next().unwrap().unwrap();
    assert!(ipc.next().is_none());
    batch
}

async fn get(addr: SocketAddr, accept: &str) -> (String, Vec<u8>) {
    let mut client = TcpStream::connect(addr).await.unwrap();
    client
        .write_all(
            format!("GET /coverage HTTP/1.1\r\nHost: localhost\r\nAccept: {accept}\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut reply = Vec::new();
    let _ = client.read_to_end(&mut reply).await.unwrap();
    let split = reply.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
    let body = reply.split_off(split);
    (String::from_utf8(reply).unwrap().to_ascii_lowercase(), body)
}

/// Scenario: A running loopback route is bound before genesis is published, serves an empty commit, then sees a missing writer and its same-epoch return before the publisher closes.
/// Guarantees: GETs carry one decodable, public Arrow table at the committed token, including uncertain 123 and recovered 127; ordinary metric formats cannot lose the uncertainty flag.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn serves_committed_coverage_over_loopback() {
    let (_dir, _, mut writer) = provision().await;
    let reader = writer.bind_reader(NonZeroU16::MIN).unwrap();
    let route = ServiceCounterRoute::bind("/coverage", reader, NonZeroUsize::new(1 << 16).unwrap())
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let client = async move {
        let (headers, body) = get(addr, IPC).await;
        assert!(headers.starts_with("http/1.1 204 ") && body.is_empty());
        let _ = writer.admit(vec![cutoff(12)], 100).await.unwrap();
        let _ = writer.publish_next().await.unwrap().unwrap();
        let (headers, body) = get(addr, IPC).await;
        assert!(headers.starts_with("http/1.1 200 "));
        let empty = decode(&body);
        assert_eq!(empty.num_rows(), 0);
        assert_eq!(empty.schema_ref().metadata()["commit_sequence"], "1");

        let _ = writer
            .admit(
                vec![
                    known("api", "a", 20, Double(100.0)),
                    known("api", "b", 20, Double(20.0)),
                ],
                101,
            )
            .await
            .unwrap();
        let _ = writer
            .admit(vec![known("api", "a", 30, Double(103.0))], 108)
            .await
            .unwrap();
        let _ = writer.admit(vec![cutoff(30)], 111).await.unwrap();
        let _ = writer.publish_next().await.unwrap().unwrap();
        let (headers, body) = get(addr, "application/x-protobuf, text/plain").await;
        assert!(headers.starts_with("http/1.1 406 ") && body.is_empty());
        let (headers, body) = get(addr, IPC).await;
        assert!(
            headers
                .lines()
                .any(|h| h == "content-type: application/vnd.apache.arrow.stream")
        );
        let missing = decode(&body);
        assert_eq!(missing.schema_ref().metadata()["commit_sequence"], "2");
        assert_eq!(
            missing
                .column_by_name("double_value")
                .unwrap()
                .as_primitive::<Float64Type>()
                .value(0),
            123.0
        );
        assert!(
            missing
                .column_by_name("uncertain")
                .unwrap()
                .as_boolean()
                .value(0)
        );
        let _ = writer
            .admit(vec![known("api", "b", 35, Double(24.0)), cutoff(35)], 114)
            .await
            .unwrap();
        let recovered = writer
            .publish_next()
            .await
            .unwrap()
            .unwrap()
            .service_rows()
            .clone();
        let (_, body) = get(addr, IPC).await;
        assert_eq!(decode(&body), recovered);
        assert_eq!(
            recovered
                .column_by_name("double_value")
                .unwrap()
                .as_primitive::<Float64Type>()
                .value(0),
            127.0
        );
        assert!(
            !recovered
                .column_by_name("uncertain")
                .unwrap()
                .as_boolean()
                .value(0)
        );
        drop(writer);
        let (headers, body) = get(addr, IPC).await;
        assert!(headers.starts_with("http/1.1 503 ") && body.is_empty());
    };
    tokio::select! {
        result = route.serve_loopback(listener, NonZeroU16::MIN, NonZeroU32::new(60_000).unwrap()) =>
            panic!("loopback listener exited before the client: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(60), client) => result.expect("loopback exchange timed out"),
    }
}

/// Scenario: Two routes share one pin slot at the same commit, with different byte budgets. A caller retains a response buffer while the writer advances and closes.
/// Guarantees: Failed encodes release their pin; cached bytes respect exact limits, requests negotiate before pinning, and an outstanding body stays on its original commit.
#[tokio::test]
#[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
async fn byte_caps_and_leases_apply_to_cached_responses() {
    let (_dir, _, mut writer) = provision().await;
    let reader = writer.bind_reader(NonZeroU16::MIN).unwrap();
    assert!(writer.bind_reader(NonZeroU16::new(2).unwrap()).is_err());
    let route = |limit| {
        ServiceCounterRoute::bind(
            "/coverage",
            reader.clone(),
            NonZeroUsize::new(limit).unwrap(),
        )
        .unwrap()
    };
    let req = Request::get("/coverage").body(()).unwrap();
    let _ = writer
        .admit(vec![known("api", "a", 20, Integer(0)), cutoff(20)], 101)
        .await
        .unwrap();
    let token = writer.publish_next().await.unwrap().unwrap().commit;
    assert!(matches!(
        route(1).respond(&req),
        Err(SnapshotHttpError::Projection(_))
    ));
    let wide = route(65536);
    let length = wide.respond(&req).unwrap().body().len();
    assert!(matches!(
        route(length - 1).respond(&req),
        Err(SnapshotHttpError::Projection(_))
    ));
    let exact = route(length);
    let response = exact.respond(&req).unwrap();
    let held = response.body().clone();
    drop(response);
    assert_eq!(
        wide.respond(&req).unwrap_err().response().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let ordinary = Request::get("/coverage")
        .header("Accept", "text/plain")
        .body(())
        .unwrap();
    assert_eq!(
        wide.respond(&ordinary).unwrap().status(),
        StatusCode::NOT_ACCEPTABLE
    );
    let _ = writer
        .admit(vec![cutoff(30), cutoff(40)], 112)
        .await
        .unwrap();
    let _ = writer.publish_next().await.unwrap().unwrap();
    let _ = writer.publish_next().await.unwrap().unwrap();
    assert!(matches!(
        reader.try_pin(Some(token)),
        Err(JournalError::HistoryExpired { .. })
    ));
    drop(writer);
    assert!(matches!(
        reader.try_pin(None),
        Err(JournalError::ReaderClosed)
    ));
    assert_eq!(
        decode(&held).schema_ref().metadata()["commit_sequence"],
        "1"
    );
}
