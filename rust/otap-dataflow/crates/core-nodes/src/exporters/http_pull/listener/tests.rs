// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::exporters::http_pull::SnapshotHttpError;
use otel_arrow_dfe_config::SignalType;
use otel_arrow_dfe_pdata::otap::OtapArrowRecords;
use otel_arrow_dfe_pdata::proto::opentelemetry::metrics::v1::MetricsData;
use otel_arrow_dfe_pdata::testing::{
    fixtures::metrics_sum_with_full_resource_and_scope, round_trip,
};
use otel_arrow_dfe_pdata_codec::{CodecService, PdataEncoding};
use prost::Message;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};
use tokio::net::TcpStream;
use tokio::time::{advance, timeout};

const GET: &[u8] = b"GET /snapshot HTTP/1.1\r\nHost: localhost\r\n\r\n";

struct Source {
    records: OtapArrowRecords,
    reads: Cell<usize>,
    // Strong references identify live, Send-capable leases without a global counter.
    pin: Arc<()>,
}

impl SnapshotSource for Source {
    type Lease = Arc<()>;

    fn signal(&self) -> SignalType {
        SignalType::Metrics
    }

    fn latest(&self) -> Result<Option<(OtapArrowRecords, Self::Lease)>, SnapshotHttpError> {
        self.reads.set(self.reads.get() + 1);
        Ok(Some((self.records.clone(), self.pin.clone())))
    }
}

fn data() -> MetricsData {
    let mut data = metrics_sum_with_full_resource_and_scope();
    // Keep the body larger than the stalled client's entire write window.
    data.resource_metrics[0].scope_metrics[0].metrics[0].description = "x".repeat(256);
    data
}

fn route() -> SnapshotRoute<Source> {
    SnapshotRoute::bind(
        "/snapshot",
        Source {
            records: round_trip::encode_metrics(&data()),
            reads: Cell::new(0),
            pin: Arc::new(()),
        },
        CodecService::new().unwrap(),
        &[("application/x-protobuf", PdataEncoding::OTLP)],
        NonZeroUsize::new(4096).unwrap(),
    )
    .unwrap()
}

async fn exchange(addr: SocketAddr, request: &[u8]) -> Vec<u8> {
    let mut socket = TcpStream::connect(addr).await.unwrap();
    socket.write_all(request).await.unwrap();
    let mut reply = Vec::new();
    let _ = socket.read_to_end(&mut reply).await.unwrap();
    reply
}

fn check_snapshot(reply: &[u8]) {
    let head = reply.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let headers = str::from_utf8(&reply[..head]).unwrap().to_ascii_lowercase();
    assert!(headers.starts_with("http/1.1 200 "));
    assert!(
        headers
            .lines()
            .any(|h| h == "content-type: application/x-protobuf")
    );
    let decoded = MetricsData::decode(&reply[head + 4..]).unwrap();
    assert_eq!(
        decoded.resource_metrics[0].scope_metrics[0].metrics,
        data().resource_metrics[0].scope_metrics[0].metrics
    );
}

async fn read_body_start(socket: &mut DuplexStream) {
    let mut end = [0; 4];
    while end != *b"\r\n\r\n" {
        end.rotate_left(1);
        end[3] = socket.read_u8().await.expect("incomplete response headers");
    }
    let _ = socket.read_u8().await.expect("expected a protobuf body");
}

/// Scenario: A loopback client sends a GET with a body, then pipelines two snapshot GETs on a new socket.
/// Guarantees: Only one snapshot is read, its complete protobuf representation reaches the client, and the server closes the connection.
#[tokio::test]
async fn serves_one_complete_snapshot_per_connection() {
    let route = route();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let client = async {
        let invalid = exchange(
            addr,
            b"GET /snapshot HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1\r\n\r\nx",
        )
        .await;
        assert!(invalid.starts_with(b"HTTP/1.1 400 "));
        let reply = exchange(addr, &[GET, GET].concat()).await;
        check_snapshot(&reply);
    };
    tokio::select! {
        result = route.serve_loopback(listener, NonZeroU16::MIN, NonZeroU32::new(60_000).unwrap()) =>
            panic!("listener exited before the client finished: {result:?}"),
        result = timeout(Duration::from_secs(60), client) => result.expect("client did not receive EOF"),
    }
    assert_eq!(route.source.reads.get(), 1);
    assert_eq!(Arc::strong_count(&route.source.pin), 1);
}

/// Scenario: At a one-connection limit, the first client completes its headers late and then stops reading mid-response.
/// Guarantees: That socket holds the only slot and lease until its original accept deadline; the queued client then receives a complete snapshot.
#[tokio::test(start_paused = true)]
async fn accept_deadline_covers_headers_and_blocked_writes() {
    let route = route();
    let (mut slow, first) = duplex(64);
    let (mut healthy, second) = duplex(4096);
    slow.write_all(&GET[..GET.len() - 2]).await.unwrap();
    healthy.write_all(GET).await.unwrap();
    let accepted = Cell::new(0);
    let incoming =
        stream::iter([Ok(first), Ok(second)]).inspect_ok(|_| accepted.set(accepted.get() + 1));
    let budget = Duration::from_secs(10);
    let mut server = Box::pin(route.serve_connections(incoming, NonZeroU16::MIN, budget));
    assert!(futures::poll!(&mut server).is_pending());
    assert_eq!((accepted.get(), route.source.reads.get()), (1, 0));

    advance(Duration::from_secs(9)).await;
    slow.write_all(b"\r\n").await.unwrap();
    tokio::select! {
        result = &mut server => panic!("server ended before the blocked write: {result:?}"),
        () = read_body_start(&mut slow) => {}
    }
    assert_eq!((accepted.get(), route.source.reads.get()), (1, 1));
    assert_eq!(Arc::strong_count(&route.source.pin), 2);

    advance(Duration::from_secs(1)).await;
    // This guard is well before the deadline a restarted timer would impose.
    timeout(Duration::from_secs(1), server)
        .await
        .expect("the deadline restarted after the headers")
        .unwrap();
    let mut reply = Vec::new();
    let _ = healthy.read_to_end(&mut reply).await.unwrap();
    check_snapshot(&reply);
    assert_eq!(route.source.reads.get(), 2);
    assert_eq!(Arc::strong_count(&route.source.pin), 1);
}

/// Scenario: A snapshot write stalls in a small duplex buffer, then either the peer disconnects or the owner drops the server.
/// Guarantees: Both cancellation paths drop the outstanding lease without waiting for the transport deadline.
#[tokio::test(start_paused = true)]
async fn cancelling_either_end_releases_the_pin() {
    let route = route();
    for peer_disconnect in [true, false] {
        let (mut client, socket) = duplex(64);
        client.write_all(GET).await.unwrap();
        let mut server = Box::pin(route.serve_connections(
            stream::iter([Ok(socket)]),
            NonZeroU16::MIN,
            Duration::from_secs(60),
        ));
        tokio::select! {
            result = &mut server => panic!("server ended before the blocked write: {result:?}"),
            () = read_body_start(&mut client) => {}
        }
        assert_eq!(Arc::strong_count(&route.source.pin), 2);
        if peer_disconnect {
            drop(client);
            timeout(Duration::from_secs(1), server)
                .await
                .expect("peer disconnect must not wait for the deadline")
                .unwrap();
        } else {
            drop(server);
        }
        assert_eq!(Arc::strong_count(&route.source.pin), 1);
    }
}
