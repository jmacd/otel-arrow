// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{
    Result,
    store::{Cut, Reads},
};
use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::Int64Type;
use bytes::Bytes;
use futures::{Stream, StreamExt};
use http::{Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Empty, StreamBody};
use hyper::{body::Frame, service::service_fn};
use hyper_util::rt::TokioIo;
use parking_lot::Mutex;
use std::fmt::Write as _;
use std::io;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(super) const HEADER: &str = "# TYPE requests_total counter\n";

#[derive(Default)]
pub(super) struct Usage {
    live: AtomicUsize,
    pub(super) peak_text: AtomicUsize,
    // Hyper can poll on worker threads; this lock covers only measurement, never I/O.
    pub(super) reads: Mutex<Reads>,
}

// Bytes can outlive a body poll. Account the backing allocation and return its
// slot only after Hyper releases the last reference, including on cancellation.
struct TextFrame {
    text: String,
    usage: Arc<Usage>,
    _permit: OwnedSemaphorePermit,
}

impl Drop for TextFrame {
    fn drop(&mut self) {
        let _ = self
            .usage
            .live
            .fetch_sub(self.text.capacity(), Ordering::Relaxed);
    }
}

impl AsRef<[u8]> for TextFrame {
    fn as_ref(&self) -> &[u8] {
        self.text.as_bytes()
    }
}

fn render(
    batch: RecordBatch,
    first: bool,
    boundary_ms: u64,
    usage: Arc<Usage>,
    permit: OwnedSemaphorePermit,
) -> Result<Bytes> {
    let names = batch.column(0).as_string::<i32>();
    let values = batch.column(1).as_primitive::<Int64Type>();
    // Ten label bytes, up to 20 decimal bytes per number, plus fixed syntax.
    let text = String::with_capacity(batch.num_rows() * 80 + HEADER.len());
    let cap = text.capacity();
    let live = usage.live.fetch_add(cap, Ordering::Relaxed) + cap;
    let _ = usage.peak_text.fetch_max(live, Ordering::Relaxed);
    let mut frame = TextFrame {
        text,
        usage,
        _permit: permit,
    };
    if first {
        frame.text.push_str(HEADER);
    }
    for (name, value) in names.iter().zip(values.values()) {
        let name = name.ok_or("null service")?;
        if name.len() != 10 || !name.bytes().all(|c| c == b'-' || c.is_ascii_alphanumeric()) {
            return Err("unexpected fixture label".into());
        }
        writeln!(
            frame.text,
            "requests_total{{service=\"{name}\"}} {value} {boundary_ms}"
        )?;
    }
    Ok(Bytes::from_owner(frame))
}

fn frames(cut: Cut, usage: Arc<Usage>) -> impl Stream<Item = Result<Frame<Bytes>>> {
    let permits = Arc::new(Semaphore::new(2));
    let boundary_ms = cut.boundary_ms();
    cut.scan(None).enumerate().then(move |(i, loaded)| {
        let permits = permits.clone();
        let usage = usage.clone();
        async move {
            let (batch, cost) = loaded?;
            *usage.reads.lock() += cost;
            let permit = permits.acquire_owned().await?;
            let text = tokio::task::spawn_blocking(move || {
                render(batch, i == 0, boundary_ms, usage, permit)
            })
            .await??;
            Ok(Frame::data(text))
        }
    })
}

/// One real HTTP/1 exchange over a bounded in-process transport. The client
/// hashes incoming bytes incrementally rather than masking server buffering.
pub(super) async fn get(root: &Arc<TempDir>) -> Result<(blake3::Hash, usize, Arc<Usage>)> {
    let usage = Arc::new(Usage::default());
    let (client, server) = tokio::io::duplex(8192);
    let mut serve = hyper::server::conn::http1::Builder::new();
    let _ = serve.keep_alive(false);
    let handler = service_fn(|request: Request<hyper::body::Incoming>| {
        let root = root.clone();
        let usage = usage.clone();
        async move {
            if request.method() != http::Method::GET || request.uri().path() != "/metrics" {
                return Err(io::Error::other("expected fixture scrape"));
            }
            let cut = tokio::task::spawn_blocking(move || Cut::open(&root))
                .await
                .map_err(io::Error::other)?
                .map_err(io::Error::other)?;
            Response::builder()
                .header(
                    header::CONTENT_TYPE,
                    "text/plain; version=0.0.4; charset=utf-8",
                )
                .body(StreamBody::new(Box::pin(frames(cut, usage))))
                .map_err(io::Error::other)
        }
    });
    let exchange = async {
        let (mut tx, connection) =
            hyper::client::conn::http1::handshake(TokioIo::new(client)).await?;
        let read = async move {
            let mut reply = tx
                .send_request(
                    Request::get("/metrics")
                        .header(header::HOST, "localhost")
                        .body(Empty::<Bytes>::new())?,
                )
                .await?;
            if reply.status() != StatusCode::OK {
                return Err("scrape did not return 200".into());
            }
            let mut hash = blake3::Hasher::new();
            let mut total = 0;
            while let Some(frame) = reply.body_mut().frame().await {
                if let Ok(bytes) = frame?.into_data() {
                    let _ = hash.update(&bytes);
                    total += bytes.len();
                }
            }
            Ok::<_, super::Error>((hash.finalize(), total))
        };
        let ((), read) =
            tokio::try_join!(async { Ok::<_, super::Error>(connection.await?) }, read)?;
        Ok::<_, super::Error>(read)
    };
    let server = async {
        serve
            .serve_connection(TokioIo::new(server), handler)
            .await?;
        Ok::<_, super::Error>(())
    };
    let ((), (hash, bytes)) = tokio::time::timeout(Duration::from_secs(120), async {
        tokio::try_join!(server, exchange)
    })
    .await??;
    if usage.live.load(Ordering::Relaxed) != 0 {
        return Err("scrape retained a response frame after close".into());
    }
    Ok((hash, bytes, usage))
}
