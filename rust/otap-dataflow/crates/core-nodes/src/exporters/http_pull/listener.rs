// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{SnapshotHttpError, SnapshotRoute, SnapshotSource, response};
use bytes::Bytes;
use futures::{TryStream, TryStreamExt, stream};
use http::{Method, Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::{Body, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use otel_arrow_dfe_telemetry::{otel_debug, otel_warn};
use std::cell::Cell;
use std::io;
use std::num::{NonZeroU16, NonZeroU32};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::time::{Instant, sleep_until};

impl<S: SnapshotSource> SnapshotRoute<S> {
    /// Serve one HTTP/1 request per accepted connection on a pre-opened
    /// loopback socket. At capacity, leave new connections in the TCP backlog.
    /// The deadline runs from accept through the final transport write.
    ///
    /// Poll on the pipeline runtime; dropping this future closes the listener
    /// and all its connections and releases their snapshots. No tasks detach.
    pub async fn serve_loopback(
        &self,
        listener: TcpListener,
        max_connections: NonZeroU16,
        connection_timeout_ms: NonZeroU32,
    ) -> io::Result<()> {
        self.run_loopback(listener, max_connections, connection_timeout_ms)
            .await
    }
}

impl<S: SnapshotSource> ListenerRoutes for SnapshotRoute<S> {
    fn dispatch<B>(&self, request: &Request<B>) -> Result<Response<Bytes>, SnapshotHttpError> {
        self.respond(request)
    }
}

pub(super) trait ListenerRoutes {
    fn dispatch<B>(&self, request: &Request<B>) -> Result<Response<Bytes>, SnapshotHttpError>;

    async fn run_loopback(
        &self,
        listener: TcpListener,
        max_connections: NonZeroU16,
        connection_timeout_ms: NonZeroU32,
    ) -> io::Result<()> {
        if !listener.local_addr()?.ip().is_loopback() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the unauthenticated snapshot listener requires a loopback address",
            ));
        }
        let incoming = stream::try_unfold(listener, |listener| async move {
            let socket = loop {
                match listener.accept().await {
                    Ok((socket, _)) => break socket,
                    Err(error)
                        if matches!(
                            error.kind(),
                            io::ErrorKind::ConnectionAborted
                                | io::ErrorKind::ConnectionReset
                                | io::ErrorKind::Interrupted
                        ) =>
                    {
                        otel_debug!("http_pull.accept_interrupted", error = %error);
                    }
                    Err(error) => return Err(error),
                }
            };
            Ok(Some((socket, listener)))
        });
        self.serve_connections(
            incoming,
            max_connections,
            Duration::from_millis(connection_timeout_ms.get().into()),
        )
        .await
    }

    async fn serve_connections<IO: AsyncRead + AsyncWrite + Unpin>(
        &self,
        incoming: impl TryStream<Ok = IO, Error = io::Error>,
        max_connections: NonZeroU16,
        timeout: Duration,
    ) -> io::Result<()> {
        incoming
            .try_for_each_concurrent(usize::from(max_connections.get()), |socket| {
                let deadline = Instant::now() + timeout;
                async move {
                    if let Err(error) = self.serve_one(socket, deadline).await {
                        otel_debug!("http_pull.connection_closed", error = %error);
                    }
                    Ok(())
                }
            })
            .await
    }

    async fn serve_one(
        &self,
        socket: impl AsyncRead + AsyncWrite + Unpin,
        deadline: Instant,
    ) -> io::Result<()> {
        // Hyper may consume the body before it flushes its write buffer. Keep
        // a byte reference (not a payload copy) until this connection ends.
        let sending = &Cell::new(Bytes::new());
        let service = service_fn(|request: Request<Incoming>| async move {
            if Instant::now() >= deadline {
                return Err(io::Error::from(io::ErrorKind::TimedOut));
            }
            let result = if request.method() == Method::GET && !request.body().is_end_stream() {
                response(StatusCode::BAD_REQUEST, Bytes::new())
            } else {
                self.dispatch(&request).unwrap_or_else(|error| {
                    otel_warn!("http_pull.snapshot_failed", error = %error);
                    error.response()
                })
            };
            // Projection and encoding are synchronous. If they overran the
            // budget, discard the response before Hyper can write its headers.
            if Instant::now() >= deadline {
                return Err(io::Error::from(io::ErrorKind::TimedOut));
            }
            sending.set(result.body().clone());
            Ok(result.map(Full::new))
        });
        let conn = http1::Builder::new()
            .keep_alive(false)
            .header_read_timeout(None)
            .max_buf_size(16 * 1024)
            .max_headers(64)
            .serve_connection(TokioIo::new(socket), service);
        tokio::select! {
            biased;
            _ = sleep_until(deadline) => Err(io::ErrorKind::TimedOut.into()),
            result = conn => result.map_err(io::Error::other),
        }
    }
}

#[cfg(test)]
mod tests;
