// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{
    Offer, SnapshotHttpError, accept, denied, exact_path, leased_response,
    listener::ListenerRoutes, negotiate, response,
};
use crate::processors::metrics_integrator::ServiceCounterReader;
use bytes::Bytes;
use http::{HeaderValue, Request, Response, StatusCode, uri::PathAndQuery};
use std::{
    io,
    num::{NonZeroU16, NonZeroU32, NonZeroUsize},
};
use tokio::net::TcpListener;

const IPC: &str = "application/vnd.apache.arrow.stream";

/// One loopback GET route for the latest committed service coverage table.
/// The public Arrow IPC stream is the only offer; there is no lossy OTLP fallback.
pub struct ServiceCounterRoute {
    reader: ServiceCounterReader,
    path: PathAndQuery,
    offer: Offer<()>,
    max_bytes: NonZeroUsize,
}

impl ServiceCounterRoute {
    /// Bind an exact path and response-byte limit to the live publisher's read handle.
    pub fn bind(
        path: &str,
        reader: ServiceCounterReader,
        max_bytes: NonZeroUsize,
    ) -> Result<Self, SnapshotHttpError> {
        let path = exact_path(path)?;
        reader
            .ready()
            .map_err(|e| SnapshotHttpError::Unavailable(Box::new(e)))?;
        Ok(Self {
            reader,
            path,
            offer: Offer {
                media: accept::offer(IPC)?,
                content_type: HeaderValue::from_static(IPC),
                plan: (),
            },
            max_bytes,
        })
    }

    /// Negotiate before acquiring a lease. An empty published table is a complete IPC
    /// stream with its commit metadata; only an unpublished genesis returns `204`.
    pub fn respond<B>(&self, request: &Request<B>) -> Result<Response<Bytes>, SnapshotHttpError> {
        let offer = match negotiate(&self.path, request, std::slice::from_ref(&self.offer)) {
            Ok(offer) => offer,
            Err(status) => return Ok(denied(status)),
        };
        let Some(lease) = self
            .reader
            .try_pin(None)
            .map_err(|e| SnapshotHttpError::Unavailable(Box::new(e)))?
        else {
            return Ok(response(StatusCode::NO_CONTENT, Bytes::new()));
        };
        let bytes = lease
            .ipc_stream(self.max_bytes)
            .map_err(|e| SnapshotHttpError::Projection(Box::new(e)))?;
        Ok(leased_response(bytes, lease, &offer.content_type))
    }

    /// Serve the route on a pre-opened loopback socket with the snapshot listener's
    /// connection limit, single-request framing, write deadline and cancellation.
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

impl ListenerRoutes for ServiceCounterRoute {
    fn dispatch<B>(&self, request: &Request<B>) -> Result<Response<Bytes>, SnapshotHttpError> {
        self.respond(request)
    }
}
