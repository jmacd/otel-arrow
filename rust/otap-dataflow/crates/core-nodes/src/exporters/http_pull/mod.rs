// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Codec-backed GET responses for pipeline snapshots. Serve one route on a
//! loopback listener or embed the response handler in another HTTP server.

mod accept;
mod config;
#[cfg(feature = "http-pull")]
mod extension;
mod listener;
#[cfg(feature = "durable-buffer")]
mod service_counters;
#[cfg(feature = "durable-buffer")]
pub use service_counters::ServiceCounterRoute;
#[cfg(test)]
mod tests;

pub use config::SnapshotRouteConfig;
#[cfg(feature = "http-pull")]
pub use extension::HTTP_PULL_EXTENSION;
use std::borrow::Borrow;
use std::error::Error;
use std::num::NonZeroUsize;

use bytes::Bytes;
use http::{HeaderValue, Method, Request, Response, StatusCode, header, uri::PathAndQuery};
use otel_arrow_dfe_config::SignalType;
use otel_arrow_dfe_pdata::OtapPayloadHelpers;
use otel_arrow_dfe_pdata::otap::OtapArrowRecords;
use otel_arrow_dfe_pdata_codec::{
    CodecError, CodecService, EncodePolicy, EncodingPlan, PdataEncoding,
};

/// One source, bound at startup. `None` means no commit is published yet;
/// a published empty projection is `Some` with zero records.
pub trait SnapshotSource {
    /// Dropped with the last response bytes; transport may drop them on another thread.
    type Lease: Send + 'static;

    /// Signal offered by the bound source.
    fn signal(&self) -> SignalType;

    /// Acquire exactly one cut and project its public records. Sources
    /// enforce their own concurrency and projection limits before allocation.
    fn latest(&self) -> Result<Option<(OtapArrowRecords, Self::Lease)>, SnapshotHttpError>;
}

/// Binding or serving failed. Keep the cause for server diagnostics; use
/// [`Self::response`] for an empty HTTP error without exposing source data.
#[derive(Debug, thiserror::Error)]
pub enum SnapshotHttpError {
    /// Invalid route declaration.
    #[error("invalid snapshot route: {0}")]
    InvalidRoute(&'static str),
    /// The named instance did not export a reader to this pipeline.
    #[error("no snapshot reader named {0:?} in this pipeline")]
    UnknownSource(String),
    /// A named reader could not be bound to this source selector.
    #[error(transparent)]
    ReaderBinding(#[from] otel_arrow_dfe_engine::runtime_services::snapshot::SnapshotBindingError),
    /// Source is busy, closed or awaiting recovery.
    #[error("snapshot unavailable: {0}")]
    Unavailable(#[source] Box<dyn Error + Send + Sync>),
    /// Source projection failed.
    #[error("snapshot projection failed: {0}")]
    Projection(#[source] Box<dyn Error + Send + Sync>),
    /// Source violated its declared signal.
    #[error("snapshot source returned a different signal")]
    WrongSignal,
    /// The selected pipeline codec could not resolve or encode the response.
    #[error(transparent)]
    Codec(#[from] CodecError),
}

impl SnapshotHttpError {
    /// Safe HTTP error response. An oversized generated result is a server
    /// failure, not an oversized client request.
    #[must_use]
    pub fn response(&self) -> Response<Bytes> {
        let status = match self {
            Self::Unavailable(_) | Self::Codec(CodecError::ServiceBusy) => {
                StatusCode::SERVICE_UNAVAILABLE
            }
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        response(status, Bytes::new())
    }
}

struct Offer<P = EncodingPlan> {
    media: accept::Media<'static>,
    content_type: HeaderValue,
    plan: P,
}

fn exact_path(path: &str) -> Result<PathAndQuery, SnapshotHttpError> {
    let target: PathAndQuery = path
        .parse()
        .map_err(|_| SnapshotHttpError::InvalidRoute("expected an absolute path"))?;
    if !path.starts_with('/') || target.path() != path {
        return Err(SnapshotHttpError::InvalidRoute(
            "expected an exact path without query or fragment",
        ));
    }
    Ok(target)
}

fn parse_offers<E, P>(
    offers: impl ExactSizeIterator<Item = (impl AsRef<str>, E)>,
    mut plan: impl FnMut(E) -> Result<P, SnapshotHttpError>,
) -> Result<Vec<Offer<P>>, SnapshotHttpError> {
    if !(1..=16).contains(&offers.len()) {
        return Err(SnapshotHttpError::InvalidRoute(
            "expected 1 to 16 media offers",
        ));
    }
    let mut bound: Vec<Offer<P>> = Vec::with_capacity(offers.len());
    for (name, encoding) in offers {
        let name = name.as_ref();
        let media = accept::offer(name)?;
        if bound.iter().any(|o| o.media.same_offer(&media)) {
            return Err(SnapshotHttpError::InvalidRoute("duplicate media offer"));
        }
        let content_type = HeaderValue::from_str(name)
            .map_err(|_| SnapshotHttpError::InvalidRoute("invalid Content-Type"))?;
        bound.push(Offer {
            media,
            content_type,
            plan: plan(encoding)?,
        });
    }
    Ok(bound)
}

/// One exact path, source and ordered set of representations. No mutable
/// writer or codec state stays borrowed while the server sends the body.
pub struct SnapshotRoute<S> {
    path: PathAndQuery,
    signal: SignalType,
    source: S,
    codecs: CodecService,
    offers: Vec<Offer>,
    max_bytes: NonZeroUsize,
}

impl<S: SnapshotSource> SnapshotRoute<S> {
    /// Bind offers against the supplied pipeline codec service. The first
    /// offer is the default and declaration order breaks quality ties.
    pub fn bind(
        path: &str,
        source: S,
        codecs: CodecService,
        offers: &[(&str, PdataEncoding)],
        max_bytes: NonZeroUsize,
    ) -> Result<Self, SnapshotHttpError> {
        Self::bind_offers(
            path,
            source,
            codecs,
            offers.iter().map(|(name, encoding)| (*name, encoding)),
            max_bytes,
        )
    }

    fn bind_offers(
        path: &str,
        source: S,
        codecs: CodecService,
        offers: impl ExactSizeIterator<Item = (impl AsRef<str>, impl Borrow<PdataEncoding>)>,
        max_bytes: NonZeroUsize,
    ) -> Result<Self, SnapshotHttpError> {
        let target = exact_path(path)?;
        let signal = source.signal();
        let policy = EncodePolicy {
            max_encoded_size: Some(max_bytes),
        };
        let bound = parse_offers(offers, |encoding| {
            let plan = EncodingPlan::resolve(codecs.registry(), encoding.borrow(), policy)?;
            plan.codec().require_encoder(signal)?;
            Ok(plan)
        })?;
        Ok(Self {
            path: target,
            signal,
            source,
            codecs,
            offers: bound,
            max_bytes,
        })
    }

    /// Handle a GET without opening a socket. Client request errors produce
    /// HTTP responses directly. Source or codec errors retain their causes.
    pub fn respond<B>(&self, request: &Request<B>) -> Result<Response<Bytes>, SnapshotHttpError> {
        let offer = match negotiate(&self.path, request, &self.offers) {
            Ok(offer) => offer,
            Err(status) => return Ok(denied(status)),
        };
        let Some((mut records, lease)) = self.source.latest()? else {
            return Ok(response(StatusCode::NO_CONTENT, Bytes::new()));
        };
        if records.signal_type() != self.signal {
            return Err(SnapshotHttpError::WrongSignal);
        }
        let bytes = self
            .codecs
            .with_encoded_output(&mut records, &offer.plan, |output| {
                let actual = output.as_ref().len();
                if actual > self.max_bytes.get() {
                    return Err(CodecError::EncodedSizeLimitExceeded {
                        encoding: offer.plan.codec().encoding().clone(),
                        actual,
                        limit: self.max_bytes.get(),
                    });
                }
                Ok(output.into_bytes())
            })??;
        Ok(leased_response(bytes, lease, &offer.content_type))
    }
}

fn negotiate<'a, B, P>(
    path: &PathAndQuery,
    request: &Request<B>,
    offers: &'a [Offer<P>],
) -> Result<&'a Offer<P>, StatusCode> {
    if request.uri().path() != path.path() {
        return Err(StatusCode::NOT_FOUND);
    }
    if request.method() != Method::GET {
        return Err(StatusCode::METHOD_NOT_ALLOWED);
    }
    if request.uri().query().is_some() {
        return Err(StatusCode::BAD_REQUEST);
    }
    accept::select(request.headers(), offers)
}

fn denied(status: StatusCode) -> Response<Bytes> {
    let mut result = response(status, Bytes::new());
    if status == StatusCode::METHOD_NOT_ALLOWED {
        let _ = result
            .headers_mut()
            .insert(header::ALLOW, HeaderValue::from_static("GET"));
    }
    result
}

// The last transport reference releases the lease, including on cancellation.
fn leased_response<L: Send + 'static>(
    bytes: Bytes,
    lease: L,
    content_type: &HeaderValue,
) -> Response<Bytes> {
    let mut result = response(
        StatusCode::OK,
        Bytes::from_owner(LeasedBytes {
            bytes,
            _lease: lease,
        }),
    );
    let _ = result
        .headers_mut()
        .insert(header::CONTENT_TYPE, content_type.clone());
    result
}

struct LeasedBytes<L> {
    bytes: Bytes,
    _lease: L,
}

impl<L> AsRef<[u8]> for LeasedBytes<L> {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

fn response(status: StatusCode, body: Bytes) -> Response<Bytes> {
    Response::builder()
        .status(status)
        .header(header::VARY, "Accept")
        .header(header::CACHE_CONTROL, "no-store")
        .body(body)
        .expect("static response headers")
}
