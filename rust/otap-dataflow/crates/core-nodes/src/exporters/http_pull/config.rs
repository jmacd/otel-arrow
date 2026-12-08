// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{CodecService, PdataEncoding, SnapshotHttpError, SnapshotRoute, SnapshotSource};
use serde::Deserialize;
use std::num::NonZeroUsize;

/// One configured snapshot route. The source owns its selector syntax; the
/// transport only needs the selected reader's signal and the pipeline codecs.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotRouteConfig<Selector> {
    path: String,
    source: Selector,
    max_response_bytes: NonZeroUsize,
    offers: Vec<Offer>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Offer {
    media_type: String,
    encoding: String,
}

impl<Selector> SnapshotRouteConfig<Selector> {
    /// Validate the literal route without resolving a live reader or codec.
    #[cfg(feature = "http-pull")]
    pub(super) fn validate(&self) -> Result<(&str, &Selector), SnapshotHttpError> {
        let _ = super::exact_path(&self.path)?;
        let _ = super::parse_offers(
            self.offers.iter().map(|o| (&o.media_type, &o.encoding)),
            |id| {
                if id.trim().is_empty() {
                    return Err(SnapshotHttpError::InvalidRoute("expected an encoding name"));
                }
                Ok(())
            },
        )?;
        Ok((&self.path, &self.source))
    }

    /// Resolve the source exactly once, before listening. The route retains
    /// the resulting read handle, not the resolver or its source catalog.
    pub fn bind<S: SnapshotSource>(
        self,
        codecs: &CodecService,
        resolve: impl FnOnce(Selector) -> Result<S, SnapshotHttpError>,
    ) -> Result<SnapshotRoute<S>, SnapshotHttpError> {
        SnapshotRoute::bind_offers(
            &self.path,
            resolve(self.source)?,
            codecs.clone(),
            self.offers
                .into_iter()
                .map(|o| (o.media_type, PdataEncoding::from(o.encoding))),
            self.max_response_bytes,
        )
    }
}
