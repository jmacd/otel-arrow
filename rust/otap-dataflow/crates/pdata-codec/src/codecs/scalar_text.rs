// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Size-limited output and checked OTAP parent/child traversal shared by scalar text codecs.

use crate::{CodecError, CodecOperation, PdataEncoding};
use bytes::Bytes;
use otel_arrow_dfe_pdata::{
    OtapArrowRecords,
    arrow::{
        array::PrimitiveArray,
        datatypes::{ArrowPrimitiveType, UInt16Type, UInt32Type},
    },
    proto::opentelemetry::arrow::v1::ArrowPayloadType,
    schema::consts::ID,
};
use std::fmt;

#[derive(Debug, thiserror::Error)]
pub(super) enum Error {
    #[error("{0}")]
    Invalid(&'static str),
    #[error(transparent)]
    Pdata(#[from] otel_arrow_dfe_pdata::error::Error),
    #[error(transparent)]
    Utf8(#[from] std::str::Utf8Error),
    #[error(transparent)]
    Full(#[from] fmt::Error),
}
pub(super) type Result<T> = std::result::Result<T, Error>;

pub(super) struct Body {
    text: String,
    limit: usize,
    attempted: usize,
}

impl Body {
    pub(super) fn len(&self) -> usize {
        self.text.len()
    }

    pub(super) fn encode(
        encoding: PdataEncoding,
        limit: usize,
        render: impl FnOnce(&mut Self) -> Result<()>,
    ) -> std::result::Result<Bytes, CodecError> {
        let mut out = Self {
            text: String::new(),
            limit,
            attempted: 0,
        };
        match render(&mut out) {
            Ok(()) => Ok(Bytes::from(out.text)),
            Err(Error::Full(_)) => Err(CodecError::EncodedSizeLimitExceeded {
                encoding,
                limit,
                actual: out.attempted,
            }),
            Err(e) => Err(CodecError::operation(&encoding, CodecOperation::Encode, e)),
        }
    }
}

impl fmt::Write for Body {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.attempted = self.len().saturating_add(s.len());
        if self.attempted > self.limit {
            return Err(fmt::Error);
        }
        self.text.push_str(s);
        Ok(())
    }
}

pub(super) fn take_row(left: &mut usize) -> Result<()> {
    *left = left
        .checked_sub(1)
        .ok_or(Error::Invalid("repeated OTAP row reference"))?;
    Ok(())
}

pub(super) fn decode_ids(
    records: &mut OtapArrowRecords,
    metrics: usize,
    points: usize,
    attrs: usize,
) -> Result<()> {
    records.decode_transport_optimized_ids()?;
    if metrics > 1 && points != 0 {
        check_parent_ids::<UInt16Type>(records, ArrowPayloadType::UnivariateMetrics)?;
    }
    if points > 1 && attrs != 0 {
        check_parent_ids::<UInt32Type>(records, ArrowPayloadType::NumberDataPoints)?;
    }
    Ok(())
}

// A repeated parent can visit one child twice and mask an orphan in the row count.
fn check_parent_ids<T>(records: &OtapArrowRecords, kind: ArrowPayloadType) -> Result<()>
where
    T: ArrowPrimitiveType,
    T::Native: Ord,
{
    let Some(column) = records.get(kind).and_then(|batch| batch.column_by_name(ID)) else {
        return Ok(()); // A point without an ID has no child rows.
    };
    let ids = column
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or(Error::Invalid("invalid parent ID column"))?;
    if !ids.iter().flatten().is_sorted_by(|a, b| a < b) {
        let mut keys: Vec<_> = ids.iter().flatten().collect();
        keys.sort_unstable();
        if keys.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(Error::Invalid("repeated snapshot parent ID"));
        }
    }
    Ok(())
}
