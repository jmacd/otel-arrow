// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{FirstCounter, JournalError};
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Publication {
    pub spatial: String,
    pub temporal: i64,
}

pub(crate) fn check_spatial_id(id: &str) -> Result<(), JournalError> {
    if id.is_empty()
        || id.len() > 64
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(JournalError::Invalid(
            "spatial_id must be 1-64 ASCII letters, digits, dots, hyphens or underscores",
        ));
    }
    Ok(())
}

impl Publication {
    pub fn next(
        previous: Option<&Self>,
        configured: Option<&str>,
        now: SystemTime,
    ) -> Result<Self, JournalError> {
        let millis = now
            .duration_since(UNIX_EPOCH)
            .map_err(|_| JournalError::Invalid("publication clock precedes the Unix epoch"))?
            .as_millis();
        let base = i64::try_from(millis)
            .ok()
            .and_then(|ms| ms.checked_mul(1_000_000))
            .ok_or(JournalError::Invalid("publication timestamp out of range"))?;
        // Assign a logical publication time even when the clock stalls or moves back.
        let temporal = match previous {
            Some(p) if p.temporal >= base => p
                .temporal
                .checked_add(1)
                .ok_or(JournalError::Invalid("publication revisions exhausted"))?,
            _ => base,
        };
        let spatial = previous
            .map(|p| p.spatial.as_str())
            .or(configured)
            .map_or_else(|| uuid::Uuid::new_v4().to_string(), str::to_owned);
        Ok(Self { spatial, temporal })
    }
}

impl FirstCounter {
    /// Choose an explicit output writer name before the first stamped publication,
    /// or verify the stored name on resume. Without one the writer assigns a UUID.
    pub fn set_spatial_id(&mut self, id: &str) -> Result<(), JournalError> {
        check_spatial_id(id)?;
        self.check_ready()?;
        let stored = self
            .head
            .last()
            .and_then(|s| s.publication.as_ref())
            .map(|p| p.spatial.as_str());
        if stored
            .or(self.configured_spatial.as_deref())
            .is_some_and(|existing| existing != id)
        {
            return Err(JournalError::Invalid("cannot relabel an integrator writer"));
        }
        self.configured_spatial = Some(id.to_owned());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// Scenario: Two publications share a clock millisecond, the clock rolls back on restart, then advances.
    /// Guarantees: Revisions increase from persisted state without changing the spatial identity or wrapping when the revision space is exhausted.
    #[test]
    fn assigns_revisions_in_publication_order() {
        let at = |ms| UNIX_EPOCH + Duration::from_millis(ms);
        let first = Publication::next(None, None, at(7)).unwrap();
        assert!(uuid::Uuid::parse_str(&first.spatial).is_ok());
        let second = Publication::next(Some(&first), None, at(7)).unwrap();
        let third = Publication::next(Some(&second), None, at(6)).unwrap();
        let fourth = Publication::next(Some(&third), None, at(9)).unwrap();
        assert_eq!(
            [
                first.temporal,
                second.temporal,
                third.temporal,
                fourth.temporal
            ],
            [7_000_000, 7_000_001, 7_000_002, 9_000_000]
        );
        assert_eq!(first.spatial, fourth.spatial);
        let exhausted = Publication {
            temporal: i64::MAX,
            ..fourth
        };
        assert!(Publication::next(Some(&exhausted), None, at(9)).is_err());
    }
}
