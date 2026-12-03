// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Read-only handles exported by live nodes in one pipeline runtime.

use parking_lot::Mutex;
use std::any::Any;
use std::collections::{BTreeMap, btree_map::Entry};
use std::sync::Arc;

/// Opt in only for a read-only handle. A clone may pin a published snapshot;
/// it must neither own the writer nor keep the underlying store open.
/// Handles can reach shared nodes through the runtime services.
pub trait SnapshotReader: Send + Sync + 'static {}

/// Failure to bind an explicitly named reader during setup.
#[derive(Debug, thiserror::Error)]
pub enum SnapshotBindingError {
    /// Two live nodes attempted to export the same name.
    #[error("snapshot reader {0:?} already exists in this pipeline")]
    Duplicate(String),
    /// The name exists but the consumer expects a different reader family.
    #[error("snapshot reader {0:?} has an incompatible reader type")]
    Incompatible(String),
}

/// One name per live registration. Clones reference the same runtime-local
/// table, including from shared nodes. The mutex only protects setup and
/// teardown: requests operate on an already resolved handle.
#[derive(Clone, Default)]
pub struct SnapshotReaders(Arc<Mutex<Entries>>);

type Entries = BTreeMap<String, Arc<dyn Any + Send + Sync>>;

impl SnapshotReaders {
    /// Register one handle until its owner drops the returned registration.
    pub fn register<R: SnapshotReader>(
        &self,
        name: String,
        reader: R,
    ) -> Result<SnapshotRegistration, SnapshotBindingError> {
        match self.0.lock().entry(name.clone()) {
            Entry::Occupied(_) => return Err(SnapshotBindingError::Duplicate(name)),
            Entry::Vacant(slot) => {
                let _ = slot.insert(Arc::new(reader));
            }
        }
        Ok(SnapshotRegistration {
            table: self.clone(),
            name,
        })
    }

    /// Resolve once before serving, without opening the writer or taking a lease.
    pub fn resolve<R: SnapshotReader>(
        &self,
        name: &str,
    ) -> Result<Option<Arc<R>>, SnapshotBindingError> {
        self.0
            .lock()
            .get(name)
            .cloned()
            .map(|value| {
                value
                    .downcast::<R>()
                    .map_err(|_| SnapshotBindingError::Incompatible(name.into()))
            })
            .transpose()
    }
}

/// The sole authority to withdraw one published name. Dropping the owner on
/// startup failure or shutdown removes the entry without retargeting any
/// handle that a route has already resolved.
#[must_use]
pub struct SnapshotRegistration {
    table: SnapshotReaders,
    name: String,
}

impl Drop for SnapshotRegistration {
    fn drop(&mut self) {
        let reader = self.table.0.lock().remove(&self.name);
        drop(reader);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Counter(u64);
    impl SnapshotReader for Counter {}
    struct Other;
    impl SnapshotReader for Other {}

    /// Scenario: Two live publishers request the same name while consumers bind by reader family.
    /// Guarantees: Collision and type errors preserve the first registration, and reusing a withdrawn name never retargets a previously resolved handle.
    #[test]
    fn registrations_are_exclusive_and_scoped_to_the_owner() {
        let table = SnapshotReaders::default();
        let owner = table.register("edge".into(), Counter(7)).unwrap();
        let bound = table.resolve::<Counter>("edge").unwrap().unwrap();
        assert!(matches!(
            table.register("edge".into(), Other),
            Err(SnapshotBindingError::Duplicate(_))
        ));
        assert!(matches!(
            table.resolve::<Other>("edge"),
            Err(SnapshotBindingError::Incompatible(_))
        ));
        drop(owner);
        assert!(table.resolve::<Counter>("edge").unwrap().is_none());
        let _next = table.register("edge".into(), Counter(9)).unwrap();
        assert_eq!(bound.0, 7);
        assert_eq!(table.resolve::<Counter>("edge").unwrap().unwrap().0, 9);
    }
}
