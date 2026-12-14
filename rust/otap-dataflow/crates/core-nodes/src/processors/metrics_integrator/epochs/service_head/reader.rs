// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{CounterCommit, History, JournalError, ServiceCounterPublisher};
use crate::processors::metrics_integrator::leases;
use arrow::{error::ArrowError, record_batch::RecordBatch};
use arrow_ipc::writer::StreamWriter;
use bytes::Bytes;
use std::{
    io::{self, Write},
    num::{NonZeroU16, NonZeroUsize},
    sync::{Arc, OnceLock},
};

pub(super) struct ServiceCut {
    commit: CounterCommit,
    rows: RecordBatch,
    ipc: OnceLock<Bytes>,
}

pub(super) fn public_cuts(history: &History) -> Vec<Arc<ServiceCut>> {
    history
        .iter()
        .map(|s| {
            Arc::new(ServiceCut {
                commit: s.commit,
                rows: s.service_rows().clone(),
                ipc: OnceLock::new(),
            })
        })
        .collect()
}

/// Read-only access to the last two public Arrow service cuts of one live writer.
#[derive(Clone)]
pub struct ServiceCounterReader(leases::Reader<ServiceCut>);

impl otel_arrow_dfe_engine::runtime_services::snapshot::SnapshotReader for ServiceCounterReader {}

/// A selected service cut and a slot in the writer's shared reader budget.
pub struct ServiceCounterReadLease(leases::Lease<ServiceCut>);

impl ServiceCounterPublisher {
    /// Bind independent readers without sharing the writer, raw journal, or private head.
    /// All handles for this writer share the same nonzero limit.
    pub fn bind_reader(
        &mut self,
        max_leases: NonZeroU16,
    ) -> Result<ServiceCounterReader, JournalError> {
        self.state.ready()?;
        let binding = self.reader.get_or_insert_with(|| {
            leases::Binding::new(
                self.state.profile.incarnation,
                max_leases,
                public_cuts(&self.state.history),
            )
        });
        Ok(ServiceCounterReader(binding.reader(max_leases)?))
    }
}

impl ServiceCounterReader {
    pub(crate) fn ready(&self) -> Result<(), JournalError> {
        self.0.ready()
    }

    /// Pin latest or a retained token. Busy, closed and unresolved sources fail immediately.
    pub fn try_pin(
        &self,
        at: Option<CounterCommit>,
    ) -> Result<Option<ServiceCounterReadLease>, JournalError> {
        Ok(self
            .0
            .pin(at, |c| c.commit.sequence.get())?
            .map(ServiceCounterReadLease))
    }
}

impl ServiceCounterReadLease {
    /// Token for these rows, including a published empty table.
    #[must_use]
    pub fn commit(&self) -> CounterCommit {
        self.0.commit
    }

    /// Native public rows, including types, uncertainty and unallocated interval counts.
    #[must_use]
    pub fn service_rows(&self) -> &RecordBatch {
        &self.0.rows
    }

    /// One complete Arrow IPC stream. Cache only successful encodings; a small route
    /// budget cannot poison another route or return partial IPC bytes.
    pub fn ipc_stream(&self, max_bytes: NonZeroUsize) -> Result<Bytes, ArrowError> {
        let cached = if let Some(cached) = self.0.ipc.get() {
            cached
        } else {
            let mut out = BoundedBuffer {
                bytes: Vec::new(),
                limit: max_bytes.get(),
            };
            {
                let mut stream = StreamWriter::try_new(&mut out, self.0.rows.schema_ref())?;
                stream.write(&self.0.rows)?;
                stream.finish()?;
            }
            self.0.ipc.get_or_init(|| Bytes::from(out.bytes))
        };
        if cached.len() > max_bytes.get() {
            return Err(ArrowError::IpcError(
                "service IPC response exceeds route byte limit".into(),
            ));
        }
        Ok(cached.clone())
    }
}

struct BoundedBuffer {
    bytes: Vec<u8>,
    limit: usize,
}

impl Write for BoundedBuffer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.len() > self.limit - self.bytes.len() {
            return Err(io::Error::other(
                "service IPC response exceeds route byte limit",
            ));
        }
        let needed = self.bytes.len() + buf.len();
        if needed > self.bytes.capacity() {
            let capacity = needed
                .max(self.bytes.capacity().saturating_mul(2))
                .min(self.limit);
            self.bytes.reserve_exact(capacity - self.bytes.len());
        }
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
