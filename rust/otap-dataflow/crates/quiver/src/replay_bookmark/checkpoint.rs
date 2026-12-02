// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{ReplayBookmark, SegmentError};
use crate::segment::{OpenSegment, SegmentReader};
use std::io;
use std::num::NonZeroU64;
use std::sync::Arc;

#[cfg(unix)]
use {
    super::atomic_head::AtomicHead,
    crate::segment::SegmentWriter,
    std::{fs::File, io::Seek, path::Path},
};

/// One owner-defined, size-limited segment head in a bookmarked store. The
/// handle retains the store's writer lock even if a blocking worker outlives
/// its caller. These methods perform synchronous filesystem I/O.
#[derive(Debug)]
pub struct ReplayCheckpoint {
    #[cfg(unix)]
    owner: Arc<ReplayBookmark>,
    #[cfg(unix)]
    directory: String,
    #[cfg(unix)]
    limit: NonZeroU64,
    #[cfg(unix)]
    files: AtomicHead,
    #[cfg(unix)]
    ready: bool,
}

impl ReplayCheckpoint {
    pub(crate) fn open(
        owner: Arc<ReplayBookmark>,
        name: &str,
        limit: NonZeroU64,
        create: bool,
    ) -> io::Result<Self> {
        #[cfg(not(unix))]
        {
            let _ = (owner, name, limit, create);
            Err(io::ErrorKind::Unsupported.into())
        }
        #[cfg(unix)]
        {
            if name.is_empty()
                || name.len() > 64
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "expected a checkpoint name of 1-64 ASCII letters, digits, hyphens or underscores",
                ));
            }
            let directory = format!("{name}_checkpoints");
            owner.check_writable().map_err(io::Error::other)?;
            let dir = owner.registry.checkpoint_dir(&directory, create)?;
            let files = AtomicHead::open(dir, "head.qseg", "head.tmp", create)?;
            let this = Self {
                owner,
                directory,
                limit,
                files,
                ready: create,
            };
            this.verify_namespace()?;
            Ok(this)
        }
    }

    #[cfg(unix)]
    fn verify_namespace(&self) -> io::Result<()> {
        self.owner.check_writable().map_err(io::Error::other)?;
        self.owner
            .registry
            .verify_child(&self.directory, &self.files.dir)
    }

    /// Read only the published file, checking its size on that same descriptor
    /// before allocating the segment buffer. Staging is never a fallback.
    pub fn read(&self) -> Result<SegmentReader, SegmentError> {
        #[cfg(not(unix))]
        return Err(io::Error::from(io::ErrorKind::Unsupported).into());
        #[cfg(unix)]
        {
            self.verify_namespace()?;
            let reader = self.files.read(|mut file: &File| {
                file.rewind()?;
                SegmentReader::read_file(file, Path::new("head.qseg"), self.limit.get())
            })?;
            self.verify_namespace()?;
            Ok(reader)
        }
    }

    /// Only after validating the published head and its raw dependencies, remove
    /// the exact stale temporary observed on resume and sync its directory.
    pub fn finish_recovery(self) -> io::Result<Self> {
        #[cfg(not(unix))]
        return Err(io::ErrorKind::Unsupported.into());
        #[cfg(unix)]
        {
            self.verify_namespace()?;
            self.files.finish_recovery()?;
            self.verify_namespace()?;
            Ok(Self {
                ready: true,
                ..self
            })
        }
    }

    /// Write and sync a fresh staging inode, validate its contents through the
    /// same descriptor, then replace the head and sync its pinned directory.
    /// The caller regains the publishing handle only after success. On failure,
    /// reopen the store instead of retrying an ambiguous publication.
    pub fn publish<E>(
        self,
        segment: OpenSegment,
        validate: impl FnOnce(SegmentReader) -> Result<(), E>,
    ) -> Result<Self, E>
    where
        E: From<SegmentError> + From<io::Error>,
    {
        #[cfg(not(unix))]
        {
            let _ = (segment, validate);
            Err(io::Error::from(io::ErrorKind::Unsupported).into())
        }
        #[cfg(unix)]
        {
            if !self.ready {
                return Err(
                    io::Error::other("finish checkpoint recovery before publishing").into(),
                );
            }
            let diagnostic = Path::new("head.tmp");
            self.files.replace(
                || self.verify_namespace(),
                |file| {
                    Ok(SegmentWriter::write_checkpoint(
                        file,
                        segment,
                        self.limit.get(),
                        diagnostic,
                    )?)
                },
                |file| {
                    file.rewind()?;
                    validate(SegmentReader::read_file(
                        file,
                        diagnostic,
                        self.limit.get(),
                    )?)
                },
            )?;
            Ok(self)
        }
    }
}
