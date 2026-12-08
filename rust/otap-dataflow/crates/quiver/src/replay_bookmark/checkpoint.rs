// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{ReplayBookmark, SegmentError};
use crate::segment::{OpenSegment, SegmentReader};
use std::io;
use std::num::{NonZeroU8, NonZeroU64};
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
    #[cfg(unix)]
    objects: Option<objects::Slots>,
}

#[cfg(unix)]
mod objects;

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
                objects: None,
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
            if let Some(objects) = &self.objects {
                objects.verify(&self.files.dir)?;
            }
            self.files.finish_recovery()?;
            self.verify_namespace()?;
            Ok(Self {
                ready: true,
                ..self
            })
        }
    }

    /// Pin a bounded arena of immutable companion segments in the same locked
    /// directory. A slot absent at open is created exclusively. Existing
    /// inodes (including interrupted writes) are never opened for writing.
    pub fn with_object_slots(self, count: NonZeroU8, max_bytes: NonZeroU64) -> io::Result<Self> {
        #[cfg(not(unix))]
        {
            let _ = (count, max_bytes);
            Err(io::ErrorKind::Unsupported.into())
        }
        #[cfg(unix)]
        {
            if self.objects.is_some() {
                return Err(io::Error::other("checkpoint objects already configured"));
            }
            self.verify_namespace()?;
            let objects = Some(objects::Slots::open(&self.files.dir, count, max_bytes)?);
            self.verify_namespace()?;
            Ok(Self { objects, ..self })
        }
    }

    /// Read one held object through a fresh descriptor with an independent
    /// offset. The returned bounded buffer does not keep the writer lock.
    pub fn read_object(&self, slot: u8) -> Result<SegmentReader, SegmentError> {
        #[cfg(not(unix))]
        {
            let _ = slot;
            Err(io::Error::from(io::ErrorKind::Unsupported).into())
        }
        #[cfg(unix)]
        {
            self.verify_namespace()?;
            let reader = self
                .objects
                .as_ref()
                .ok_or_else(|| io::Error::other("no checkpoint objects"))?
                .read(&self.files.dir, slot)?;
            self.verify_namespace()?;
            Ok(reader)
        }
    }

    /// Write a new immutable segment and sync its file and directory entry
    /// before returning its slot. Only a later head publication makes it live.
    pub fn write_object(&mut self, segment: OpenSegment) -> Result<u8, SegmentError> {
        #[cfg(not(unix))]
        {
            let _ = segment;
            Err(io::Error::from(io::ErrorKind::Unsupported).into())
        }
        #[cfg(unix)]
        {
            if !self.ready {
                return Err(io::Error::other("checkpoint is not ready").into());
            }
            self.verify_namespace()?;
            self.files.verify_live()?;
            self.ready = false;
            let slot = self
                .objects
                .as_mut()
                .ok_or_else(|| io::Error::other("no checkpoint objects"))?
                .write(&self.files.dir, segment)?;
            self.verify_namespace()?;
            self.ready = true;
            Ok(slot)
        }
    }

    /// Remove only pinned companion inodes outside the caller's validated
    /// published history. Call after head sync, or after full recovery. Readers
    /// must own any bytes they still need from otherwise unreferenced slots.
    pub fn retain_objects(&mut self, live: &[u8]) -> io::Result<()> {
        #[cfg(not(unix))]
        {
            let _ = live;
            Err(io::ErrorKind::Unsupported.into())
        }
        #[cfg(unix)]
        {
            if !self.ready {
                return Err(io::Error::other("checkpoint is not ready"));
            }
            self.verify_namespace()?;
            self.files.verify_live()?;
            self.ready = false;
            self.objects
                .as_mut()
                .ok_or_else(|| io::Error::other("no checkpoint objects"))?
                .retain(&self.files.dir, live)?;
            self.verify_namespace()?;
            self.ready = true;
            Ok(())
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
        self.publish_with_objects(segment, |reader, _| validate(reader))
    }

    /// Like [`Self::publish`], with read-only access to the companion segments
    /// during staged head validation.
    pub fn publish_with_objects<E>(
        self,
        segment: OpenSegment,
        validate: impl FnOnce(
            SegmentReader,
            &dyn Fn(u8) -> Result<SegmentReader, SegmentError>,
        ) -> Result<(), E>,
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
                || {
                    self.verify_namespace()?;
                    if let Some(objects) = &self.objects {
                        objects.verify(&self.files.dir)?;
                    }
                    Ok(())
                },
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
                    validate(
                        SegmentReader::read_file(file, diagnostic, self.limit.get())?,
                        &|slot| self.read_object(slot),
                    )
                },
            )?;
            Ok(self)
        }
    }
}
