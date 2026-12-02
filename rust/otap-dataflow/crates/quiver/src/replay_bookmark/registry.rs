// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! The directory carrying the writer lock is also the authority for all
//! bookmark opens, renames and directory barriers.

use super::atomic_head::{AtomicHead, DIR, same_object, verify};
use super::{DIRECTORY, DurabilityMode, Result, SegmentError};
use nix::fcntl::{open, openat};
use nix::sys::stat::{Mode, fstat, lstat, mkdirat};
use std::fs::File;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

const HEAD: &str = "bookmark";
const STAGING: &str = "bookmark.tmp";

#[derive(Debug)]
pub(super) struct Registry {
    store_path: PathBuf,
    store: File,
    segments: File,
    locked: AtomicHead,
}

impl Registry {
    pub(super) fn open(
        root: &Path,
        create: bool,
        durability: DurabilityMode,
    ) -> Result<(Self, Option<File>)> {
        let (parent, store) = open_store(root, create).map_err(|e| SegmentError::io(root, e))?;
        let directory = root.join(DIRECTORY);
        let at_registry = |e| SegmentError::io(&directory, e);
        if create {
            mkdirat(&store, DIRECTORY, Mode::S_IRWXU).map_err(|e| at_registry(e.into()))?;
        }
        let locked = File::from(
            openat(&store, DIRECTORY, DIR, Mode::empty()).map_err(|e| at_registry(e.into()))?,
        );
        locked
            .try_lock()
            .map_err(|e| at_registry(io::Error::other(e)))?;
        verify(&store, DIRECTORY, &locked).map_err(at_registry)?;
        if create {
            mkdirat(&store, "segments", Mode::S_IRWXU)
                .map_err(|e| SegmentError::io(root.join("segments"), e.into()))?;
            if durability == DurabilityMode::Wal {
                mkdirat(&store, "wal", Mode::S_IRWXU)
                    .map_err(|e| SegmentError::io(root.join("wal"), e.into()))?;
            }
        }
        // Repeat all barriers on resume, including after an interrupted rename.
        locked.sync_all().map_err(at_registry)?;
        store.sync_all().map_err(|e| SegmentError::io(root, e))?;
        parent
            .sync_all()
            .map_err(|e| SegmentError::io(root.join(".."), e))?;

        let segments = File::from(
            openat(&store, "segments", DIR, Mode::empty())
                .map_err(|e| SegmentError::io(root.join("segments"), e.into()))?,
        );
        let registry = Self {
            store_path: root.to_owned(),
            store,
            segments,
            locked: AtomicHead::open(locked, HEAD, STAGING, create).map_err(at_registry)?,
        };
        registry.verify_namespace().map_err(at_registry)?;
        let reader = if create {
            None
        } else {
            Some(registry.locked.read(File::try_clone).map_err(at_registry)?)
        };
        Ok((registry, reader))
    }

    fn verify_namespace(&self) -> io::Result<()> {
        // Other raw-store operations still use this configured path. Never
        // acknowledge their progress in a detached or substituted namespace.
        same_object(&fstat(&self.store)?, &lstat(&self.store_path)?)?;
        verify(&self.store, DIRECTORY, &self.locked.dir)?;
        verify(&self.store, "segments", &self.segments)
    }

    pub(super) fn segment_dir(&self) -> io::Result<&File> {
        self.verify_namespace()?;
        self.locked.verify_live()?;
        Ok(&self.segments)
    }

    pub(super) fn replace(&self, bytes: &[u8]) -> io::Result<()> {
        self.locked.replace(
            || self.verify_namespace(),
            |f| f.write_all(bytes),
            |_| Ok(()),
        )
    }

    pub(super) fn checkpoint_dir(&self, name: &str, create: bool) -> io::Result<File> {
        self.verify_namespace()?;
        self.locked.verify_live()?;
        if create {
            mkdirat(&self.store, name, Mode::S_IRWXU)?;
        }
        let dir = File::from(openat(&self.store, name, DIR, Mode::empty())?);
        self.verify_child(name, &dir)?;
        self.store.sync_all()?;
        dir.sync_all()?;
        Ok(dir)
    }

    pub(super) fn verify_child(&self, name: &str, file: &File) -> io::Result<()> {
        self.verify_namespace()?;
        self.locked.verify_live()?;
        verify(&self.store, name, file)
    }
}

fn open_store(root: &Path, create: bool) -> io::Result<(File, File)> {
    if let Some(name) = root.file_name() {
        let parent = root
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let parent = File::from(open(parent, DIR, Mode::empty())?);
        if create {
            mkdirat(&parent, name, Mode::S_IRWXU)?;
        }
        let store = File::from(openat(&parent, name, DIR, Mode::empty())?);
        return Ok((parent, store));
    }
    if create {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "creating a replay store requires a new directory name",
        ));
    }
    // The existing path-based API also permits resuming the working directory.
    let store = File::from(open(root, DIR, Mode::empty())?);
    let parent = File::from(openat(&store, "..", DIR, Mode::empty())?);
    Ok((parent, store))
}
