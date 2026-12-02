// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! The directory carrying the writer lock is also the authority for all
//! bookmark opens, renames and directory barriers.

use super::atomic_head::{AtomicHead, DIR, same_object, verify};
use super::owner_directory::{OwnerDirectory, check_layout, private_dir};
use super::wal_files::WalFiles;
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
    owner_directory: Option<OwnerDirectory>,
    store: File,
    segments: File,
    wal: Option<WalFiles>,
    locked: AtomicHead,
}

impl Registry {
    pub(super) fn open(
        root: &Path,
        create: bool,
        durability: DurabilityMode,
        max_rotated_files: u16,
        owner_directory: Option<OwnerDirectory>,
    ) -> Result<(Self, Option<File>)> {
        let (parent, store) = match &owner_directory {
            Some(owner) => (
                None,
                owner.open(create).map_err(|e| SegmentError::io(root, e))?,
            ),
            None => {
                let (parent, store) =
                    open_store(root, create).map_err(|e| SegmentError::io(root, e))?;
                (Some(parent), store)
            }
        };
        let directory = root.join(DIRECTORY);
        let at_registry = |e| SegmentError::io(&directory, e);
        if create {
            mkdirat(&store, DIRECTORY, Mode::S_IRWXU).map_err(|e| at_registry(e.into()))?;
        }
        let locked = File::from(
            openat(&store, DIRECTORY, DIR, Mode::empty()).map_err(|e| at_registry(e.into()))?,
        );
        if owner_directory.is_some() {
            private_dir(&locked).map_err(at_registry)?;
        }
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
        if let Some(parent) = parent {
            parent
                .sync_all()
                .map_err(|e| SegmentError::io(root.join(".."), e))?;
        }
        if owner_directory.is_some() {
            check_layout(&store, durability).map_err(|e| SegmentError::io(root, e))?;
        }

        let segments = File::from(
            openat(&store, "segments", DIR, Mode::empty())
                .map_err(|e| SegmentError::io(root.join("segments"), e.into()))?,
        );
        let wal = if durability == DurabilityMode::Wal {
            let path = root.join("wal");
            let dir = File::from(
                openat(&store, "wal", DIR, Mode::empty())
                    .map_err(|e| SegmentError::io(&path, e.into()))?,
            );
            Some(WalFiles::open(dir, max_rotated_files).map_err(|e| SegmentError::io(path, e))?)
        } else {
            None
        };
        let registry = Self {
            store_path: root.to_owned(),
            owner_directory,
            store,
            segments,
            wal,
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
        if let Some(owner) = &self.owner_directory {
            owner.verify(&self.store)?;
        } else {
            same_object(&fstat(&self.store)?, &lstat(&self.store_path)?)?;
        }
        verify(&self.store, DIRECTORY, &self.locked.dir)?;
        verify(&self.store, "segments", &self.segments)?;
        if let Some(wal) = &self.wal {
            verify(&self.store, "wal", &wal.dir)?;
        }
        Ok(())
    }

    pub(super) fn wal_files(&self) -> io::Result<&WalFiles> {
        self.verify_namespace()?;
        self.locked.verify_live()?;
        self.wal
            .as_ref()
            .ok_or_else(|| io::Error::other("no WAL in segment-only store"))
    }

    pub(super) fn segment_dir(&self) -> io::Result<&File> {
        self.verify_namespace()?;
        self.locked.verify_live()?;
        Ok(&self.segments)
    }

    pub(super) fn replace(&self, bytes: &[u8]) -> io::Result<()> {
        self.locked.replace(
            || {
                self.verify_namespace()?;
                if let Some(wal) = &self.wal {
                    wal.verify()?;
                }
                Ok(())
            },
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
        if self.owner_directory.is_some() {
            private_dir(file)?;
        }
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
