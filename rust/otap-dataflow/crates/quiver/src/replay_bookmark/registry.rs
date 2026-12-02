// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! The directory carrying the writer lock is also the authority for all
//! bookmark opens, renames and directory barriers.

use super::{DIRECTORY, DurabilityMode, Result, SegmentError};
use nix::errno::Errno;
use nix::fcntl::{AtFlags, OFlag, open, openat, renameat};
use nix::sys::stat::{FileStat, Mode, SFlag, fstat, fstatat, lstat, mkdirat};
use nix::unistd::{UnlinkatFlags, unlinkat};
use parking_lot::Mutex;
use std::fs::File;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

const HEAD: &str = "bookmark";
const STAGING: &str = "bookmark.tmp";
const DIR: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_CLOEXEC);
const FILE: OFlag = OFlag::O_NOFOLLOW
    .union(OFlag::O_CLOEXEC)
    .union(OFlag::O_NONBLOCK);

#[derive(Debug)]
pub(super) struct Registry {
    store_path: PathBuf,
    store: File,
    locked: File,
    // The outer update permit orders workers. Retain the actual inodes across
    // workers so a changed name cannot pass via inode number reuse.
    entries: Mutex<Entries>,
}

#[derive(Debug)]
struct Entries {
    head: Option<File>,
    // Only this leftover from resume may be removed, and only when a later
    // publication needs the staging name. Its contents are never authoritative.
    stale: Option<File>,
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

        let head = if create {
            None
        } else {
            Some(
                open_regular(&locked, HEAD)
                    .and_then(|entry| entry.ok_or(io::ErrorKind::NotFound.into()))
                    .map_err(|e| SegmentError::io(directory.join(HEAD), e))?,
            )
        };
        let stale = open_regular(&locked, STAGING)
            .map_err(|e| SegmentError::io(directory.join(STAGING), e))?;
        if create && stale.is_some() {
            return Err(at_registry(invalid("unexpected staging file in new registry")).into());
        }
        let reader = head
            .as_ref()
            .map(File::try_clone)
            .transpose()
            .map_err(at_registry)?;
        let registry = Self {
            store_path: root.to_owned(),
            store,
            locked,
            entries: Mutex::new(Entries { head, stale }),
        };
        registry.verify_namespace().map_err(at_registry)?;
        registry.verify_head(reader.as_ref()).map_err(at_registry)?;
        Ok((registry, reader))
    }

    fn verify_namespace(&self) -> io::Result<()> {
        // Other raw-store operations still use this configured path. Never
        // acknowledge their progress in a detached or substituted namespace.
        same_object(&fstat(&self.store)?, &lstat(&self.store_path)?)?;
        verify(&self.store, DIRECTORY, &self.locked)
    }

    fn verify_head(&self, head: Option<&File>) -> io::Result<()> {
        match head {
            Some(file) => verify(&self.locked, HEAD, file),
            None => match stat_name(&self.locked, HEAD) {
                Err(Errno::ENOENT) => Ok(()),
                Err(e) => Err(e.into()),
                Ok(_) => Err(invalid("unexpected existing replay bookmark")),
            },
        }
    }

    pub(super) fn replace(&self, bytes: &[u8]) -> io::Result<()> {
        let mut entries = self.entries.lock();
        self.verify_namespace()?;
        self.verify_head(entries.head.as_ref())?;
        if let Some(stale) = entries.stale.take() {
            verify(&self.locked, STAGING, &stale)?;
            unlinkat(&self.locked, STAGING, UnlinkatFlags::NoRemoveDir)?;
        }
        let mut file = File::from(openat(
            &self.locked,
            STAGING,
            FILE | OFlag::O_WRONLY | OFlag::O_CREAT | OFlag::O_EXCL,
            Mode::S_IRUSR | Mode::S_IWUSR,
        )?);
        file.write_all(bytes)?;
        file.sync_all()?;
        self.verify_namespace()?;
        self.verify_head(entries.head.as_ref())?;
        verify(&self.locked, STAGING, &file)?;
        renameat(&self.locked, STAGING, &self.locked, HEAD)?;
        self.locked.sync_all()?;
        self.verify_namespace()?;
        verify(&self.locked, HEAD, &file)?;
        entries.head = Some(file);
        Ok(())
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
        return Err(invalid(
            "creating a replay store requires a new directory name",
        ));
    }
    // The existing path-based API also permits resuming the working directory.
    let store = File::from(open(root, DIR, Mode::empty())?);
    let parent = File::from(openat(&store, "..", DIR, Mode::empty())?);
    Ok((parent, store))
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn stat_name(parent: &File, name: &str) -> nix::Result<FileStat> {
    fstatat(parent, name, AtFlags::AT_SYMLINK_NOFOLLOW)
}

fn regular(stat: &FileStat) -> bool {
    SFlag::from_bits_truncate(stat.st_mode) == SFlag::S_IFREG && stat.st_nlink == 1
}

fn same_object(held: &FileStat, named: &FileStat) -> io::Result<()> {
    if held.st_dev != named.st_dev || held.st_ino != named.st_ino {
        return Err(invalid("replay registry entry changed under writer lock"));
    }
    Ok(())
}

fn open_regular(parent: &File, name: &str) -> io::Result<Option<File>> {
    let before = match stat_name(parent, name) {
        Err(Errno::ENOENT) => return Ok(None),
        stat => stat?,
    };
    if !regular(&before) {
        return Err(invalid(
            "replay registry entry must be a singly linked regular file",
        ));
    }
    let file = File::from(openat(parent, name, FILE | OFlag::O_RDONLY, Mode::empty())?);
    same_object(&before, &fstat(&file)?)?;
    verify(parent, name, &file)?;
    Ok(Some(file))
}

fn verify(parent: &File, name: &str, file: &File) -> io::Result<()> {
    let held = fstat(file)?;
    let named = stat_name(parent, name)?;
    same_object(&held, &named)?;
    if SFlag::from_bits_truncate(held.st_mode) == SFlag::S_IFREG && !regular(&named) {
        return Err(invalid("linked replay registry file"));
    }
    Ok(())
}
