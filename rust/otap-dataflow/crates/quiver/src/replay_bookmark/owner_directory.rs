// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! A private owner-only store, named relative to an already provisioned parent.
//! The parent is the authority even if one of its ancestors is renamed.

use super::DurabilityMode;
use super::atomic_head::{DIR, verify};
use nix::dir::Dir;
use nix::fcntl::{AtFlags, openat};
use nix::sys::stat::{Mode, SFlag, fstat, fstatat, mkdirat};
use nix::unistd::geteuid;
use std::fs::File;
use std::io;
use std::os::fd::BorrowedFd;

#[derive(Debug)]
pub(crate) struct OwnerDirectory {
    parent: File,
    name: String,
}

impl OwnerDirectory {
    pub(crate) fn new(parent: BorrowedFd<'_>, name: &str) -> io::Result<Self> {
        if name.is_empty()
            || name.len() > 128
            || matches!(name, "." | "..")
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected one ASCII replay directory name of 1-128 bytes",
            ));
        }
        Ok(Self {
            parent: parent.try_clone_to_owned()?.into(),
            name: name.into(),
        })
    }

    pub(super) fn open(&self, create: bool) -> io::Result<File> {
        private_dir(&self.parent)?;
        // Check the capability supports directory barriers before creating anything.
        self.parent.sync_all()?;
        if create {
            mkdirat(&self.parent, self.name.as_str(), Mode::S_IRWXU)?;
        }
        let store = File::from(openat(
            &self.parent,
            self.name.as_str(),
            DIR,
            Mode::empty(),
        )?);
        self.verify(&store)?;
        self.parent.sync_all()?;
        Ok(store)
    }

    pub(super) fn verify(&self, store: &File) -> io::Result<()> {
        private_dir(&self.parent)?;
        private_dir(store)?;
        verify(&self.parent, &self.name, store)
    }
}

pub(super) fn private_dir(dir: &File) -> io::Result<()> {
    let stat = fstat(dir)?;
    if SFlag::from_bits_truncate(stat.st_mode) != SFlag::S_IFDIR
        || stat.st_uid != geteuid().as_raw()
        || stat.st_mode & 0o777 != 0o700
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "owner directory must belong to the effective UID with mode 0700",
        ));
    }
    Ok(())
}

// Inspect beneath the lock before WAL repair, expiry, or stale-file cleanup.
// In particular, never ignore a subscriber's progress to free its segments.
pub(super) fn check_layout(store: &File, durability: DurabilityMode) -> io::Result<()> {
    let mut entries = Dir::from_fd(openat(store, ".", DIR, Mode::empty())?)?;
    for entry in entries.iter() {
        let entry = entry?;
        let name = entry.file_name();
        match name.to_bytes() {
            b"." | b".." => continue,
            b"quiver.replay" | b"segments" => {}
            b"wal" if durability == DurabilityMode::Wal => {}
            s if s.ends_with(b"_checkpoints") => {}
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "unexpected owner-store entry (subscriber progress is not supported)",
                ));
            }
        }
        let dir = File::from(openat(store, name, DIR, Mode::empty())?);
        private_dir(&dir)?;
        let mut files = Dir::from_fd(openat(&dir, ".", DIR, Mode::empty())?)?;
        for file in files.iter() {
            let file = file?;
            if matches!(file.file_name().to_bytes(), b"." | b"..") {
                continue;
            }
            let st = fstatat(&dir, file.file_name(), AtFlags::AT_SYMLINK_NOFOLLOW)?;
            if SFlag::from_bits_truncate(st.st_mode) != SFlag::S_IFREG
                || st.st_nlink != 1
                || st.st_uid != geteuid().as_raw()
                || st.st_mode & 0o7022 != 0
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "untrusted file in replay owner directory",
                ));
            }
        }
    }
    Ok(())
}
