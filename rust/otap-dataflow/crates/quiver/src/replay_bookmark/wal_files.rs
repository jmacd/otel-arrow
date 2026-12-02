// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::ReplayBookmark;
use super::atomic_head::{
    DIR, expect_absent, open_regular, open_regular_with, same_object, unlink_pinned, verify,
};
use nix::dir::Dir;
use nix::fcntl::{OFlag, openat};
use nix::sys::stat::{Mode, fstat};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;

const ACTIVE: &str = "quiver.wal";

#[derive(Debug)]
struct Pins {
    active: Option<File>,
    rotated: BTreeMap<u64, Rotation>,
}

#[derive(Debug)]
struct Rotation {
    // Reuse the canonical name at every admission barrier.
    name: String,
    file: File,
}

/// One pin per named WAL inode. The writer and recovery readers use
/// independent open file descriptions so a scan cannot move the append cursor.
#[derive(Debug)]
pub(crate) struct WalFiles {
    pub(super) dir: File,
    pins: Mutex<Pins>,
}

impl ReplayBookmark {
    pub(crate) fn wal_files(&self) -> io::Result<&WalFiles> {
        self.registry.wal_files()
    }

    /// Name operations can block. The worker keeps the writer lock and checks
    /// the directory on both sides, including when its caller is cancelled.
    pub(crate) async fn wal_io<T: Send + 'static>(
        self: &Arc<Self>,
        op: impl FnOnce(&WalFiles) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let owner = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let result = op(owner.wal_files()?)?;
            let _ = owner.wal_files()?;
            Ok(result)
        })
        .await
        .map_err(io::Error::other)?
    }
}

impl WalFiles {
    pub(super) fn open(dir: File, max_rotated: u16) -> io::Result<Self> {
        let mut rotated = BTreeMap::new();
        let mut names = Dir::from_fd(openat(&dir, ".", DIR, Mode::empty())?)?;
        for entry in names.iter() {
            let entry = entry?;
            let Ok(name) = entry.file_name().to_str() else {
                continue;
            };
            let Some(suffix) = name.strip_prefix("quiver.wal.") else {
                continue;
            };
            let digits = suffix.strip_prefix('+').unwrap_or(suffix);
            if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                continue;
            }
            let id = suffix.parse::<u64>().map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "invalid WAL rotation suffix")
            })?;
            if id == 0 || suffix != id.to_string() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "noncanonical WAL rotation name",
                ));
            }
            if rotated.len() >= usize::from(max_rotated) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "WAL rotation count exceeds max_rotated_files",
                ));
            }
            let file = open_regular(&dir, name)?.ok_or(io::ErrorKind::NotFound)?;
            let _ = rotated.insert(
                id,
                Rotation {
                    name: name.into(),
                    file,
                },
            );
        }
        let active = open_regular_with(&dir, ACTIVE, OFlag::O_RDWR)?;
        Ok(Self {
            dir,
            pins: Mutex::new(Pins { active, rotated }),
        })
    }

    pub(crate) fn rotations(&self) -> Vec<u64> {
        self.pins.lock().rotated.keys().copied().collect()
    }

    pub(crate) fn has_active(&self) -> bool {
        self.pins.lock().active.is_some()
    }

    pub(crate) fn verify_active(&self) -> io::Result<()> {
        let pins = self.pins.lock();
        verify(
            &self.dir,
            ACTIVE,
            pins.active.as_ref().ok_or(io::ErrorKind::NotFound)?,
        )
    }

    pub(crate) fn verify(&self) -> io::Result<()> {
        let pins = self.pins.lock();
        match &pins.active {
            Some(f) => verify(&self.dir, ACTIVE, f)?,
            None => expect_absent(&self.dir, ACTIVE)?,
        }
        for rotation in pins.rotated.values() {
            verify(&self.dir, &rotation.name, &rotation.file)?;
        }
        Ok(())
    }

    pub(crate) fn reader(&self, rotation: Option<u64>) -> io::Result<File> {
        let pins = self.pins.lock();
        let (name, pin) = match rotation {
            None => (ACTIVE, pins.active.as_ref().ok_or(io::ErrorKind::NotFound)?),
            Some(id) => {
                let r = pins.rotated.get(&id).ok_or(io::ErrorKind::NotFound)?;
                (r.name.as_str(), &r.file)
            }
        };
        let file = open_regular(&self.dir, name)?.ok_or(io::ErrorKind::NotFound)?;
        same_object(&fstat(pin)?, &fstat(&file)?)?;
        Ok(file)
    }

    pub(crate) fn active_writer(&self, allow_create: bool) -> io::Result<File> {
        let mut pins = self.pins.lock();
        if let Some(f) = &pins.active {
            verify(&self.dir, ACTIVE, f)?;
            return f.try_clone();
        }
        if !allow_create {
            return Err(io::ErrorKind::NotFound.into());
        }
        let file = File::from(openat(
            &self.dir,
            ACTIVE,
            OFlag::O_CREAT | OFlag::O_EXCL | OFlag::O_RDWR | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            Mode::S_IRUSR | Mode::S_IWUSR,
        )?);
        verify(&self.dir, ACTIVE, &file)?;
        pins.active = Some(file.try_clone()?);
        Ok(file)
    }

    pub(crate) fn rotate(&self, id: u64, readonly: bool) -> io::Result<()> {
        let mut pins = self.pins.lock();
        let name = format!("{ACTIVE}.{id}");
        let file = pins.active.as_ref().ok_or(io::ErrorKind::NotFound)?;
        verify(&self.dir, ACTIVE, file)?;
        expect_absent(&self.dir, &name)?;
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        nix::fcntl::renameat2(
            &self.dir,
            ACTIVE,
            &self.dir,
            name.as_str(),
            nix::fcntl::RenameFlags::RENAME_NOREPLACE,
        )?;
        #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
        nix::fcntl::renameat(&self.dir, ACTIVE, &self.dir, name.as_str())?;
        if readonly {
            file.set_permissions(std::fs::Permissions::from_mode(0o440))?;
        }
        self.dir.sync_all()?;
        verify(&self.dir, &name, file)?;
        let file = pins.active.take().expect("verified active file");
        let _ = pins.rotated.insert(id, Rotation { name, file });
        Ok(())
    }

    pub(crate) fn purge(&self, id: u64) -> io::Result<()> {
        let mut pins = self.pins.lock();
        let r = pins.rotated.get(&id).ok_or(io::ErrorKind::NotFound)?;
        unlink_pinned(&self.dir, &r.name, &r.file)?;
        let _ = pins.rotated.remove(&id);
        Ok(())
    }

    pub(crate) fn sync_dir(&self) -> io::Result<()> {
        self.dir.sync_all()
    }
}
