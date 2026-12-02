// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! One immutable head and one staging name relative to a pinned directory.

use nix::errno::Errno;
use nix::fcntl::{AtFlags, OFlag, openat, renameat};
use nix::sys::stat::{FileStat, Mode, SFlag, fstat, fstatat};
use nix::unistd::{UnlinkatFlags, unlinkat};
use parking_lot::Mutex;
use std::fs::File;
use std::io;
use std::os::unix::fs::MetadataExt;

pub(super) const DIR: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_CLOEXEC);
const FILE: OFlag = OFlag::O_NOFOLLOW
    .union(OFlag::O_CLOEXEC)
    .union(OFlag::O_NONBLOCK);

#[derive(Debug)]
pub(super) struct AtomicHead {
    pub(super) dir: File,
    live: &'static str,
    temp: &'static str,
    // Keep the observed inodes alive across workers to exclude inode reuse.
    entries: Mutex<Entries>,
}

#[derive(Debug)]
struct Entries {
    head: Option<File>,
    stale: Option<File>,
}

impl AtomicHead {
    pub(super) fn open(
        dir: File,
        live: &'static str,
        temp: &'static str,
        create: bool,
    ) -> io::Result<Self> {
        let head = open_regular(&dir, live)?;
        let stale = open_regular(&dir, temp)?;
        if create && (head.is_some() || stale.is_some()) {
            return Err(invalid("unexpected head or staging file in new directory"));
        }
        if !create && head.is_none() {
            return Err(io::Error::new(io::ErrorKind::NotFound, live));
        }
        Ok(Self {
            dir,
            live,
            temp,
            entries: Mutex::new(Entries { head, stale }),
        })
    }

    fn verify_head(&self, head: Option<&File>) -> io::Result<()> {
        match head {
            Some(file) => verify(&self.dir, self.live, file),
            None => expect_absent(&self.dir, self.live),
        }
    }

    pub(super) fn verify_live(&self) -> io::Result<()> {
        self.verify_head(self.entries.lock().head.as_ref())
    }

    pub(super) fn read<T, E: From<io::Error>>(
        &self,
        read: impl FnOnce(&File) -> Result<T, E>,
    ) -> Result<T, E> {
        let entries = self.entries.lock();
        let file = entries
            .head
            .as_ref()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, self.live))?;
        verify(&self.dir, self.live, file)?;
        let result = read(file)?;
        verify(&self.dir, self.live, file)?;
        Ok(result)
    }

    fn remove_known_staging(&self, entries: &mut Entries) -> io::Result<bool> {
        if let Some(stale) = entries.stale.as_ref() {
            verify(&self.dir, self.temp, stale)?;
            unlinkat(&self.dir, self.temp, UnlinkatFlags::NoRemoveDir)?;
            entries.stale = None;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub(super) fn finish_recovery(&self) -> io::Result<()> {
        let mut entries = self.entries.lock();
        self.verify_head(entries.head.as_ref())?;
        if self.remove_known_staging(&mut entries)? {
            self.dir.sync_all()?;
        } else {
            expect_absent(&self.dir, self.temp)?;
        }
        self.verify_head(entries.head.as_ref())
    }

    pub(super) fn replace<E: From<io::Error>>(
        &self,
        namespace: impl Fn() -> io::Result<()>,
        write: impl FnOnce(&mut File) -> Result<(), E>,
        check: impl FnOnce(&mut File) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut entries = self.entries.lock();
        namespace()?;
        self.verify_head(entries.head.as_ref())?;
        let _ = self.remove_known_staging(&mut entries)?;
        let mut file = File::from(
            openat(
                &self.dir,
                self.temp,
                FILE | OFlag::O_RDWR | OFlag::O_CREAT | OFlag::O_EXCL,
                Mode::S_IRUSR | Mode::S_IWUSR,
            )
            .map_err(io::Error::from)?,
        );
        write(&mut file)?;
        file.sync_all()?;
        check(&mut file)?;
        namespace()?;
        self.verify_head(entries.head.as_ref())?;
        verify(&self.dir, self.temp, &file)?;
        renameat(&self.dir, self.temp, &self.dir, self.live).map_err(io::Error::from)?;
        self.dir.sync_all()?;
        namespace()?;
        verify(&self.dir, self.live, &file)?;
        entries.head = Some(file);
        Ok(())
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn stat_name(parent: &File, name: &str) -> nix::Result<FileStat> {
    fstatat(parent, name, AtFlags::AT_SYMLINK_NOFOLLOW)
}

pub(super) fn expect_absent(parent: &File, name: &str) -> io::Result<()> {
    match stat_name(parent, name) {
        Err(Errno::ENOENT) => Ok(()),
        Err(e) => Err(e.into()),
        Ok(_) => Err(invalid("unexpected existing replay-store entry")),
    }
}

fn regular(stat: &FileStat) -> bool {
    SFlag::from_bits_truncate(stat.st_mode) == SFlag::S_IFREG && stat.st_nlink == 1
}

pub(super) fn same_object(held: &FileStat, named: &FileStat) -> io::Result<()> {
    if held.st_dev != named.st_dev || held.st_ino != named.st_ino {
        return Err(invalid("replay-store entry changed under writer lock"));
    }
    Ok(())
}

pub(super) fn open_regular(parent: &File, name: &str) -> io::Result<Option<File>> {
    open_regular_with(parent, name, OFlag::O_RDONLY)
}

pub(super) fn open_regular_with(
    parent: &File,
    name: &str,
    access: OFlag,
) -> io::Result<Option<File>> {
    let before = match stat_name(parent, name) {
        Err(Errno::ENOENT) => return Ok(None),
        stat => stat?,
    };
    if !regular(&before) {
        return Err(invalid("expected a singly linked regular file"));
    }
    let file = File::from(openat(parent, name, FILE | access, Mode::empty())?);
    same_object(&before, &fstat(&file)?)?;
    verify(parent, name, &file)?;
    Ok(Some(file))
}

pub(super) fn unlink_pinned(parent: &File, name: &str, file: &File) -> io::Result<()> {
    match verify(parent, name, file) {
        Ok(()) => unlinkat(parent, name, UnlinkatFlags::NoRemoveDir)?,
        // An earlier unlink may have succeeded before its directory sync.
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    if file.metadata()?.nlink() != 0 {
        return Err(io::Error::other(
            "released replay-store inode is still linked",
        ));
    }
    parent.sync_all()
}

pub(super) fn verify(parent: &File, name: &str, file: &File) -> io::Result<()> {
    let held = fstat(file)?;
    let named = stat_name(parent, name)?;
    same_object(&held, &named)?;
    if SFlag::from_bits_truncate(held.st_mode) == SFlag::S_IFREG && !regular(&named) {
        return Err(invalid("linked replay-store file"));
    }
    Ok(())
}
