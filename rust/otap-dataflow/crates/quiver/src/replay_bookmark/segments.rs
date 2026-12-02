// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::ReplayBookmark;
use super::atomic_head::{DIR, open_regular, verify};
use crate::segment::SegmentSeq;
use nix::dir::Dir;
use nix::fcntl::{OFlag, openat};
use nix::sys::stat::Mode;
use nix::unistd::{UnlinkatFlags, unlinkat};
use std::fs::File;
use std::io;
use std::os::unix::fs::MetadataExt;

impl ReplayBookmark {
    pub(crate) fn segment_entries(&self) -> io::Result<Dir> {
        let dir = self.registry.segment_dir()?;
        // Each inventory owns its directory offset; otherwise a second scan
        // could start at EOF on the pinned descriptor.
        Ok(Dir::from_fd(openat(dir, ".", DIR, Mode::empty())?)?)
    }

    pub(crate) fn open_segment(&self, seq: SegmentSeq) -> io::Result<File> {
        open_regular(self.registry.segment_dir()?, &seq.filename())?
            .ok_or_else(|| io::ErrorKind::NotFound.into())
    }

    pub(crate) fn create_segment(&self, seq: SegmentSeq) -> io::Result<File> {
        let dir = self.registry.segment_dir()?;
        let name = seq.filename();
        let file = File::from(openat(
            dir,
            name.as_str(),
            OFlag::O_CREAT | OFlag::O_EXCL | OFlag::O_RDWR | OFlag::O_CLOEXEC | OFlag::O_NOFOLLOW,
            Mode::S_IRUSR | Mode::S_IWUSR,
        )?);
        verify(dir, &name, &file)?;
        Ok(file)
    }

    pub(crate) fn verify_segment(&self, seq: SegmentSeq, file: &File) -> io::Result<()> {
        verify(self.registry.segment_dir()?, &seq.filename(), file)
    }

    pub(crate) fn sync_segments(&self) -> io::Result<()> {
        self.registry.segment_dir()?.sync_all()
    }

    pub(crate) fn unlink_segment(&self, seq: SegmentSeq, file: &File) -> io::Result<()> {
        let dir = self.registry.segment_dir()?;
        let name = seq.filename();
        match verify(dir, &name, file) {
            Ok(()) => unlinkat(dir, name.as_str(), UnlinkatFlags::NoRemoveDir)?,
            // A previous unlink may have succeeded before its directory sync
            // failed. Absence of the name alone does not prove reclamation.
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        if file.metadata()?.nlink() != 0 {
            return Err(io::Error::other("released segment inode is still linked"));
        }
        dir.sync_all()?;
        let _ = self.registry.segment_dir()?;
        Ok(())
    }
}
