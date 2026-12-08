// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::super::atomic_head::{expect_absent, open_regular, same_object, unlink_pinned, verify};
use crate::segment::{OpenSegment, SegmentError, SegmentReader, SegmentWriter};
use nix::fcntl::{OFlag, openat};
use nix::sys::stat::{Mode, fstat};
use std::{
    fs::File,
    io,
    num::{NonZeroU8, NonZeroU64},
    path::Path,
};

#[derive(Debug)]
pub(super) struct Slots {
    held: Vec<Option<File>>,
    limit: NonZeroU64,
}

fn name(slot: usize) -> String {
    format!("object-{slot:02x}.qseg")
}

impl Slots {
    pub(super) fn open(dir: &File, count: NonZeroU8, limit: NonZeroU64) -> io::Result<Self> {
        let held = (0..usize::from(count.get()))
            .map(|i| open_regular(dir, &name(i)))
            .collect::<io::Result<Vec<_>>>()?;
        Ok(Self { held, limit })
    }

    pub(super) fn verify(&self, dir: &File) -> io::Result<()> {
        for (i, slot) in self.held.iter().enumerate() {
            match slot {
                Some(file) => verify(dir, &name(i), file)?,
                None => expect_absent(dir, &name(i))?,
            }
        }
        Ok(())
    }

    pub(super) fn read(&self, dir: &File, slot: u8) -> Result<SegmentReader, SegmentError> {
        let held = self
            .held
            .get(usize::from(slot))
            .and_then(Option::as_ref)
            .ok_or_else(|| io::Error::other("missing checkpoint object"))?;
        let path = name(usize::from(slot));
        let file =
            open_regular(dir, &path)?.ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
        same_object(
            &fstat(held).map_err(io::Error::from)?,
            &fstat(&file).map_err(io::Error::from)?,
        )?;
        let reader = SegmentReader::read_file(&file, Path::new(&path), self.limit.get())?;
        verify(dir, &path, held)?;
        Ok(reader)
    }

    pub(super) fn write(&mut self, dir: &File, segment: OpenSegment) -> Result<u8, SegmentError> {
        let slot = self
            .held
            .iter()
            .position(Option::is_none)
            .ok_or_else(|| io::Error::other("checkpoint object arena full"))?;
        let path = name(slot);
        let mut file = File::from(
            openat(
                dir,
                path.as_str(),
                OFlag::O_RDWR
                    | OFlag::O_CREAT
                    | OFlag::O_EXCL
                    | OFlag::O_NOFOLLOW
                    | OFlag::O_CLOEXEC,
                Mode::S_IRUSR | Mode::S_IWUSR,
            )
            .map_err(io::Error::from)?,
        );
        SegmentWriter::write_checkpoint(&mut file, segment, self.limit.get(), Path::new(&path))?;
        file.sync_all()?;
        dir.sync_all()?;
        verify(dir, &path, &file)?;
        self.held[slot] = Some(file);
        Ok(slot as u8)
    }

    pub(super) fn retain(&mut self, dir: &File, live: &[u8]) -> io::Result<()> {
        self.verify(dir)?;
        for &slot in live {
            if self.held.get(usize::from(slot)).is_none_or(Option::is_none) {
                return Err(io::Error::other(
                    "published checkpoint references missing object",
                ));
            }
        }
        for (i, slot) in self.held.iter_mut().enumerate() {
            if let Some(file) = slot
                && !live.contains(&(i as u8))
            {
                unlink_pinned(dir, &name(i), file)?;
                *slot = None;
            }
        }
        Ok(())
    }
}
