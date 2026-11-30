// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Single-owner retention of a contiguous segment suffix and, in WAL mode,
//! the exact admitted byte range not yet covered by those segments.

use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::config::DurabilityMode;
use crate::error::{QuiverError, Result};
use crate::segment::{SegmentError, SegmentSeq};
use crate::wal::WalCoverage;

const DIRECTORY: &str = "quiver.replay";
const MAGIC: &[u8; 8] = b"QREPLAY1";
const WAL_MAGIC: &[u8; 8] = b"QREPLAY2";
const MAX_NAME: usize = 64;
// Both versions carry magic, incarnation, segment floor/end, name and CRC32.
// The WAL version inserts covered/accepted byte positions before the name.
const FIXED: usize = 8 + 16 + 8 + 8 + 4;

#[derive(Debug)]
pub(crate) struct BookmarkOpen {
    pub(crate) create: bool,
    pub(crate) name: String,
    pub(crate) incarnation: u128,
}

#[derive(Clone, Copy)]
struct Range {
    floor: u64,
    end: u64,
    wal: Option<WalCoverage>,
}

#[derive(Debug, Default)]
struct WalFrontiers {
    covered: AtomicU64,
    accepted: AtomicU64,
}

/// Updates may outlive a cancelled caller. The blocking write owns both the
/// writer lock and the update permit until its directory sync finishes.
#[derive(Debug)]
pub(crate) struct ReplayBookmark {
    directory: PathBuf,
    lock: File,
    name: String,
    incarnation: u128,
    updates: Arc<Mutex<()>>,
    floor: AtomicU64,
    end: AtomicU64,
    // Both are written under `updates`; `None` retains the v1 segment-only format.
    wal: Option<WalFrontiers>,
    failed: AtomicBool,
}

/// Keep publication fenced until both the WAL write and the admission
/// record are durable. An abandoned or panicking worker must require reopen
/// before its buffered bundle can be included in any segment.
pub(crate) struct WalAdmission {
    bookmark: Arc<ReplayBookmark>,
    _permit: OwnedMutexGuard<()>,
    finished: bool,
}

impl WalAdmission {
    pub(crate) fn accept(&self, start: u64, end: u64) -> Result<()> {
        self.bookmark.accept(start, end)
    }

    pub(crate) fn finish(mut self) {
        self.finished = true;
    }
}

impl Drop for WalAdmission {
    fn drop(&mut self) {
        if !self.finished {
            self.bookmark.stop_writes();
        }
    }
}

impl ReplayBookmark {
    pub(crate) fn open(
        root: &Path,
        request: Option<BookmarkOpen>,
        durability: DurabilityMode,
    ) -> Result<Option<Arc<Self>>> {
        let directory = root.join(DIRECTORY);
        let Some(request) = request else {
            return match fs::symlink_metadata(&directory) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
                Err(e) => Err(SegmentError::io(&directory, e).into()),
                Ok(_) => Err(QuiverError::invalid_config(
                    "bookmarked store requires explicit resume",
                )),
            };
        };
        if !cfg!(unix) {
            return Err(QuiverError::invalid_config(
                "replay bookmarks require Unix directory fsync",
            ));
        }
        if request.name.is_empty()
            || request.name.len() > MAX_NAME
            || !request
                .name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            return Err(QuiverError::invalid_config(
                "invalid replay bookmark name (use 1-64 ASCII letters, digits, hyphens or underscores)",
            ));
        }
        if request.create {
            // Never install a pin on an already-open or previously reclaimed suffix.
            fs::create_dir(root).map_err(|e| SegmentError::io(root, e))?;
            fs::create_dir(&directory).map_err(|e| SegmentError::io(&directory, e))?;
            let segments = root.join("segments");
            fs::create_dir(&segments).map_err(|e| SegmentError::io(segments, e))?;
            if durability == DurabilityMode::Wal {
                let wal = root.join("wal");
                fs::create_dir(&wal).map_err(|e| SegmentError::io(wal, e))?;
            }
        }
        let lock = File::open(&directory).map_err(|e| SegmentError::io(&directory, e))?;
        lock.try_lock()
            .map_err(|e| SegmentError::io(&directory, io::Error::other(e)))?;
        // Repeat barriers on resume: the preceding process may have seen a
        // successful rename before its directory sync completed.
        for path in [
            &directory,
            root,
            root.parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
        ] {
            File::open(path)
                .and_then(|f| f.sync_all())
                .map_err(|e| SegmentError::io(path, e))?;
        }
        let bookmark = Self {
            directory,
            lock,
            name: request.name,
            incarnation: request.incarnation,
            updates: Arc::new(Mutex::new(())),
            floor: AtomicU64::new(0),
            end: AtomicU64::new(0),
            wal: (durability == DurabilityMode::Wal).then(Default::default),
            failed: AtomicBool::new(false),
        };
        let path = bookmark.directory.join("bookmark");
        if request.create {
            bookmark
                .persist(bookmark.range())
                .map_err(|e| SegmentError::io(path, e))?;
        } else {
            let range = bookmark
                .load(&path)
                .map_err(|e| SegmentError::io(path, e))?;
            bookmark.floor.store(range.floor, Ordering::Relaxed);
            bookmark.end.store(range.end, Ordering::Relaxed);
            if let (Some(frontiers), Some(wal)) = (&bookmark.wal, range.wal) {
                frontiers.covered.store(wal.covered, Ordering::Relaxed);
                frontiers.accepted.store(wal.accepted, Ordering::Relaxed);
            }
        }
        Ok(Some(Arc::new(bookmark)))
    }

    fn load(&self, path: &Path) -> io::Result<Range> {
        let mut bytes = Vec::new();
        let _ = File::open(path)?
            .take((FIXED + 16 + MAX_NAME + 1) as u64)
            .read_to_end(&mut bytes)?;
        let invalid = || {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid replay bookmark or owner/incarnation/durability mismatch",
            )
        };
        let wal_len = if self.wal.is_some() { 16 } else { 0 };
        if bytes.len() != FIXED + wal_len + self.name.len() {
            return Err(invalid());
        }
        let (body, crc) = bytes.split_at(bytes.len() - 4);
        if &body[..8] != (if self.wal.is_some() { WAL_MAGIC } else { MAGIC })
            || body[8..24] != self.incarnation.to_le_bytes()
            || &body[40 + wal_len..] != self.name.as_bytes()
            || crc != crc32fast::hash(body).to_le_bytes()
        {
            return Err(invalid());
        }
        let floor = u64::from_le_bytes(body[24..32].try_into().expect("checked length"));
        let end = u64::from_le_bytes(body[32..40].try_into().expect("checked length"));
        if floor > end || end == u64::MAX {
            return Err(invalid());
        }
        let wal = self.wal.as_ref().map(|_| WalCoverage {
            covered: u64::from_le_bytes(body[40..48].try_into().expect("checked length")),
            accepted: u64::from_le_bytes(body[48..56].try_into().expect("checked length")),
        });
        if wal.is_some_and(|w| w.covered > w.accepted || (end == 0) != (w.covered == 0)) {
            return Err(invalid());
        }
        Ok(Range { floor, end, wal })
    }

    fn persist(&self, range: Range) -> io::Result<()> {
        let mut bytes =
            Vec::with_capacity(FIXED + self.name.len() + if range.wal.is_some() { 16 } else { 0 });
        bytes.extend_from_slice(if range.wal.is_some() {
            WAL_MAGIC
        } else {
            MAGIC
        });
        bytes.extend_from_slice(&self.incarnation.to_le_bytes());
        bytes.extend_from_slice(&range.floor.to_le_bytes());
        bytes.extend_from_slice(&range.end.to_le_bytes());
        if let Some(wal) = range.wal {
            bytes.extend_from_slice(&wal.covered.to_le_bytes());
            bytes.extend_from_slice(&wal.accepted.to_le_bytes());
        }
        bytes.extend_from_slice(self.name.as_bytes());
        bytes.extend_from_slice(&crc32fast::hash(&bytes).to_le_bytes());
        let temp = self.directory.join("bookmark.tmp");
        let mut file = File::create(&temp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(temp, self.directory.join("bookmark"))?;
        self.lock.sync_all()
    }

    pub(crate) fn floor(&self) -> SegmentSeq {
        SegmentSeq::new(self.floor.load(Ordering::Acquire))
    }

    pub(crate) fn end(&self) -> u64 {
        self.end.load(Ordering::Acquire)
    }

    pub(crate) fn wal_coverage(&self) -> Option<WalCoverage> {
        self.wal.as_ref().map(|frontiers| WalCoverage {
            covered: frontiers.covered.load(Ordering::Acquire),
            accepted: frontiers.accepted.load(Ordering::Acquire),
        })
    }

    fn range(&self) -> Range {
        Range {
            floor: self.floor().raw(),
            end: self.end(),
            wal: self.wal_coverage(),
        }
    }

    /// Called only after WAL file and directory durability, under the update permit.
    fn accept(&self, start: u64, end: u64) -> Result<()> {
        let mut range = self.range();
        let wal = range.wal.as_mut().expect("WAL bookmark");
        if wal.accepted != start || end <= start {
            return Err(QuiverError::invalid_config("noncontiguous WAL admission"));
        }
        wal.accepted = end;
        self.replace(range)?;
        self.wal
            .as_ref()
            .expect("WAL bookmark")
            .accepted
            .store(end, Ordering::Release);
        Ok(())
    }

    pub(crate) fn check_writable(&self) -> Result<()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(QuiverError::invalid_config(
                "replay store requires recovery after failed finalization or metadata update",
            ));
        }
        Ok(())
    }

    pub(crate) fn stop_writes(&self) {
        self.failed.store(true, Ordering::Release);
    }

    pub(crate) async fn lock_update(&self) -> Result<OwnedMutexGuard<()>> {
        let permit = self.updates.clone().lock_owned().await;
        self.check_writable()?;
        Ok(permit)
    }

    pub(crate) fn begin_admission(self: &Arc<Self>, permit: OwnedMutexGuard<()>) -> WalAdmission {
        WalAdmission {
            bookmark: Arc::clone(self),
            _permit: permit,
            finished: false,
        }
    }

    pub(crate) async fn advance(self: &Arc<Self>, floor: SegmentSeq) -> Result<()> {
        let permit = self.lock_update().await?;
        if floor == self.floor() {
            return Ok(());
        }
        if !(self.floor().raw()..=self.end()).contains(&floor.raw()) {
            return Err(QuiverError::invalid_config(
                "bookmark must advance within the finalized suffix",
            ));
        }
        let this = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            this.replace(Range {
                floor: floor.raw(),
                ..this.range()
            })?;
            // Only a completed directory barrier may weaken deletion protection.
            this.floor.store(floor.raw(), Ordering::Release);
            Ok(())
        })
        .await
        .map_err(|e| SegmentError::io(&self.directory, io::Error::other(e)))?
    }

    // The finalization worker owns the same update permit as advance().
    pub(crate) fn publish(
        &self,
        seq: SegmentSeq,
        covered: u64,
        _permit: &OwnedMutexGuard<()>,
    ) -> Result<()> {
        if seq.raw() != self.end() {
            return Err(QuiverError::invalid_config(
                "noncontiguous finalized replay segment",
            ));
        }
        let end = seq.next().raw();
        let mut range = Range {
            end,
            ..self.range()
        };
        if let Some(wal) = &mut range.wal {
            if covered <= wal.covered || covered > wal.accepted {
                return Err(QuiverError::invalid_config("invalid segment WAL coverage"));
            }
            wal.covered = covered;
        }
        self.replace(range)?;
        if let Some(frontiers) = &self.wal {
            frontiers.covered.store(covered, Ordering::Release);
        }
        self.end.store(end, Ordering::Release);
        Ok(())
    }

    fn replace(&self, range: Range) -> Result<()> {
        self.persist(range).map_err(|e| {
            self.stop_writes();
            SegmentError::io(&self.directory, e).into()
        })
    }
}
