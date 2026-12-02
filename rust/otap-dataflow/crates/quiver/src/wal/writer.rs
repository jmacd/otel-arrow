// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Write-ahead-log (WAL) writer for Quiver.
//!
//! The writer is responsible for appending Arrow payloads, rotating WAL
//! files when size thresholds are exceeded, and reclaiming durable space once
//! downstream consumers advance the consumer cursor. Safe offsets are always
//! validated against real entry boundaries so we never expose partially written
//! frames to readers.
//!
//! # WAL lifecycle at a glance
//!
//! ```text
//!   ingest thread                               wal writer
//! ---------------------------------------------------------------------------
//!   RecordBundle -> encode slots -> entry header -> fs writes -> fsync
//!                                      |                     |
//!                                      v                     v
//!                              consumer cursor <-- sidecar flush
//! ```
//!
//! * **Append path** - Every [`RecordBundle`] is serialized slot-by-slot into an
//!   in-memory buffer, hashed (CRC32), and written as one atomic entry. We track
//!   [`WalOffset`] so readers can correlate persisted bytes back to sequences.
//! * **Flush loop** - `flush_interval` and `max_unflushed_bytes` control when we
//!   call `flush()`/`sync_data()`. Tests can inspect thread-local flags to assert
//!   that durability barriers occurred.
//! * **Rotation** - When `rotation_target_bytes` is exceeded the active WAL file
//!   is renamed to `wal.n` (oldest files slide toward higher numbers) and a new
//!   header is seeded in-place. [`RotatedWalFile`] metadata keeps track of logical
//!   data ranges so stale files can be deleted after the cursor advances.
//! * **Cursor + sidecar** - Readers compute `WalConsumerCursor` values. The
//!   writer validates cursor boundaries, updates the cursor sidecar on disk,
//!   and relies on file rotation to eventually drop fully consumed bytes. The
//!   sidecar survives crashes so restarts resume from the last known safe offset
//!   even if a rotation has not run yet.
//! * **Global cap enforcement** - `max_wal_size` is measured across the active
//!   file plus rotated files. Exceeding the cap yields `WalAtCapacity` errors
//!   until downstream consumers free space.
//!
//! ## Offset coordinate systems (internal)
//!
//! > **Note for operators:** You don't need to understand this section.
//! > Just use `WalConsumerCursor::advance()` to track progress.
//!
//! Internally, cursor metadata uses two coordinate spaces:
//!
//! | Coordinate            | Measures                          | Stored in                          |
//! |-----------------------|-----------------------------------|------------------------------------|
//! | `wal_position`        | Position in the logical WAL       | `quiver.wal.cursor` sidecar        |
//! |                       | stream (stable across rotations)  |                                    |
//! | file offset           | Byte position within the active   | Derived at runtime via             |
//! |                       | WAL file (includes header)        | `to_file_offset()`                 |
//!
//! Each [`RotatedWalFile`] stores a `wal_position_end` representing the
//! WAL stream position at the *end* of that file. This lets `purge_rotated_files`
//! delete a file once `wal_position` exceeds its boundary.
//!
//! **Conversion:** `to_wal_position(file_offset)` adds data bytes from rotated
//! files to the per-file data position. `to_file_offset(wal_position)` reverses
//! the transformation, clamping to the active file's bounds.
//!
//! ## Lifecycle events
//!
//! | Event               | Trigger                                              |
//! |---------------------|------------------------------------------------------|
//! | **Rotation**        | Active file exceeds `rotation_target_bytes`          |
//! | **Purge**           | `wal_position` passes a rotated file's end           |
//! | **Backpressure**    | `aggregate_bytes > max_wal_size` or rotated file cap hit |
//!
//! ## Internal structure
//!
//! * [`WalWriter`] - the facade exposed to call sites. It orchestrates appends,
//!   compaction, and recovery by delegating to the pieces below.
//! * [`ActiveWalFile`] - owns the on-disk file handle plus the transient payload
//!   buffer. All direct I/O (seek, write, flush/fsync) flows through this type
//!   so we only mutate the OS file descriptor in one place.
//! * [`WalCoordinator`] - tracks policy decisions (rotation, global caps, and
//!   cursor sidecar state). It never touches raw I/O directly; instead it
//!   inspects `ActiveWalFile` lengths and requests actions.
//!
//! Splitting responsibilities this way keeps the append path easier to reason
//! about: `WalWriter` asks the coordinator for admission, streams bytes via the
//! active file, then records whatever book-keeping the coordinator dictates.
//!
//! ## Startup and recovery
//!
//! On [`WalWriter::open`]:
//!
//! 1. Read `quiver.wal.cursor` sidecar -> recover `wal_position`.
//! 2. Scan for rotated files (`wal.N`) and rebuild the `rotated_files` queue
//!    with WAL positions, ordered by the ranges recorded in their headers.
//! 3. Convert `wal_position` -> per-file offset inside the active WAL.
//! 4. Detect the highest sequence number across all files; resume from
//!    `highest + 1`.
//! 5. Position the file cursor at EOF and accept new appends.
//!
//! A missing or corrupt sidecar falls back to offset zero only if the
//! retained files still cover the beginning of the stream.
//!
//! ## Testing hooks
//!
//! * Failpoints in `test_support` simulate crashes before the cursor sidecar
//!   rename so we can verify idempotent recovery.
//! * `test_force_crash` skips drop-time flushes to model abrupt exits.
//!
//! See the reader module for how [`WalConsumerCursor`] values are derived
//! from WAL entries.
#![allow(dead_code)]

use std::collections::VecDeque;
use std::io::{self, ErrorKind, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncSeekExt, AsyncWriteExt};

use arrow_ipc::writer::StreamWriter;

use super::WalCoverage;
use crate::budget::DiskBudget;
use crate::logging::{otel_debug, otel_error, otel_info, otel_warn};
use crate::record_bundle::{PayloadRef, RecordBundle, SlotId};
use crate::replay_bookmark::ReplayBookmark;

use super::cursor_sidecar::CursorSidecar;
use super::header::{WAL_HEADER_MIN_LEN, WalHeader};
use super::reader::{WalReader, discover_rotated_wal_files};
use super::{
    ENTRY_HEADER_LEN, ENTRY_TYPE_RECORD_BUNDLE, MAX_ROTATION_TARGET_BYTES, WalConsumerCursor,
    WalError, WalResult,
};

// ---------------------------------------------------------------------------
// Default configuration constants
//
// These defaults balance durability, I/O efficiency, and recovery time. See
// ARCHITECTURE.md sec. "Configuration defaults and rationale" for background.
// ---------------------------------------------------------------------------

/// Default maximum aggregate size of active + rotated WAL files.
///
/// `u64::MAX` means unlimited--backpressure is only applied by
/// `max_rotated_files`.
pub const DEFAULT_MAX_WAL_SIZE: u64 = u64::MAX;

/// Minimum buffer capacity (bytes) below which we skip shrinking logic.
///
/// Shrinking tiny buffers isn't worth the bookkeeping overhead.
const SHRINK_THRESHOLD: usize = 64 * 1024; // 64 KB

/// Headroom added to high-water mark when shrinking the payload buffer.
///
/// Provides slack so minor fluctuations don't trigger immediate reallocation.
const SHRINK_HEADROOM: usize = 4 * 1024; // 4 KB

/// Default decay rate for the payload buffer high-water mark.
///
/// Expressed as a fraction (numerator, denominator). After each append,
/// `high_water = high_water * numerator / denominator`. The default (15, 16)
/// gives ~6% decay per append, meaning ~37 appends to decay to 10% of peak.
///
/// Slower decay (e.g., 31/32) holds memory longer but is safer against thrashing.
/// Faster decay (e.g., 7/8) reclaims memory faster but may reallocate more often.
pub const DEFAULT_BUFFER_DECAY_RATE: (usize, usize) = (15, 16);

/// Default maximum number of rotated WAL files to retain.
///
/// New rotations are blocked when this limit is reached; the writer returns
/// `WalAtCapacity` until the cursor advances and older files are purged.
/// Eight rotated files is a reasonable trade-off: it keeps enough history for
/// slow consumers while limiting disk footprint and recovery scan time.
pub const DEFAULT_MAX_ROTATED_FILES: usize = 8;

/// Default size threshold (in bytes) that triggers WAL file rotation.
///
/// 64 MiB keeps individual files manageable for sequential scans while
/// amortizing rotation overhead (header writes, renames).
pub const DEFAULT_ROTATION_TARGET_BYTES: u64 = 64 * 1024 * 1024;

/// Controls when the WAL flushes data to disk.
///
/// Flushing calls `fsync()` to ensure data reaches stable storage. More frequent
/// flushes improve durability but reduce throughput.
#[derive(Debug, Clone, Default)]
pub(crate) enum FlushPolicy {
    /// Flush after every write. Safest but slowest.
    #[default]
    Immediate,
    /// Flush when unflushed bytes exceed the threshold.
    EveryNBytes(u64),
    /// Flush when elapsed time since last flush exceeds the duration.
    EveryDuration(Duration),
    /// Flush when either bytes or duration threshold is exceeded.
    /// This is the recommended policy for production.
    BytesOrDuration { bytes: u64, duration: Duration },
}

/// Low-level tunables for the WAL writer.
///
/// Most users should use [`WalWriterOptions::new()`] with defaults, then
/// customize via the builder methods:
///
/// ```ignore
/// let options = WalWriterOptions::new(path, hash, FlushPolicy::Immediate)
///     .with_max_wal_size(1024 * 1024 * 1024)  // 1 GB cap
///     .with_rotation_target_bytes(64 * 1024 * 1024);  // 64 MB per file
/// ```
#[derive(Debug, Clone)]
pub(crate) struct WalWriterOptions {
    /// For an explicitly resumed replay store, the bookmark is authoritative
    /// for both segment coverage and the last durable admission.
    pub(crate) replay: Option<WalCoverage>,
    /// Filesystem authority supplied by the engine for a bookmarked WAL.
    pub(crate) owner: Option<Arc<ReplayBookmark>>,
    /// Path to the active WAL file (e.g., `wal/quiver.wal`).
    pub path: PathBuf,
    /// Hash of segment configuration; mismatches reject existing files.
    pub segment_cfg_hash: [u8; 16],
    /// When to call `fsync()` for durability.
    pub flush_policy: FlushPolicy,
    /// Maximum aggregate size of active + rotated files (default: unlimited).
    pub max_wal_size: u64,
    /// Maximum number of rotated files to keep (default: 8).
    pub max_rotated_files: usize,
    /// Rotate the active file when it exceeds this size (default: 64 MB).
    pub rotation_target_bytes: u64,
    /// Decay rate for the payload buffer high-water mark (numerator, denominator).
    ///
    /// Controls how quickly the buffer shrinks after a spike in usage.
    /// Default is (15, 16) for ~6% decay per append.
    pub buffer_decay_rate: (usize, usize),
    /// Optional shared disk budget for tracking WAL usage alongside segments.
    ///
    /// When provided, WAL bytes are recorded in this budget, enabling unified
    /// disk capacity management across all engine components.
    pub budget: Option<Arc<DiskBudget>>,
    /// Whether to set rotated WAL files to read-only after rotation.
    ///
    /// When `true` (the default), rotated WAL files are `chmod`-ed to `0o440`
    /// (Unix) or marked read-only (other platforms) to prevent accidental
    /// corruption.  When `false`, the permission change is skipped -- this is
    /// necessary on filesystems that do not support `chmod` (e.g., SMB/CIFS
    /// mounts, certain Kubernetes volumeMounts).
    pub enforce_file_readonly: bool,
}

impl WalWriterOptions {
    pub const fn new(path: PathBuf, segment_cfg_hash: [u8; 16], flush_policy: FlushPolicy) -> Self {
        Self {
            replay: None,
            owner: None,
            path,
            segment_cfg_hash,
            flush_policy,
            max_wal_size: DEFAULT_MAX_WAL_SIZE,
            max_rotated_files: DEFAULT_MAX_ROTATED_FILES,
            rotation_target_bytes: DEFAULT_ROTATION_TARGET_BYTES,
            buffer_decay_rate: DEFAULT_BUFFER_DECAY_RATE,
            budget: None,
            enforce_file_readonly: true,
        }
    }

    pub const fn with_flush_policy(mut self, policy: FlushPolicy) -> Self {
        self.flush_policy = policy;
        self
    }

    pub const fn with_max_wal_size(mut self, max_bytes: u64) -> Self {
        self.max_wal_size = max_bytes;
        self
    }

    pub fn with_max_rotated_files(mut self, max_files: usize) -> Self {
        self.max_rotated_files = max_files.max(1);
        self
    }

    pub fn with_rotation_target(mut self, target_bytes: u64) -> Self {
        self.rotation_target_bytes = target_bytes.clamp(1, MAX_ROTATION_TARGET_BYTES);
        self
    }

    /// Sets the shared disk budget for unified capacity tracking.
    ///
    /// When provided, WAL bytes are recorded in this budget, allowing the
    /// `DiskBudget` to track total disk usage across WAL files, segments,
    /// and other engine components.
    pub fn with_budget(mut self, budget: Arc<DiskBudget>) -> Self {
        self.budget = Some(budget);
        self
    }

    /// Controls whether rotated WAL files are set to read-only.
    ///
    /// Pass `false` on filesystems that don't support `chmod`
    /// (e.g., certain Kubernetes volumeMounts, Azure Files SMB mounts).
    pub const fn with_enforce_file_readonly(mut self, enforce: bool) -> Self {
        self.enforce_file_readonly = enforce;
        self
    }

    /// Sets the decay rate for the payload buffer high-water mark.
    ///
    /// Expressed as a fraction (numerator, denominator). After each append,
    /// `high_water = high_water * numerator / denominator`.
    ///
    /// - Slower decay (e.g., 31/32): holds memory longer, safer against thrashing
    /// - Faster decay (e.g., 7/8): reclaims memory faster, may reallocate more
    ///
    /// Default is (15, 16) for ~6% decay per append.
    ///
    /// # Errors
    ///
    /// Returns `InvalidConfig` from `WalWriter::open()` if:
    /// - `denominator` is zero
    /// - `numerator >= denominator` (no decay would occur)
    pub const fn with_buffer_decay_rate(mut self, numerator: usize, denominator: usize) -> Self {
        self.buffer_decay_rate = (numerator, denominator);
        self
    }

    /// Validates the configuration, returning an error if any values are invalid.
    fn validate(&self) -> WalResult<()> {
        let (numerator, denominator) = self.buffer_decay_rate;
        if denominator == 0 {
            otel_error!("quiver.wal.init", reason = "invalid_config",);
            return Err(WalError::InvalidConfig(
                "buffer_decay_rate denominator must be positive",
            ));
        }
        if numerator >= denominator {
            otel_error!(
                "quiver.wal.init",
                numerator,
                denominator,
                reason = "invalid_config",
                message = "numerator must be less than denominator for decay",
            );
            return Err(WalError::InvalidConfig(
                "buffer_decay_rate numerator must be less than denominator for decay",
            ));
        }
        Ok(())
    }

    async fn sync_directory(&self) -> WalResult<()> {
        #[cfg(unix)]
        if let Some(owner) = &self.owner {
            owner.wal_io(|wal| wal.sync_dir()).await?;
            return Ok(());
        }
        sync_parent_dir(&self.path).await
    }

    async fn validate_tail(&self, wal: WalCoverage) -> WalResult<()> {
        let path = self.path.clone();
        let owner = self.owner.clone();
        let hash = self.segment_cfg_hash;
        tokio::task::spawn_blocking(move || {
            for entry in super::MultiFileWalReader::open_for_replay(path, owner.as_deref(), hash)?
                .required_tail(wal.covered, wal.accepted)?
            {
                let _ = super::ReplayBundle::from_wal_entry(&entry?)
                    .ok_or(WalError::InvalidEntry("undecodable accepted WAL bundle"))?;
            }
            Ok(())
        })
        .await
        .map_err(io::Error::other)?
    }

    async fn active(&self, allow_create: bool) -> WalResult<File> {
        #[cfg(unix)]
        if let Some(owner) = &self.owner {
            let file = owner
                .wal_io(move |wal| wal.active_writer(allow_create))
                .await?;
            return Ok(File::from_std(file));
        }
        Ok(OpenOptions::new()
            .create(allow_create)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&self.path)
            .await?)
    }
}

/// Stateful writer that maintains append position, rotation metadata, and
/// persisted consumer cursors. It tracks both the *current* WAL file and
/// any rotated files so the total on-disk footprint (`aggregate_bytes`) can be
/// compared against caps before admitting new entries.
#[derive(Debug)]
pub(crate) struct WalWriter {
    /// Encapsulates the active WAL file handle plus its in-memory staging
    /// buffer. All raw I/O flows through this helper.
    active_file: ActiveWalFile,
    /// Manages policy, cursor bookkeeping, and rotation metadata.
    coordinator: WalCoordinator,
    /// Next sequence number to assign to an appended entry.
    next_sequence: u64,
    #[cfg(test)]
    /// When true we skip drop-time flushes to simulate a crash.
    test_crashed: bool,
}

#[derive(Debug)]
struct ActiveWalFile {
    /// Active WAL file descriptor.
    ///
    /// Wrapped in `Option` to allow temporary ownership transfer during
    /// synchronous flush in `Drop` (where we convert to std::fs::File).
    /// Always `Some` during normal operation; only `None` transiently.
    file: Option<File>,
    /// Reused staging area for complete frames. IPC is serialized directly
    /// behind its frame header rather than copied into another write buffer.
    frames: Vec<u8>,
    /// Rolling high-water mark for the frame buffer size (bytes).
    ///
    /// Tracks typical peak usage over recent appends. Used to decide when
    /// shrinking is safe (capacity significantly exceeds high-water) without
    /// thrashing after one-off large bundles. Decays slowly each append.
    frame_high_water: usize,
    /// Decay rate for the high-water mark (numerator, denominator).
    buffer_decay_rate: (usize, usize),
    /// Timestamp of the most recent flush.
    last_flush: Instant,
    /// Bytes written since the last flush.
    unflushed_bytes: u64,
    /// Current logical file length (includes header and data bytes).
    current_len: u64,
}

#[derive(Debug)]
struct WalCoordinator {
    /// User-provided tuning knobs for the writer.
    options: WalWriterOptions,
    /// Path to the cursor sidecar file on disk.
    sidecar_path: PathBuf,
    /// Cached copy of the persisted cursor position + rotation generation.
    cursor_state: CursorSidecar,
    /// Total bytes across the active WAL plus all rotated files.
    aggregate_bytes: u64,
    /// Cumulative bytes written to WAL since writer opened (never decreases).
    /// Used for accurate throughput measurement across rotations.
    cumulative_bytes_written: u64,
    /// Metadata describing each rotated `wal.N` file on disk, ordered oldest-to-newest.
    rotated_files: VecDeque<RotatedWalFile>,
    /// WAL stream position at the start of the active file.
    /// Initialized from the active file's header `wal_position_start` at startup,
    /// and updated on each rotation to match the new active file's start position.
    active_wal_position_start: u64,
    /// Next rotation id to use when rotating (initialized to max existing + 1).
    next_rotation_id: u64,
    /// Header size of the active WAL file in bytes.
    /// Read from the active file's header; used for coordinate conversions.
    /// Updated on rotation when a new file is created.
    active_header_size: u64,
    /// File offset in the active WAL up to which entry boundaries have been validated.
    /// Used by `ensure_entry_boundary()` to avoid re-scanning from the file start.
    /// Reset to `active_header_size` on rotation since the new file has no entries yet.
    active_file_validated_entry_boundary: u64,
    /// In-memory index of entry end positions (file offsets) in the active WAL file.
    /// Populated during append; used by `ensure_entry_boundary()` to validate cursors
    /// without reading from disk. Cleared on rotation.
    entry_boundaries: Vec<u64>,
    /// Sequence number associated with the last committed consumer cursor.
    last_cursor_sequence: Option<u64>,
    /// Count of WAL file rotations performed during this writer's lifetime.
    rotation_count: u64,
    /// Count of rotated files purged during this writer's lifetime.
    purge_count: u64,
}

/// Opaque marker returned after an append.
///
/// Contains the WAL position and sequence number of the written entry.
/// These are logical positions in the WAL coordinate system, abstracting
/// away file headers and rotation boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WalOffset {
    /// WAL position where the entry starts (excludes file headers).
    pub position: u64,
    /// WAL position immediately after the entry (used for cursor tracking).
    pub next_offset: u64,
    /// Monotonically increasing sequence number assigned to this entry.
    pub sequence: u64,
}

pub(crate) struct PreparedGroup {
    pub(crate) start: u64,
    pub(crate) last: WalOffset,
    pub(crate) disk_growth: u64,
}

// Limit the destination during IPC encoding, not after a large allocation.
struct CappedBuffer<'a> {
    bytes: &'a mut Vec<u8>,
    limit: usize,
}

impl Write for CappedBuffer<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(io::Error::new(
                ErrorKind::FileTooLarge,
                "encoded WAL frame or admission group exceeds its byte limit",
            ));
        }
        if self.bytes.len() + buf.len() > self.bytes.capacity()
            && self.bytes.capacity().saturating_mul(2) > self.limit
        {
            self.bytes.reserve_exact(self.limit - self.bytes.len());
        }
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl WalWriter {
    pub async fn open(options: WalWriterOptions) -> WalResult<Self> {
        options.validate()?;
        if options.replay.is_none()
            && let Some(parent) = options.path.parent()
        {
            tokio::fs::create_dir_all(parent).await?;
        }

        let rotations = RotatedWalFile::load(&options).await?;
        let rotated_end = rotations.back().map(|f| f.positions.end);
        let sidecar_path = CursorSidecar::path_for(&options.path);
        let cursor_state = match options.replay {
            Some(wal) => CursorSidecar::new(wal.covered),
            None => load_cursor_state(&sidecar_path).await?,
        };
        if let Some(wal) = options.replay
            && rotated_end.is_some_and(|end| end > wal.accepted)
        {
            return Err(WalError::InvalidConsumerCursor(
                "rotated WAL exceeds recorded admission",
            ));
        }
        if let Some(wal) = options.replay
            && options.owner.is_some()
        {
            // Validate *before* repairing even a missing post-rotation header.
            options.validate_tail(wal).await?;
        }
        let mut file = options
            .active(
                options
                    .replay
                    .is_none_or(|wal| wal.accepted == rotated_end.unwrap_or(0)),
            )
            .await?;

        let metadata = file.metadata().await?;
        let is_new_file = metadata.len() == 0;

        // Read or create header, extracting wal_position_start and header_size
        let header = if is_new_file {
            // A crash during rotation can leave the old file renamed but the
            // replacement missing or empty. Its origin is the retained tail.
            WalHeader::with_base_offset(options.segment_cfg_hash, rotated_end.unwrap_or(0))
        } else if metadata.len() < WAL_HEADER_MIN_LEN as u64 {
            otel_error!(
                "quiver.wal.init",
                path = %options.path.display(),
                file_size = metadata.len(),
                min_header_size = WAL_HEADER_MIN_LEN,
                error_type = "corruption",
                reason = "invalid_header",
                message = "file may be corrupt",
            );
            return Err(WalError::InvalidHeader("file smaller than minimum header"));
        } else {
            let header = WalHeader::read_from(&mut file).await?;
            if header.segment_cfg_hash != options.segment_cfg_hash {
                otel_error!(
                    "quiver.wal.init",
                    path = %options.path.display(),
                    expected = ?options.segment_cfg_hash,
                    found = ?header.segment_cfg_hash,
                    error_type = "config",
                    reason = "config_mismatch",
                    message = "WAL was created with a different configuration",
                );
                return Err(WalError::SegmentConfigMismatch {
                    expected: options.segment_cfg_hash,
                    found: header.segment_cfg_hash,
                });
            }
            if let Some(end) = rotated_end {
                check_wal_continuity(
                    &options.path,
                    end,
                    header.wal_position_start,
                    options.replay,
                )?;
            }
            header
        };

        let (first_path, retained_start) = rotations
            .front()
            .map_or((options.path.as_path(), header.wal_position_start), |f| {
                (f.path.as_path(), f.positions.start)
            });
        if cursor_state.wal_position < retained_start {
            return Err(WalError::DiscontinuousRange {
                path: first_path.to_owned(),
                expected: cursor_state.wal_position,
                found: retained_start,
            });
        }
        if is_new_file {
            if options
                .replay
                .is_some_and(|wal| wal.accepted != header.wal_position_start)
            {
                return Err(WalError::InvalidConsumerCursor(
                    "required active WAL data is missing",
                ));
            }
            if cursor_state.wal_position > header.wal_position_start {
                return Err(WalError::InvalidConsumerCursor(
                    "missing active WAL data before the saved cursor",
                ));
            }
            header.write_to(&mut file).await?;
            file.sync_all().await?;
            options.sync_directory().await?;
        }
        if let Some(wal) = options.replay {
            // A previous rotation may have created this active file without
            // finishing its directory sync. Repair that barrier before admission.
            if !is_new_file {
                file.sync_all().await?;
                options.sync_directory().await?;
            }
            // Validate the required suffix before truncation, expiry or segment publication.
            if options.owner.is_none() {
                options.validate_tail(wal).await?;
            }
            #[cfg(unix)]
            if let Some(owner) = &options.owner {
                owner.wal_files()?.verify()?;
            }
            let accepted_len = wal
                .accepted
                .checked_sub(header.wal_position_start)
                .and_then(|n| n.checked_add(header.encoded_len()))
                .ok_or(WalError::InvalidConsumerCursor(
                    "invalid active WAL admission boundary",
                ))?;
            if file.metadata().await?.len() > accepted_len {
                file.set_len(accepted_len).await?;
                file.sync_all().await?;
            }
        }
        let buffer_decay_rate = options.buffer_decay_rate;

        // Create coordinator first to scan for valid entries
        let mut coordinator = WalCoordinator::new(
            options,
            sidecar_path,
            cursor_state,
            header.encoded_len(),
            header.wal_position_start,
            rotations,
        );

        // Scan to find the last valid entry and truncate any trailing garbage
        let (next_sequence, valid_offset) = coordinator.detect_next_sequence().await?;
        let current_file_len = file.metadata().await?.len();

        if valid_offset < current_file_len {
            if coordinator.options.replay.is_some() {
                return Err(WalError::InvalidEntry(
                    "damaged WAL before the admission boundary",
                ));
            }
            // Truncate trailing garbage from a partial write (e.g., crash mid-write)
            file.set_len(valid_offset).await?;
            file.sync_all().await?;
        }

        // Position at the end of valid data
        let _ = file.seek(SeekFrom::Start(valid_offset)).await?;

        let active_file = ActiveWalFile::new(file, valid_offset, buffer_decay_rate);
        coordinator
            .restore_cursor_offsets(active_file.len())
            .await?;
        #[cfg(unix)]
        if let Some(owner) = &coordinator.options.owner {
            owner.wal_io(|wal| wal.verify()).await?;
        }
        coordinator.recalculate_aggregate_bytes(active_file.len());

        // Record existing WAL bytes in the shared disk budget (if provided)
        if let Some(ref budget) = coordinator.options.budget {
            budget.add(coordinator.aggregate_bytes);
        }

        otel_info!(
            "quiver.wal.init",
            is_new_file,
            rotated_file_count = coordinator.rotated_files.len(),
            cursor_position = coordinator.cursor_state.wal_position,
            next_sequence,
            aggregate_bytes = coordinator.aggregate_bytes,
        );

        Ok(Self {
            active_file,
            coordinator,
            next_sequence,
            #[cfg(test)]
            test_crashed: false,
        })
    }

    /// Serializes a [`RecordBundle`] into the active WAL file and returns the
    /// byte offset + sequence number associated with the entry. The writer keeps
    /// internal counters so the next call knows when to flush, rotate, or apply
    /// global caps.
    pub async fn append_bundle<B: RecordBundle>(&mut self, bundle: &B) -> WalResult<WalOffset> {
        let group = self
            .prepare_group(std::slice::from_ref(bundle), usize::MAX)
            .await?;
        let offset = group.last;
        self.write_prepared(group).await?;
        self.finish_rotation().await?;
        Ok(offset)
    }

    /// Serialize and check capacity while the caller owns the writer. No I/O
    /// or mutation of WAL positions occurs until `write_prepared`.
    pub(crate) async fn prepare_group<B: RecordBundle>(
        &mut self,
        bundles: &[B],
        byte_limit: usize,
    ) -> WalResult<PreparedGroup> {
        let start = self.coordinator.to_wal_position(self.active_file.len());
        let frames = &mut self.active_file.frames;
        frames.clear();
        let mut last = None;
        let mut position = start;
        let mut turn_start = 0;
        for (i, bundle) in bundles.iter().enumerate() {
            // A group holds the admission gate, but need not monopolize the
            // pipeline core while encoding successive Arrow bundles.
            if i != 0 && (i.is_multiple_of(16) || frames.len() - turn_start >= 1024 * 1024) {
                tokio::task::yield_now().await;
                turn_start = frames.len();
            }
            let sequence = self.next_sequence.wrapping_add(i as u64);
            Self::encode_frame(frames, byte_limit, sequence, bundle)?;
            let next_offset = start
                .checked_add(frames.len() as u64)
                .ok_or(WalError::InvalidEntry("WAL position overflow"))?;
            last = Some(WalOffset {
                position,
                next_offset,
                sequence,
            });
            position = next_offset;
        }
        let last = last.ok_or(WalError::InvalidEntry("empty WAL group"))?;
        let frame_bytes = last.next_offset - start;
        if bundles.len() > 1 {
            let header = WalHeader::new(self.coordinator.options.segment_cfg_hash).encoded_len();
            let extra_header = if frame_bytes > self.coordinator.options.rotation_target_bytes {
                header
            } else {
                0
            };
            if frame_bytes.saturating_add(header + extra_header)
                > self.coordinator.options.max_wal_size
            {
                return Err(WalError::InvalidConfig(
                    "admission group cannot fit even in an empty WAL",
                ));
            }
        }
        let disk_growth = self
            .coordinator
            .preflight_append(&self.active_file, frame_bytes)?;
        Ok(PreparedGroup {
            start,
            last,
            disk_growth,
        })
    }

    /// Physical cost of creating a fresh active file on rotation.
    pub(crate) const HEADER_BYTES: u64 = WalHeader::new([0; 16]).encoded_len();

    pub(crate) fn check_control_headroom(
        &self,
        group: &PreparedGroup,
        control_frame: u64,
    ) -> WalResult<()> {
        let ceiling = self.coordinator.options.max_wal_size - control_frame - Self::HEADER_BYTES;
        if self
            .coordinator
            .aggregate_bytes
            .checked_add(group.disk_growth)
            .is_none_or(|n| n > ceiling)
        {
            return Err(WalError::WalAtCapacity(
                "reserved control frame would not fit after admission",
            ));
        }
        Ok(())
    }

    pub(crate) async fn write_prepared(&mut self, group: PreparedGroup) -> WalResult<()> {
        #[cfg(unix)]
        if let Some(owner) = &self.coordinator.options.owner {
            owner.wal_io(|wal| wal.verify_active()).await?;
        }
        let active = &mut self.active_file;
        active
            .file
            .as_mut()
            .ok_or(WalError::InternalError("file handle unavailable"))?
            .write_all(&active.frames)
            .await?;
        let mut remaining = active.frames.as_slice();
        while !remaining.is_empty() {
            let body =
                u32::from_le_bytes(remaining[..4].try_into().expect("prepared frame length"));
            let size = u64::from(body) + 8;
            active.current_len += size;
            self.coordinator.record_append(active.current_len, size);
            remaining = &remaining[size as usize..];
        }
        self.next_sequence = group.last.sequence.wrapping_add(1);
        let size = active.frames.len();
        active.frames.clear();
        active.maybe_shrink_frame_buffer(size);
        if self.coordinator.options.replay.is_some() {
            active.flush_now().await?;
        } else {
            active
                .maybe_flush(&self.coordinator.options().flush_policy, size as u64)
                .await?;
        }
        Ok(())
    }

    pub(crate) async fn finish_rotation(&mut self) -> WalResult<()> {
        self.coordinator
            .maybe_rotate_after_append(&mut self.active_file)
            .await
    }

    /// A replay store never advances a second durable cursor. The bookmark
    /// already publishes this exact coverage with the segment; unlinking the
    /// covered rotations may lag it across cancellation or restart.
    pub(crate) async fn reclaim_bookmarked(&mut self, covered: u64) -> WalResult<()> {
        debug_assert!(self.coordinator.options.replay.is_some());
        self.coordinator.cursor_state = CursorSidecar::new(covered);
        self.coordinator.prune_entry_boundaries(covered);
        self.coordinator.purge_rotated_files().await
    }

    /// Establishes a durability barrier without finalizing the open segment.
    ///
    /// All WAL writes completed before this call are flushed and synchronized
    /// to durable storage when it returns.
    pub(crate) async fn flush(&mut self) -> WalResult<()> {
        self.active_file.flush_now().await
    }

    /// Persists the cursor position and enables cleanup of consumed WAL data.
    ///
    /// This validates the cursor, writes to the cursor sidecar with fsync,
    /// and purges any rotated files fully covered by the new position.
    ///
    /// Call this after downstream has confirmed durability (e.g., segment flush).
    pub(crate) async fn persist_cursor(&mut self, cursor: &WalConsumerCursor) -> WalResult<()> {
        if self.coordinator.options.replay.is_some() {
            return Err(WalError::InvalidConsumerCursor(
                "bookmarked coverage is not a sidecar cursor",
            ));
        }
        self.coordinator
            .persist_cursor(&self.active_file, cursor)
            .await
    }

    /// Returns the number of WAL file rotations performed during this writer's lifetime.
    pub(crate) const fn rotation_count(&self) -> u64 {
        self.coordinator.rotation_count
    }

    /// Returns the number of rotated files purged during this writer's lifetime.
    pub(crate) const fn purge_count(&self) -> u64 {
        self.coordinator.purge_count
    }

    /// Returns the cumulative bytes written to WAL since this writer opened.
    /// This value never decreases, even as WAL files are rotated and purged.
    pub(crate) const fn cumulative_bytes_written(&self) -> u64 {
        self.coordinator.cumulative_bytes_written
    }

    fn encode_frame<B: RecordBundle>(
        frames: &mut Vec<u8>,
        limit: usize,
        sequence: u64,
        bundle: &B,
    ) -> WalResult<()> {
        let start = frames.len();
        let limit = limit.min(start.saturating_add(MAX_ROTATION_TARGET_BYTES as usize + 8));
        if limit.saturating_sub(start) < ENTRY_HEADER_LEN + 8 {
            return Err(WalError::InvalidEntry("WAL group byte limit exceeded"));
        }
        let mut frame = CappedBuffer {
            bytes: frames,
            limit,
        };
        frame.write_all(&[0; 4])?; // frame length
        let body = start + 4;
        frame.write_all(&[ENTRY_TYPE_RECORD_BUNDLE])?;
        frame.write_all(&system_time_to_nanos(bundle.ingestion_time())?.to_le_bytes())?;
        frame.write_all(&sequence.to_le_bytes())?;
        let bitmap_pos = frame.bytes.len();
        frame.write_all(&[0; 8])?;
        let mut bitmap = 0u64;
        let slots = &bundle.descriptor().slots;
        if slots.len() > u64::BITS as usize {
            return Err(WalError::InvalidEntry(
                "bundle exceeds WAL slot count limit",
            ));
        }
        for slot in slots {
            let bit = 1u64
                .checked_shl(u32::from(slot.id.0))
                .ok_or(WalError::SlotOutOfRange(slot.id))?;
            if let Some(payload) = bundle.payload(slot.id) {
                if bitmap & bit != 0 {
                    return Err(WalError::InvalidEntry("duplicate populated slot"));
                }
                bitmap |= bit;
                Self::encode_slot(&mut frame, slot.id, payload)?;
            }
        }
        let len = (frame.bytes.len() - body) as u32; // frame fits in the reader's 256 MiB limit
        frame.bytes[start..body].copy_from_slice(&len.to_le_bytes());
        frame.bytes[bitmap_pos..bitmap_pos + 8].copy_from_slice(&bitmap.to_le_bytes());
        frame.write_all(&crc32fast::hash(&frame.bytes[body..]).to_le_bytes())?;
        Ok(())
    }

    fn encode_slot(
        frame: &mut CappedBuffer<'_>,
        slot_id: SlotId,
        payload: PayloadRef<'_>,
    ) -> WalResult<()> {
        let row_count = u32::try_from(payload.batch.num_rows())
            .map_err(|_| WalError::RowCountOverflow(payload.batch.num_rows()))?;

        frame.write_all(&slot_id.0.to_le_bytes())?;
        frame.write_all(&payload.schema_fingerprint)?;
        frame.write_all(&row_count.to_le_bytes())?;
        let payload_len_offset = frame.bytes.len();
        frame.write_all(&[0; 4])?;
        let payload_start = frame.bytes.len();
        {
            let schema = payload.batch.schema();
            let mut writer =
                StreamWriter::try_new(&mut *frame, &schema).map_err(WalError::Arrow)?;
            writer.write(payload.batch).map_err(WalError::Arrow)?;
            writer.finish().map_err(WalError::Arrow)?;
        }
        let payload_len = frame.bytes.len() - payload_start;

        // Patch the payload length
        let payload_len_u32 =
            u32::try_from(payload_len).map_err(|_| WalError::PayloadTooLarge(payload_len))?;
        frame.bytes[payload_len_offset..payload_len_offset + 4]
            .copy_from_slice(&payload_len_u32.to_le_bytes());

        Ok(())
    }
}

impl ActiveWalFile {
    fn new(file: File, current_len: u64, buffer_decay_rate: (usize, usize)) -> Self {
        Self {
            file: Some(file),
            frames: Vec::new(),
            frame_high_water: 0,
            buffer_decay_rate,
            last_flush: Instant::now(),
            unflushed_bytes: 0,
            current_len,
        }
    }

    const fn len(&self) -> u64 {
        self.current_len
    }

    /// Returns a mutable reference to the file, or an error if unavailable.
    ///
    /// The file is only `None` transiently during `flush_now_sync()` in Drop.
    /// During normal async operations it should always be present.
    fn file_ref(&mut self) -> WalResult<&mut File> {
        self.file
            .as_mut()
            .ok_or(WalError::InternalError("file handle unavailable"))
    }

    async fn seek_to_end(&mut self) -> WalResult<u64> {
        let file = self.file_ref()?;
        let pos = file.seek(SeekFrom::End(0)).await?;
        Ok(pos)
    }

    fn file_mut(&mut self) -> WalResult<&mut File> {
        self.file_ref()
    }

    const fn set_len(&mut self, len: u64) {
        self.current_len = len;
    }

    fn replace_file(&mut self, file: File, new_len: u64) {
        self.file = Some(file);
        self.current_len = new_len;
        self.last_flush = Instant::now();
        self.unflushed_bytes = 0;
    }

    async fn maybe_flush(&mut self, policy: &FlushPolicy, bytes_written: u64) -> WalResult<()> {
        self.unflushed_bytes = self.unflushed_bytes.saturating_add(bytes_written);

        match policy {
            FlushPolicy::Immediate => self.flush_now().await,
            FlushPolicy::EveryNBytes(threshold) => {
                if self.unflushed_bytes >= *threshold {
                    self.flush_now().await
                } else {
                    Ok(())
                }
            }
            FlushPolicy::EveryDuration(interval) => {
                if self.last_flush.elapsed() >= *interval {
                    self.flush_now().await
                } else {
                    Ok(())
                }
            }
            FlushPolicy::BytesOrDuration { bytes, duration } => {
                if self.unflushed_bytes >= *bytes || self.last_flush.elapsed() >= *duration {
                    self.flush_now().await
                } else {
                    Ok(())
                }
            }
        }
    }

    async fn flush_now(&mut self) -> WalResult<()> {
        let file = self.file_ref()?;
        file.flush().await?;
        sync_file_data(file).await?;
        self.last_flush = Instant::now();
        self.unflushed_bytes = 0;
        Ok(())
    }

    /// Synchronous flush for use in `Drop` where async is not available.
    ///
    /// This temporarily converts the tokio File to a std File to perform
    /// a blocking sync_data call, then converts it back.
    fn flush_now_sync(&mut self) {
        // Take ownership of the file temporarily. If already taken (shouldn't
        // happen in Drop), skip the sync.
        let Some(tokio_file) = self.file.take() else {
            otel_warn!("quiver.wal.drop.flush", reason = "no_handle",);
            return;
        };

        // try_into_std fails if the file has pending async operations.
        // In Drop, we expect the file to be idle.
        let std_file = match tokio_file.try_into_std() {
            Ok(f) => f,
            Err(tokio_file) => {
                // Restore the file and give up - pending async ops
                self.file = Some(tokio_file);
                otel_warn!("quiver.wal.drop.flush", reason = "pending_async_ops",);
                return;
            }
        };

        // Perform sync_data
        #[cfg(test)]
        test_support::record_sync_data();
        if let Err(e) = std_file.sync_data() {
            otel_warn!("quiver.wal.drop.flush", error = %e, error_type = "io", reason = "sync_data_failed");
        }

        // Convert back to tokio::fs::File
        self.file = Some(File::from_std(std_file));
        self.last_flush = Instant::now();
        self.unflushed_bytes = 0;
    }

    /// Updates the high-water mark and potentially shrinks the payload buffer.
    ///
    /// Call this after writing and clearing the frame buffer.
    /// The algorithm:
    /// 1. Update high-water to max(high_water, used_len)
    /// 2. Apply decay: high_water = high_water * numerator / denominator
    /// 3. Shrink if capacity > 2 * high_water + SHRINK_HEADROOM and capacity > SHRINK_THRESHOLD
    ///
    /// The decay ensures we eventually reclaim memory if usage drops permanently.
    /// The 2x threshold and headroom prevent thrashing on minor fluctuations.
    fn maybe_shrink_frame_buffer(&mut self, used_len: usize) {
        // Update high-water with current usage
        self.frame_high_water = self.frame_high_water.max(used_len);

        // Apply decay so high-water adapts to reduced usage
        let (numerator, denominator) = self.buffer_decay_rate;
        self.frame_high_water = self.frame_high_water.saturating_mul(numerator) / denominator;

        let capacity = self.frames.capacity();
        let target = self.frame_high_water.saturating_add(SHRINK_HEADROOM);

        // Only shrink if:
        // - Capacity significantly exceeds the target (2x headroom)
        // - Buffer is large enough to bother (> SHRINK_THRESHOLD)
        if capacity > target.saturating_mul(2) && capacity > SHRINK_THRESHOLD {
            self.frames.shrink_to(target);
        }
    }
}

/// Result of scanning a WAL file for entries.
struct ScanResult {
    /// The last valid sequence number found, if any.
    last_sequence: Option<u64>,
    /// File offset immediately after the last valid entry (where new writes begin).
    last_valid_offset: u64,
    /// File offsets at the end of each entry (for cursor validation).
    entry_boundaries: Vec<u64>,
}

impl WalCoordinator {
    fn new(
        options: WalWriterOptions,
        sidecar_path: PathBuf,
        cursor_state: CursorSidecar,
        active_header_size: u64,
        active_wal_start: u64,
        rotated_files: VecDeque<RotatedWalFile>,
    ) -> Self {
        let next_rotation_id = rotated_files
            .iter()
            .map(|f| f.rotation_id)
            .max()
            .unwrap_or(0)
            .saturating_add(1);
        Self {
            options,
            sidecar_path,
            cursor_state,
            aggregate_bytes: active_header_size,
            cumulative_bytes_written: 0,
            rotated_files,
            active_wal_position_start: active_wal_start,
            next_rotation_id,
            active_header_size,
            active_file_validated_entry_boundary: active_header_size,
            entry_boundaries: Vec::new(),
            last_cursor_sequence: None,
            rotation_count: 0,
            purge_count: 0,
        }
    }

    const fn options(&self) -> &WalWriterOptions {
        &self.options
    }

    async fn restore_cursor_offsets(&mut self, active_len: u64) -> WalResult<()> {
        let logical_end = self.to_wal_position(active_len);
        if self
            .options
            .replay
            .is_some_and(|wal| wal.accepted != logical_end)
        {
            return Err(WalError::InvalidConsumerCursor(
                "WAL end differs from durable admission after recovery",
            ));
        }
        if self.cursor_state.wal_position > logical_end {
            // The ordinary WAL recovers a stale cursor by clamping it. Repair
            // the sidecar before any new append could be mistaken for consumed.
            otel_warn!(
                "quiver.wal.cursor.load",
                cursor_position = self.cursor_state.wal_position,
                wal_end = logical_end,
                reason = "clamped",
                message = "repairing stale cursor beyond the WAL end",
            );
            self.record_wal_position(logical_end).await?;
        }

        // Initialize validated boundary to match the cursor position in the active file,
        // so entry boundary scanning can start from there.
        self.active_file_validated_entry_boundary =
            self.to_file_offset(self.cursor_state.wal_position, active_len);
        Ok(())
    }

    fn record_append(&mut self, entry_end_offset: u64, entry_total_bytes: u64) {
        self.aggregate_bytes = self.aggregate_bytes.saturating_add(entry_total_bytes);
        self.cumulative_bytes_written = self
            .cumulative_bytes_written
            .saturating_add(entry_total_bytes);

        // Record the new WAL bytes in the shared disk budget (if provided)
        if let Some(ref budget) = self.options.budget {
            budget.add(entry_total_bytes);
        }

        // Record the entry end position for in-memory cursor validation
        self.entry_boundaries.push(entry_end_offset);

        // Warn if entry_boundaries is growing large relative to expected WAL capacity.
        // This vector is cleared on rotation and pruned on cursor advancement.
        // Under normal operation with 64MB rotation target and ~1KB bundles, we'd expect
        // at most ~65,000 entries per active file. A threshold of 100,000 indicates either:
        // - Very small bundles with a large rotation target, or
        // - The consumer cursor is not advancing (entries aren't being pruned)
        // Memory impact: 100,000 entries x 8 bytes = 800KB (modest but worth monitoring)
        const ENTRY_BOUNDARIES_WARNING_THRESHOLD: usize = 100_000;
        if self.entry_boundaries.len() == ENTRY_BOUNDARIES_WARNING_THRESHOLD {
            otel_warn!(
                "quiver.wal.backpressure",
                entry_count = self.entry_boundaries.len(),
                rotation_target_bytes = self.options.rotation_target_bytes,
                reason = "stale_cursor",
                message = "consumer cursor may be stale or not advancing",
            );
        }
    }

    fn preflight_append(
        &mut self,
        active_file: &ActiveWalFile,
        entry_total_bytes: u64,
    ) -> WalResult<u64> {
        let will_rotate = active_file
            .len()
            .saturating_add(entry_total_bytes)
            .saturating_sub(self.active_header_size)
            > self.options.rotation_target_bytes;

        if will_rotate && self.rotated_files.len() >= self.options.max_rotated_files {
            otel_warn!(
                "quiver.wal.backpressure",
                reason = "rotated_files_cap",
                phase = "preflight_append",
                rotated_file_count = self.rotated_files.len(),
                max_rotated_files = self.options.max_rotated_files,
                aggregate_bytes = self.aggregate_bytes,
            );
            return Err(WalError::WalAtCapacity(
                "rotated wal file cap reached; advance cursor before rotating",
            ));
        }

        let mut projected = self.aggregate_bytes.saturating_add(entry_total_bytes);
        if will_rotate {
            // New file will have a fresh header
            let new_header_size = WalHeader::new(self.options.segment_cfg_hash).encoded_len();
            projected = projected.saturating_add(new_header_size);
        }

        if projected > self.options.max_wal_size {
            otel_warn!(
                "quiver.wal.backpressure",
                reason = "max_wal_size",
                projected_bytes = projected,
                max_wal_size = self.options.max_wal_size,
                aggregate_bytes = self.aggregate_bytes,
            );
            return Err(WalError::WalAtCapacity(
                "wal size cap exceeded; advance cursor to reclaim space",
            ));
        }

        // Note: WAL does NOT check shared disk budget here. The engine applies
        // backpressure at the ingestion boundary based on budget headroom,
        // leaving room for WAL rotation and segment finalization to complete.
        // This simpler approach avoids potential deadlocks from WAL trying to
        // trigger cleanup while holding locks.

        Ok(projected - self.aggregate_bytes)
    }

    /// Validates that `target` is a valid entry boundary in the active WAL file.
    ///
    /// Uses the in-memory `entry_boundaries` index for O(log n) validation without
    /// reading from disk. The index is populated during append operations.
    fn ensure_entry_boundary(
        &mut self,
        _active_file: &ActiveWalFile,
        target: u64,
    ) -> WalResult<()> {
        // Fast path: target matches the last validated boundary
        if target == self.active_file_validated_entry_boundary {
            return Ok(());
        }

        // Regression check
        if target < self.active_file_validated_entry_boundary {
            return Err(WalError::InvalidConsumerCursor(
                "safe offset regressed (file offset)",
            ));
        }

        // Target must be at header (start of entries) or at an entry boundary
        if target == self.active_header_size {
            return Ok(());
        }

        // Binary search for target in the entry boundaries index
        // entry_boundaries contains the end offset of each entry
        match self.entry_boundaries.binary_search(&target) {
            Ok(_) => Ok(()), // Exact match - target is a valid entry boundary
            Err(_) => Err(WalError::InvalidConsumerCursor(
                "safe offset splits entry boundary",
            )),
        }
    }

    fn recalculate_aggregate_bytes(&mut self, active_len: u64) {
        let rotated_total: u64 = self.rotated_files.iter().map(|f| f.total_bytes()).sum();
        self.aggregate_bytes = rotated_total.saturating_add(active_len);
    }

    fn to_wal_position(&self, file_offset: u64) -> u64 {
        let data_offset = file_offset.saturating_sub(self.active_header_size);
        self.active_wal_position_start.saturating_add(data_offset)
    }

    fn to_file_offset(&self, wal_position: u64, active_len: u64) -> u64 {
        let active_data_len = active_len.saturating_sub(self.active_header_size);
        let active_start = self.active_wal_position_start;

        if wal_position <= active_start {
            return self.active_header_size;
        }

        let data_within_active = wal_position
            .saturating_sub(active_start)
            .min(active_data_len);
        self.active_header_size.saturating_add(data_within_active)
    }

    /// Scans a WAL file and returns information about its entries.
    ///
    /// Returns file offsets (not WAL positions). The entry boundaries can be
    /// used to initialize the `entry_boundaries` vector for cursor validation
    /// during WAL replay.
    ///
    /// Note: Uses sync I/O via `WalReader` - this is acceptable because it's
    /// only called during startup/recovery.
    fn scan_file_for_entries(&self, path: &Path, rotation: Option<u64>) -> WalResult<ScanResult> {
        if self.options.owner.is_none() && !path.exists() {
            return Ok(ScanResult {
                last_sequence: None,
                last_valid_offset: 0,
                entry_boundaries: Vec::new(),
            });
        }
        let mut reader = match &self.options.owner {
            #[cfg(unix)]
            Some(owner) => {
                WalReader::from_file(owner.wal_files()?.reader(rotation)?, path.to_owned())?
            }
            #[cfg(not(unix))]
            Some(_) => {
                let _ = rotation;
                return Err(io::Error::from(ErrorKind::Unsupported).into());
            }
            None => WalReader::open(path)?,
        };
        let header_size = reader.header_size();
        let wal_position_start = reader.wal_position_start();
        let iter = reader.iter_from(0)?;
        let mut last_seq = None;
        let mut last_valid_offset = header_size;
        let mut boundaries = Vec::new();
        for entry in iter {
            match entry {
                Ok(bundle) => {
                    last_seq = Some(bundle.sequence);
                    // bundle.next_offset is now a global WAL position
                    // Convert back to file offset for internal use:
                    // file_offset = (global_position - wal_position_start) + header_size
                    let position_in_file = bundle.next_offset.saturating_sub(wal_position_start);
                    last_valid_offset = position_in_file + header_size;
                    boundaries.push(last_valid_offset);
                }
                Err(WalError::UnexpectedEof(_))
                | Err(WalError::InvalidEntry(_))
                | Err(WalError::CrcMismatch { .. }) => {
                    // Partial or corrupted entry - stop scanning here.
                    // This handles crash recovery (UnexpectedEof) and corruption
                    // (InvalidEntry, CrcMismatch) by using entries before the damage.
                    break;
                }
                Err(err) => return Err(err),
            }
        }
        Ok(ScanResult {
            last_sequence: last_seq,
            last_valid_offset,
            entry_boundaries: boundaries,
        })
    }

    // -----------------------------------------------------------------------------
    // Async methods
    // -----------------------------------------------------------------------------

    /// Determines the next sequence number and last valid offset in the active file.
    /// Also populates `entry_boundaries` with all entry end offsets for cursor validation.
    ///
    /// Since sequence numbers are monotonically increasing, the highest sequence
    /// is always in the active file (or the most recent rotated file if the active
    /// file is empty after a rotation). Returns (next_sequence, active_file_valid_offset).
    ///
    /// Note: Uses sync I/O via `WalReader` internally - this is acceptable because
    /// this method is only called during startup/recovery, not on the hot path.
    async fn detect_next_sequence(&mut self) -> WalResult<(u64, u64)> {
        let scan = self.scan_file_for_entries(&self.options.path, None)?;

        // Populate entry_boundaries so cursor validation works during WAL replay
        self.entry_boundaries = scan.entry_boundaries;

        // If active file has entries, use its sequence
        if let Some(seq) = scan.last_sequence {
            return Ok((seq.wrapping_add(1), scan.last_valid_offset));
        }

        // The last nonempty rotated range precedes this empty active file.
        if let Some(most_recent) = self
            .rotated_files
            .iter()
            .rev()
            .find(|f| !f.positions.is_empty())
        {
            let rotated_scan =
                self.scan_file_for_entries(&most_recent.path, Some(most_recent.rotation_id))?;
            if let Some(s) = rotated_scan.last_sequence {
                return Ok((s.wrapping_add(1), scan.last_valid_offset));
            }
        }

        // No entries anywhere - start at sequence 0
        Ok((0, scan.last_valid_offset))
    }

    async fn maybe_rotate_after_append(
        &mut self,
        active_file: &mut ActiveWalFile,
    ) -> WalResult<()> {
        let active_data_bytes = active_file.len().saturating_sub(self.active_header_size);
        if active_data_bytes <= self.options.rotation_target_bytes {
            return Ok(());
        }
        self.rotate_active_file(active_file).await
    }

    async fn rotate_active_file(&mut self, active_file: &mut ActiveWalFile) -> WalResult<()> {
        if self.rotated_files.len() >= self.options.max_rotated_files {
            otel_warn!(
                "quiver.wal.backpressure",
                reason = "rotated_files_cap",
                phase = "rotate_active_file",
                rotated_file_count = self.rotated_files.len(),
                max_rotated_files = self.options.max_rotated_files,
                aggregate_bytes = self.aggregate_bytes,
            );
            return Err(WalError::WalAtCapacity(
                "rotated wal file cap reached; advance cursor before rotating",
            ));
        }

        if active_file.unflushed_bytes != 0 {
            active_file.flush_now().await?;
        }
        let old_len = active_file.len();
        if old_len <= self.active_header_size {
            return Ok(());
        }
        // Use monotonic naming: rename to wal.{next_rotation_id}
        let rotation_id = self.next_rotation_id;
        let next_rotation_id = self
            .next_rotation_id
            .checked_add(1)
            .ok_or(WalError::InvalidConfig("WAL rotation id exhausted"))?;

        let new_rotated_path = rotated_wal_path(&self.options.path, rotation_id);
        self.rename_rotation(rotation_id, &new_rotated_path).await?;
        self.next_rotation_id = next_rotation_id;

        let data_bytes = old_len.saturating_sub(self.active_header_size);
        let new_wal_position_end = self.active_wal_position_start.saturating_add(data_bytes);
        self.rotated_files.push_back(RotatedWalFile {
            path: new_rotated_path,
            rotation_id,
            file_bytes: old_len,
            positions: self.active_wal_position_start..new_wal_position_end,
        });
        // The renamed file was already charged as the active WAL.

        // New file's start position is the end of the last rotated file.
        // Update wal_position_start to match the new active file's header.
        let new_wal_start = new_wal_position_end;
        self.active_wal_position_start = new_wal_start;
        let mut file = reopen_wal_file(&self.options, new_wal_start).await?;
        let _ = file.seek(SeekFrom::End(0)).await?; // ensure positioned at end

        // New file has a fresh header - update active_header_size
        let new_header_size = WalHeader::new(self.options.segment_cfg_hash).encoded_len();
        self.active_header_size = new_header_size;
        active_file.replace_file(file, new_header_size);
        self.aggregate_bytes = self.aggregate_bytes.saturating_add(active_file.len());
        if let Some(budget) = &self.options.budget {
            budget.add(new_header_size);
        }
        self.active_file_validated_entry_boundary = new_header_size;
        // Clear entry boundaries index - new file has no entries yet
        self.entry_boundaries.clear();
        self.rotation_count = self.rotation_count.saturating_add(1);

        otel_info!(
            "quiver.wal.rotate",
            rotation_id,
            rotated_file_bytes = old_len,
            rotated_file_count = self.rotated_files.len(),
            aggregate_bytes = self.aggregate_bytes,
        );

        if self.options.replay.is_none() {
            CursorSidecar::write_to(&self.sidecar_path, &self.cursor_state).await?;
        } else {
            self.options.sync_directory().await?;
        }
        Ok(())
    }

    async fn rename_rotation(&self, rotation_id: u64, rotated: &Path) -> WalResult<()> {
        #[cfg(unix)]
        if let Some(owner) = &self.options.owner {
            let readonly = self.options.enforce_file_readonly;
            owner
                .wal_io(move |wal| wal.rotate(rotation_id, readonly))
                .await?;
            return Ok(());
        }
        #[cfg(not(unix))]
        let _ = rotation_id;
        tokio::fs::rename(&self.options.path, rotated).await?;
        if self.options.enforce_file_readonly {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(rotated, std::fs::Permissions::from_mode(0o440))?;
            }
            #[cfg(not(unix))]
            {
                let mut permissions = std::fs::metadata(rotated)?.permissions();
                permissions.set_readonly(true);
                std::fs::set_permissions(rotated, permissions)?;
            }
        }
        sync_parent_dir(&self.options.path).await
    }

    async fn persist_cursor(
        &mut self,
        active_file: &ActiveWalFile,
        cursor: &WalConsumerCursor,
    ) -> WalResult<()> {
        self.validate_cursor(active_file, cursor)?;
        self.write_cursor_sidecar(cursor).await
    }

    fn validate_cursor(
        &mut self,
        active_file: &ActiveWalFile,
        cursor: &WalConsumerCursor,
    ) -> WalResult<()> {
        // Validate sequence monotonicity
        if let Some(last_seq) = self.last_cursor_sequence
            && cursor.safe_sequence < last_seq
        {
            return Err(WalError::InvalidConsumerCursor("safe sequence regressed"));
        }

        // Validate WAL position monotonicity
        if cursor.safe_offset < self.cursor_state.wal_position {
            return Err(WalError::InvalidConsumerCursor("safe offset regressed"));
        }

        let active_start = self.active_wal_position_start;

        // If cursor is before or at the start of the active file, it's in a rotated file.
        // We trust that entry boundaries were validated when that file was active.
        if cursor.safe_offset <= active_start {
            return Ok(());
        }

        // Cursor is in the active file - validate it's within bounds and on an entry boundary.
        // Use the tracked length instead of metadata() to avoid a race: tokio's
        // File::poll_write returns Ready before the blocking write completes, so a
        // subsequent metadata() call can observe a stale (pre-write) file length.
        let file_len = active_file.len();
        let data_within_active = cursor.safe_offset.saturating_sub(active_start);
        let file_offset = self.active_header_size.saturating_add(data_within_active);

        if file_offset > file_len {
            return Err(WalError::InvalidConsumerCursor(
                "safe offset beyond wal tail",
            ));
        }

        self.ensure_entry_boundary(active_file, file_offset)?;
        Ok(())
    }

    async fn write_cursor_sidecar(&mut self, cursor: &WalConsumerCursor) -> WalResult<()> {
        let wal_pos = cursor.safe_offset;
        self.record_wal_position(wal_pos).await?;
        self.prune_entry_boundaries(wal_pos);
        self.last_cursor_sequence = Some(cursor.safe_sequence);
        self.purge_rotated_files().await
    }

    fn prune_entry_boundaries(&mut self, wal_pos: u64) {
        // Only update active_file_validated_entry_boundary if the cursor is in the active file
        let active_start = self.active_wal_position_start;
        if wal_pos > active_start {
            let data_within_active = wal_pos.saturating_sub(active_start);
            let file_offset = self.active_header_size.saturating_add(data_within_active);
            self.active_file_validated_entry_boundary = file_offset;

            // Prune entry boundaries that are now behind the cursor.
            let keep_from = self
                .entry_boundaries
                .partition_point(|&offset| offset < file_offset);
            if keep_from > 0 {
                let _ = self.entry_boundaries.drain(..keep_from);
            }
        } else if wal_pos == active_start {
            self.active_file_validated_entry_boundary = self.active_header_size;
        }
    }

    async fn record_wal_position(&mut self, wal_pos: u64) -> WalResult<()> {
        if self.cursor_state.wal_position == wal_pos && self.sidecar_path.exists() {
            return Ok(());
        }
        let next = CursorSidecar::new(wal_pos);
        CursorSidecar::write_to(&self.sidecar_path, &next).await?;
        self.cursor_state = next;
        Ok(())
    }

    async fn purge_rotated_files(&mut self) -> WalResult<()> {
        while let Some(front) = self.rotated_files.front() {
            if front.positions.end <= self.cursor_state.wal_position {
                // On non-Unix platforms, read-only files cannot be deleted directly.
                // Only attempt to clear the read-only flag when we actually set it
                // during rotation; otherwise we may hit errors on filesystems that
                // don't support permission changes (e.g. certain Kubernetes
                // volumeMounts, Azure Files SMB mounts).
                #[cfg(not(unix))]
                if self.options.enforce_file_readonly {
                    let mut permissions = std::fs::metadata(&front.path)?.permissions();
                    // The clippy warning about world-writable files only applies to Unix.
                    #[allow(clippy::permissions_set_readonly_false)]
                    permissions.set_readonly(false);
                    std::fs::set_permissions(&front.path, permissions)?;
                }

                let purged_bytes = front.total_bytes();
                #[cfg(unix)]
                if let Some(owner) = &self.options.owner {
                    let id = front.rotation_id;
                    owner.wal_io(move |wal| wal.purge(id)).await?;
                } else {
                    tokio::fs::remove_file(&front.path).await?;
                }
                #[cfg(not(unix))]
                tokio::fs::remove_file(&front.path).await?;
                self.aggregate_bytes = self.aggregate_bytes.saturating_sub(purged_bytes);

                if let Some(ref budget) = self.options.budget {
                    budget.remove(purged_bytes);
                }

                otel_debug!(
                    "quiver.wal.drop",
                    purged_bytes,
                    remaining_rotated_files = self.rotated_files.len().saturating_sub(1),
                    aggregate_bytes = self.aggregate_bytes,
                );

                self.purge_count = self.purge_count.saturating_add(1);
                let _ = self.rotated_files.pop_front();
            } else {
                break;
            }
        }
        Ok(())
    }
}

impl Drop for WalWriter {
    fn drop(&mut self) {
        #[cfg(test)]
        if self.test_crashed {
            return;
        }
        if self.active_file.unflushed_bytes == 0 {
            return;
        }

        self.active_file.flush_now_sync();
        #[cfg(test)]
        test_support::record_drop_flush();
    }
}

#[cfg(test)]
impl WalWriter {
    pub(crate) fn test_set_last_flush(&mut self, instant: Instant) {
        self.active_file.last_flush = instant;
    }

    pub(crate) fn test_last_flush(&self) -> Instant {
        self.active_file.last_flush
    }

    /// Simulates a process crash by flagging Drop to skip flush/fsync logic.
    #[cfg(test)]
    pub(crate) fn test_force_crash(mut self) {
        self.test_crashed = true;
    }
}

fn system_time_to_nanos(ts: SystemTime) -> WalResult<i64> {
    let duration = ts
        .duration_since(UNIX_EPOCH)
        .map_err(|_| WalError::InvalidTimestamp)?;
    i64::try_from(duration.as_nanos()).map_err(|_| WalError::InvalidTimestamp)
}

async fn sync_file_data(file: &File) -> WalResult<()> {
    #[cfg(test)]
    test_support::record_sync_data();
    file.sync_data().await?;
    Ok(())
}

/// Syncs the parent directory to ensure rename durability.
///
/// On POSIX systems, `rename()` is atomic but not necessarily durable until the
/// parent directory is fsynced. This matters on filesystems without automatic
/// rename barriers (older ext3, NFS, non-default mount options).
///
/// On non-Unix platforms this is a no-op since directory sync semantics differ.
pub(super) async fn sync_parent_dir(path: &Path) -> WalResult<()> {
    #[cfg(unix)]
    {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let dir = File::open(parent).await?;
        dir.sync_all().await?;
    }
    #[cfg(not(unix))]
    let _ = path; // silence unused warning
    Ok(())
}

async fn load_cursor_state(path: &Path) -> WalResult<CursorSidecar> {
    match CursorSidecar::read_from(path).await {
        Ok(state) => Ok(state),
        Err(WalError::InvalidCursorSidecar(_)) => Ok(default_cursor_state()),
        Err(WalError::Io(err))
            if matches!(err.kind(), ErrorKind::NotFound | ErrorKind::UnexpectedEof) =>
        {
            Ok(default_cursor_state())
        }
        Err(err) => Err(err),
    }
}

const fn default_cursor_state() -> CursorSidecar {
    CursorSidecar::new(0)
}

pub(super) fn rotated_wal_path(base_path: &Path, rotation_id: u64) -> PathBuf {
    let mut name = base_path.as_os_str().to_os_string();
    name.push(format!(".{rotation_id}"));
    PathBuf::from(name)
}

fn check_wal_continuity(
    path: &Path,
    expected: u64,
    start: u64,
    replay: Option<WalCoverage>,
) -> WalResult<()> {
    // A crash during unlink may leave a hole entirely within the already
    // published prefix. No gap in the required suffix is permissible.
    if expected != start && !replay.is_some_and(|wal| expected < start && start <= wal.covered) {
        return Err(WalError::DiscontinuousRange {
            path: path.to_owned(),
            expected,
            found: start,
        });
    }
    Ok(())
}

async fn reopen_wal_file(options: &WalWriterOptions, wal_position_start: u64) -> WalResult<File> {
    let mut file = if options.owner.is_some() {
        options.active(true).await?
    } else {
        OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&options.path)
            .await?
    };
    WalHeader::with_base_offset(options.segment_cfg_hash, wal_position_start)
        .write_to(&mut file)
        .await?;
    // The next cursor publication can release the last rotated file. Make
    // the replacement header durable first; the sidecar sync covers its name.
    file.sync_all().await?;
    Ok(file)
}

/// Metadata describing an on-disk rotated WAL file. We retain enough information
/// to decide when the file can be deleted once readers have safely advanced
/// past its logical range.
#[derive(Clone, Debug)]
struct RotatedWalFile {
    path: PathBuf,
    /// Monotonic rotation id for this file (extracted from the suffix, e.g., wal.5 has id=5).
    rotation_id: u64,
    file_bytes: u64,
    /// Absolute, header-exclusive data range; a cursor at `end` covers the file.
    positions: std::ops::Range<u64>,
}

impl RotatedWalFile {
    async fn load(options: &WalWriterOptions) -> WalResult<VecDeque<Self>> {
        let discovered = match &options.owner {
            #[cfg(unix)]
            Some(owner) => owner
                .wal_files()?
                .rotations()
                .into_iter()
                .map(|id| (id, rotated_wal_path(&options.path, id)))
                .collect(),
            #[cfg(not(unix))]
            Some(_) => return Err(io::Error::from(ErrorKind::Unsupported).into()),
            None => discover_rotated_wal_files(&options.path)?,
        };
        let mut files = VecDeque::with_capacity(discovered.len());
        for (rotation_id, path) in discovered {
            let mut file = match &options.owner {
                #[cfg(unix)]
                Some(owner) => File::from_std(owner.wal_files()?.reader(Some(rotation_id))?),
                #[cfg(not(unix))]
                Some(_) => return Err(io::Error::from(ErrorKind::Unsupported).into()),
                None => File::open(&path).await?,
            };
            let header = WalHeader::read_from(&mut file).await?;
            if header.segment_cfg_hash != options.segment_cfg_hash {
                return Err(WalError::SegmentConfigMismatch {
                    expected: options.segment_cfg_hash,
                    found: header.segment_cfg_hash,
                });
            }
            let file_bytes = file.metadata().await?.len();
            let data_bytes = file_bytes
                .checked_sub(header.encoded_len())
                .ok_or(WalError::InvalidHeader("rotated file shorter than header"))?;
            let wal_position_end = header
                .wal_position_start
                .checked_add(data_bytes)
                .ok_or(WalError::InvalidHeader("rotated WAL end overflows"))?;
            files.push_back(Self {
                path,
                rotation_id,
                file_bytes,
                positions: header.wal_position_start..wal_position_end,
            });
        }
        let ordered = files.make_contiguous();
        ordered.sort_unstable_by_key(|file| {
            (file.positions.start, file.positions.end, file.rotation_id)
        });
        for pair in ordered.windows(2) {
            check_wal_continuity(
                &pair[1].path,
                pair[0].positions.end,
                pair[1].positions.start,
                options.replay,
            )?;
        }
        Ok(files)
    }

    const fn total_bytes(&self) -> u64 {
        self.file_bytes
    }
}

#[cfg(test)]
pub(super) mod test_support {
    use std::cell::Cell;

    thread_local! {
        static DROP_FLUSH_NOTIFIED: Cell<bool> = const { Cell::new(false) };
        static SYNC_DATA_COUNT: Cell<usize> = const { Cell::new(0) };
        static NEXT_CRASH: Cell<Option<CrashInjection>> = const { Cell::new(None) };
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) enum CrashInjection {
        BeforeSidecarRename,
    }

    pub fn record_drop_flush() {
        DROP_FLUSH_NOTIFIED.with(|cell| cell.set(true));
    }

    pub fn take_drop_flush_notification() -> bool {
        DROP_FLUSH_NOTIFIED.with(|cell| {
            let notified = cell.get();
            cell.set(false);
            notified
        })
    }

    pub fn reset_flush_notifications() {
        DROP_FLUSH_NOTIFIED.with(|cell| cell.set(false));
        SYNC_DATA_COUNT.set(0);
        NEXT_CRASH.with(|cell| cell.set(None));
    }

    pub fn record_sync_data() {
        SYNC_DATA_COUNT.set(SYNC_DATA_COUNT.get() + 1);
    }

    pub fn take_sync_data_notification() -> bool {
        take_sync_data_count() != 0
    }

    pub fn take_sync_data_count() -> usize {
        SYNC_DATA_COUNT.replace(0)
    }

    pub fn inject_crash(point: CrashInjection) {
        NEXT_CRASH.with(|cell| cell.set(Some(point)));
    }

    pub fn take_crash(point: CrashInjection) -> bool {
        NEXT_CRASH.with(|cell| {
            if cell.get() == Some(point) {
                cell.set(None);
                true
            } else {
                false
            }
        })
    }

    /// Returns the current capacity of the writer's payload buffer.
    ///
    /// Used to test shrinking behavior.
    pub fn get_payload_buffer_capacity(writer: &super::WalWriter) -> usize {
        writer.active_file.frames.capacity()
    }
}
