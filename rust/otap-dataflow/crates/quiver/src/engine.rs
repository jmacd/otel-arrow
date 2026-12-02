// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Quiver persistence engine.
//!
//! The [`QuiverEngine`] is the primary entry point for the persistence layer.
//! It coordinates the write-ahead log (WAL) and segment storage to provide
//! durable buffering of Arrow-based telemetry data.
//!
//! # Write Path
//!
//! 1. **WAL Append**: Each incoming `RecordBundle` is first appended to the WAL
//!    for durability.
//! 2. **Open Segment Accumulation**: The bundle is then appended to the current
//!    open segment's in-memory accumulators.
//! 3. **Finalization Check**: If the open segment exceeds the configured size
//!    threshold, it is finalized and written to disk as an immutable segment file.
//! 4. **WAL Consumer Cursor**: After segment finalization, the WAL cursor is
//!    advanced to allow cleanup of consumed entries.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::{Mutex, RwLock};
use tokio::sync::Mutex as TokioMutex;

use crate::config::{DurabilityMode, QuiverConfig, RetentionPolicy};
use crate::error::{QuiverError, Result};
use crate::logging::{otel_debug, otel_error, otel_info, otel_warn};
use crate::record_bundle::RecordBundle;
use crate::replay_bookmark::{BookmarkOpen, ReplayBookmark, ReplayCheckpoint};
use crate::segment::{OpenSegment, SegmentError, SegmentSeq, SegmentWriter};
use crate::segment_store::SegmentStore;
use crate::subscriber::{
    BundleHandle, BundleRef, RegistryCallback, RegistryConfig, SegmentProvider, SubscriberError,
    SubscriberId, SubscriberRegistry,
};
use crate::telemetry::PersistenceMetrics;
use crate::wal::{
    CursorSidecar, MultiFileWalReader, ReplayBundle, WalConsumerCursor, WalWriter, WalWriterOptions,
};

/// WAL statistics for observability.
#[cfg(test)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct WalStats {
    /// Number of WAL file rotations performed.
    pub rotation_count: u64,
    /// Number of rotated files purged after cursor advancement.
    pub purge_count: u64,
}

/// Statistics returned by maintenance operations.
#[derive(Debug, Clone, Copy, Default)]
pub struct MaintenanceStats {
    /// Number of subscribers whose progress was flushed.
    pub flushed: usize,
    /// Number of completed segments deleted.
    pub deleted: usize,
    /// Number of segments deleted due to exceeding max_age retention.
    pub expired: usize,
    /// Number of previously-deferred segment deletions that succeeded.
    /// (Segments may be deferred on Windows when still memory-mapped.)
    pub pending_deletes_cleared: usize,
}

/// Cumulative physical retention and logical loss totals for one reason.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RetentionLossCounts {
    /// Number of physical segments removed by retention.
    ///
    /// A removed segment may contain both resolved and unresolved bundles.
    pub segments: u64,
    /// Number of bundles attributed to retention loss.
    ///
    /// This may be only the unresolved subset of bundles in removed segments.
    pub bundles: u64,
    /// Number of logical items attributed to retention loss.
    pub items: u64,
    /// Logical payload bytes attributed to retention loss.
    pub bytes: u64,
    /// Full size of the persisted segment files removed by retention.
    pub reclaimed_bytes: u64,
}

/// Cumulative retention-loss totals for the current engine lifetime.
///
/// The fields are loaded independently from monotonic atomics. A snapshot may
/// briefly span one retention update, but later snapshots converge to the full
/// totals and consumers can safely compute per-field deltas.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RetentionLossSnapshot {
    /// Loss caused by the DropOldest size-cap policy.
    pub drop_oldest: RetentionLossCounts,
    /// Loss caused by max-age expiry.
    pub expired: RetentionLossCounts,
}

#[derive(Debug, Clone, Copy)]
enum ReclamationReason {
    DropOldest,
    Expired,
}

/// Counts the logical items in a decoded WAL bundle during startup expiry.
pub type WalItemCounter = Arc<dyn Fn(&dyn RecordBundle) -> Option<u64> + Send + Sync + 'static>;

/// Counts logical payload bytes in a decoded WAL bundle during startup expiry.
pub type WalByteCounter = Arc<dyn Fn(&dyn RecordBundle) -> Option<u64> + Send + Sync + 'static>;

/// Primary entry point for the persistence engine.
///
/// The engine coordinates:
/// - **Ingestion**: WAL + segment accumulation
/// - **Segment Storage**: Finalized segment files
/// - **Subscription**: Subscriber registry and bundle delivery
/// - **Maintenance**: Progress flush and segment cleanup
///
/// The engine provides durable buffering with the following guarantees:
///
/// - **Durability**: Data is appended to the WAL before acknowledgement.
/// - **Immutability**: Finalized segments are read-only and never modified.
/// - **Recovery**: On restart, the WAL can replay uncommitted entries.
/// - **Capacity**: Disk usage is bounded by the shared [`DiskBudget`].
///
/// [`DiskBudget`]: crate::budget::DiskBudget
pub struct QuiverEngine {
    /// Engine configuration.
    config: QuiverConfig,
    /// Shared disk budget for enforcing storage caps.
    budget: Arc<crate::budget::DiskBudget>,
    control_frame_bytes: Option<std::num::NonZeroU64>,
    /// Metrics for observability.
    metrics: PersistenceMetrics,
    /// Write-ahead log writer (uses tokio mutex for async lock across await points).
    // A bookmarked admission owns the writer until the durable update
    // finishes, even when the caller drops its ingest future.
    wal_writer: Option<Arc<TokioMutex<WalWriter>>>,
    /// Current open segment accumulator.
    open_segment: Mutex<OpenSegment>,
    /// Cursor representing all entries in the current open segment.
    /// Updated after each WAL append, used to advance WAL after finalization.
    segment_cursor: Mutex<WalConsumerCursor>,
    /// Next segment sequence number to assign.
    next_segment_seq: AtomicU64,
    /// Cumulative bytes written to WAL (never decreases, even after rotation/purge).
    cumulative_wal_bytes: AtomicU64,
    /// Cumulative bytes written to segments (never decreases, even after cleanup).
    cumulative_segment_bytes: AtomicU64,
    /// Count of segments force-dropped due to DropOldest policy.
    force_dropped_segments: AtomicU64,
    /// Count of bundles lost due to force-dropped segments.
    force_dropped_bundles: AtomicU64,
    /// Count of individual data items lost due to force-dropped segments.
    force_dropped_items: AtomicU64,
    /// Count of logical payload bytes lost due to force-dropped segments.
    force_dropped_bytes: AtomicU64,
    /// Count of physical segment-file bytes reclaimed by DropOldest.
    force_reclaimed_bytes: AtomicU64,
    /// Pending dropped items grouped by slot shape, for per-signal tracking.
    /// Keyed by sorted slot_ids to bound memory by unique bundle shapes.
    dropped_items_by_shape: RwLock<HashMap<Vec<crate::record_bundle::SlotId>, u64>>,
    /// Count of segments lost due to max_age retention.
    expired_segments: AtomicU64,
    /// Count of bundles lost due to expired segments (max_age retention).
    expired_bundles: AtomicU64,
    /// Count of individual data items lost due to expired segments.
    expired_items: AtomicU64,
    /// Count of logical payload bytes lost due to expired segments.
    expired_bytes: AtomicU64,
    /// Count of physical segment-file bytes reclaimed by max-age expiry.
    expired_reclaimed_bytes: AtomicU64,
    /// Retention reason for files whose physical deletion was deferred.
    pending_reclaimed: Mutex<HashMap<SegmentSeq, ReclamationReason>>,
    /// Pending expired items grouped by slot shape, for per-signal tracking.
    /// Keyed by sorted slot_ids to bound memory by unique bundle shapes.
    expired_items_by_shape: RwLock<HashMap<Vec<crate::record_bundle::SlotId>, u64>>,
    /// Segment store for finalized segment files.
    segment_store: Arc<SegmentStore>,
    /// Subscriber registry for tracking consumption progress.
    registry: Arc<SubscriberRegistry<SegmentStore>>,
    /// Whether the filesystem supports chmod/set_permissions.
    ///
    /// Probed once at startup by creating a temp file and attempting to change
    /// its permissions. When `false`, immutability enforcement via `set_readonly`
    /// is skipped for both segment files and rotated WAL files. This allows
    /// quiver to operate on filesystems that don't support POSIX permission
    /// changes (e.g., Azure Files SMB/CIFS mounts, certain Kubernetes
    /// volumeMounts).
    set_permissions_supported: bool,
}

// -----------------------------------------------------------------------------
// QuiverEngineBuilder
// -----------------------------------------------------------------------------

/// Builder for creating a [`QuiverEngine`] with customizable options.
///
/// This provides a cleaner ergonomic interface, especially for tests
/// that may want to customize specific options.
///
/// # Example
///
/// ```ignore
/// use otel_arrow_dfe_quiver::{QuiverEngineBuilder, QuiverConfig, DiskBudget, RetentionPolicy};
/// use std::sync::Arc;
///
/// #[tokio::main]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     let config = QuiverConfig::default().with_data_dir("/var/lib/quiver/data");
///     let budget = Arc::new(DiskBudget::for_config(
///         1024 * 1024 * 1024,      // 1 GB hard cap
///         &config,
///         RetentionPolicy::Backpressure,
///     ).expect("valid budget config"));
///
///     let engine = QuiverEngineBuilder::new(config)
///         .with_budget(budget)
///         .build()
///         .await?;
///     Ok(())
/// }
/// ```
pub struct QuiverEngineBuilder {
    config: QuiverConfig,
    budget: Option<Arc<crate::budget::DiskBudget>>,
    wal_item_counter: Option<WalItemCounter>,
    wal_byte_counter: Option<WalByteCounter>,
    replay: Option<BookmarkOpen>,
    control_frame_bytes: Option<std::num::NonZeroU64>,
}

enum BookmarkAccess {
    Open(Option<BookmarkOpen>),
    Locked(Arc<ReplayBookmark>),
}

impl std::fmt::Debug for QuiverEngineBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QuiverEngineBuilder")
            .field("config", &self.config)
            .field("budget", &self.budget)
            .field("replay", &self.replay)
            .field(
                "wal_item_counter",
                &self.wal_item_counter.as_ref().map(|_| "<counter>"),
            )
            .field(
                "wal_byte_counter",
                &self.wal_byte_counter.as_ref().map(|_| "<counter>"),
            )
            .finish()
    }
}

impl QuiverEngineBuilder {
    /// Creates a new builder with the given configuration.
    ///
    /// By default, uses an unlimited disk budget with backpressure policy.
    #[must_use]
    pub const fn new(config: QuiverConfig) -> Self {
        Self {
            config,
            budget: None,
            wal_item_counter: None,
            wal_byte_counter: None,
            replay: None,
            control_frame_bytes: None,
        }
    }

    /// Sets the disk budget for the engine.
    ///
    /// The budget enforces a hard cap on total disk usage across WAL, segments,
    /// and progress files. Multiple engines can share the same budget for
    /// coordinated capacity management.
    #[must_use]
    pub fn with_budget(mut self, budget: Arc<crate::budget::DiskBudget>) -> Self {
        self.budget = Some(budget);
        self
    }

    /// Leave room for one control frame in an exclusively budgeted bookmarked
    /// WAL store. Ordinary admissions leave this many framed bytes plus a
    /// rotation header in the WAL, and one additional segment target in the
    /// disk watermark for finalizing ordinary input. A bounded singleton
    /// submitted via [`QuiverEngine::ingest_control`] can use that headroom.
    #[must_use]
    pub const fn with_control_reserve(mut self, frame_bytes: std::num::NonZeroU64) -> Self {
        self.control_frame_bytes = Some(frame_bytes);
        self
    }

    /// Sets the counter used to recover exact item counts for expired WAL bundles.
    #[must_use]
    pub fn with_wal_item_counter(mut self, counter: WalItemCounter) -> Self {
        self.wal_item_counter = Some(counter);
        self
    }

    /// Sets the counter used to recover logical byte counts for WAL bundles.
    #[must_use]
    pub fn with_wal_byte_counter(mut self, counter: WalByteCounter) -> Self {
        self.wal_byte_counter = Some(counter);
        self
    }

    /// Create a store with one durable, inclusive replay bookmark
    /// at segment zero. Requires a new data directory under an existing parent
    /// on a Unix filesystem supporting locks, atomic rename, and directory sync.
    /// Choose a unique incarnation for each new store; persist it with its owner.
    #[must_use]
    pub fn create_replay_bookmark(self, owner: impl Into<String>, incarnation: u128) -> Self {
        self.replay_request(true, owner.into(), incarnation)
    }

    /// Reopen the named replay bookmark without resetting it. A missing
    /// registry, different owner/incarnation or durability mode, or a gap
    /// in required segment or WAL history fails recovery before retention runs.
    #[must_use]
    pub fn resume_replay_bookmark(self, owner: impl Into<String>, incarnation: u128) -> Self {
        self.replay_request(false, owner.into(), incarnation)
    }

    fn replay_request(mut self, create: bool, name: String, incarnation: u128) -> Self {
        let directory = self.replay.take().and_then(|r| r.directory);
        self.replay = Some(BookmarkOpen {
            directory,
            create,
            name,
            incarnation,
            max_rotated_files: self.config.wal.max_rotated_files,
        });
        self
    }

    /// Locate the selected replay store by one child name under a provisioned,
    /// private POSIX directory. Duplicates `parent`, replacing `config.data_dir`
    /// with a diagnostic name only. Create is exclusive; resume creates nothing.
    /// This journal accepts owner checkpoints, not Quiver delivery subscribers.
    #[cfg(unix)]
    pub fn with_owner_directory(
        mut self,
        parent: std::os::fd::BorrowedFd<'_>,
        child: &str,
    ) -> Result<Self> {
        let request = self.replay.as_mut().ok_or_else(|| {
            QuiverError::invalid_config("select create or resume before binding an owner directory")
        })?;
        request.directory = Some(
            crate::replay_bookmark::OwnerDirectory::new(parent, child)
                .map_err(|e| SegmentError::io(child, e))?,
        );
        self.config.data_dir = child.into();
        Ok(self)
    }

    /// Builds the engine asynchronously, returning an `Arc<QuiverEngine>`.
    ///
    /// # Errors
    ///
    /// Returns an error if configuration validation fails or if the WAL
    /// cannot be initialized.
    pub async fn build(mut self) -> Result<Arc<QuiverEngine>> {
        let request = self.replay.take();
        self.finish(BookmarkAccess::Open(request)).await
    }

    /// Resume with an owner checkpoint. Under the existing namespace lock,
    /// check the durable `[keep_from, finalized_end)` before recovery can trim
    /// the WAL, delete unpublished segments or run expiry. The blocking check
    /// may return decoded owner state; a failure leaves the files in place.
    pub async fn build_with_replay_check<T, E>(
        self,
        check: impl FnOnce(std::ops::Range<SegmentSeq>) -> std::result::Result<T, E> + Send + 'static,
    ) -> std::result::Result<(Arc<QuiverEngine>, T), E>
    where
        T: Send + 'static,
        E: From<QuiverError> + Send + 'static,
    {
        self.build_with_replay_owner(move |recovery| check(recovery.segments()))
            .await
    }

    /// Like [`Self::build_with_replay_check`], with access to the owner's
    /// checkpoint under the same lock, before any destructive recovery work.
    pub async fn build_with_replay_owner<T, E>(
        mut self,
        check: impl FnOnce(ReplayRecovery<'_>) -> std::result::Result<T, E> + Send + 'static,
    ) -> std::result::Result<(Arc<QuiverEngine>, T), E>
    where
        T: Send + 'static,
        E: From<QuiverError> + Send + 'static,
    {
        let request = self.replay.take().filter(|r| !r.create).ok_or_else(|| {
            QuiverError::invalid_config(
                "checkpoint validation requires an existing replay bookmark",
            )
        })?;
        let root = self.config.data_dir.clone();
        let durability = self.config.durability;
        // The worker transfers the locked bookmark, not just its observed positions.
        let (locked, state) = tokio::task::spawn_blocking(move || {
            let locked = ReplayBookmark::open(&root, Some(request), durability)?
                .expect("an explicit resume opens a bookmark");
            let state = check(ReplayRecovery(&locked))?;
            Ok::<_, E>((locked, state))
        })
        .await
        .map_err(|e| QuiverError::from(SegmentError::io_no_path(std::io::Error::other(e))))??;
        Ok((self.finish(BookmarkAccess::Locked(locked)).await?, state))
    }

    async fn finish(self, replay: BookmarkAccess) -> Result<Arc<QuiverEngine>> {
        let budget = self
            .budget
            .unwrap_or_else(|| Arc::new(crate::budget::DiskBudget::unlimited()));
        let owns_wal_recovery = !matches!(replay, BookmarkAccess::Open(None))
            && self.config.durability == DurabilityMode::Wal;
        let open = QuiverEngine::open_inner(
            self.config,
            budget,
            self.wal_item_counter,
            self.wal_byte_counter,
            replay,
            self.control_frame_bytes,
        );
        if owns_wal_recovery {
            // A cancelled opener must not release the namespace lock while a
            // required-tail trim or purge can still mutate a WAL pathname.
            tokio::spawn(open)
                .await
                .map_err(|e| SegmentError::io_no_path(std::io::Error::other(e)))?
        } else {
            open.await
        }
    }
}

/// Access to the locked replay store before its WAL and segments are recovered.
pub struct ReplayRecovery<'a>(&'a Arc<ReplayBookmark>);

impl ReplayRecovery<'_> {
    /// Range of finalized segments still protected by the bookmark.
    #[must_use]
    pub fn segments(&self) -> std::ops::Range<SegmentSeq> {
        self.0.floor()..SegmentSeq::new(self.0.end())
    }

    /// Open an existing owner checkpoint under `<name>_checkpoints`. A missing
    /// directory or head is an error; resume never initializes a replacement.
    pub fn open_checkpoint(
        self,
        name: &str,
        max_bytes: std::num::NonZeroU64,
    ) -> std::io::Result<ReplayCheckpoint> {
        ReplayCheckpoint::open(Arc::clone(self.0), name, max_bytes, false)
    }
}

impl std::fmt::Debug for QuiverEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QuiverEngine")
            .field("config", &self.config)
            .field("metrics", &self.metrics)
            .field("next_segment_seq", &self.next_segment_seq)
            .finish_non_exhaustive()
    }
}

impl QuiverEngine {
    /// Maximum number of independent bundles in one explicit WAL group admission.
    pub const MAX_INGEST_GROUP_BUNDLES: usize = 256;

    /// Creates a builder for constructing a `QuiverEngine`.
    ///
    /// This provides a cleaner interface with sensible defaults
    /// (e.g., unlimited budget with backpressure policy).
    ///
    /// # Example
    ///
    /// ```ignore
    /// use otel_arrow_dfe_quiver::{QuiverEngine, QuiverConfig};
    ///
    /// #[tokio::main]
    /// async fn main() -> Result<(), Box<dyn std::error::Error>> {
    ///     let config = QuiverConfig::default().with_data_dir("/var/lib/quiver/data");
    ///     let engine = QuiverEngine::builder(config).build().await?;
    ///     Ok(())
    /// }
    /// ```
    #[must_use]
    pub const fn builder(config: QuiverConfig) -> QuiverEngineBuilder {
        QuiverEngineBuilder::new(config)
    }

    /// Opens a new persistence engine asynchronously.
    ///
    /// # Errors
    ///
    /// Returns an error if configuration validation fails or if the WAL
    /// cannot be initialized.
    pub async fn open(
        config: QuiverConfig,
        budget: Arc<crate::budget::DiskBudget>,
    ) -> Result<Arc<Self>> {
        Self::open_inner(config, budget, None, None, BookmarkAccess::Open(None), None).await
    }

    async fn open_inner(
        config: QuiverConfig,
        budget: Arc<crate::budget::DiskBudget>,
        wal_item_counter: Option<WalItemCounter>,
        wal_byte_counter: Option<WalByteCounter>,
        replay: BookmarkAccess,
        control_frame_bytes: Option<std::num::NonZeroU64>,
    ) -> Result<Arc<Self>> {
        config.validate()?;

        // Validate budget is large enough for WAL + two segments.
        // Uses DiskBudget::minimum_hard_cap() as the single source of truth
        // for the constraint: hard_cap >= wal_max + 2 * segment_target_size.
        // WAL contribution is zero when DurabilityMode::SegmentOnly.
        let segment_size = config.segment.target_size_bytes.get();
        let wal_max = crate::budget::DiskBudget::effective_wal_size(&config);
        let min_budget = crate::budget::DiskBudget::minimum_hard_cap(segment_size, wal_max);
        if let Some(frame) = control_frame_bytes {
            let frame = frame.get();
            if matches!(replay, BookmarkAccess::Open(None))
                || config.durability != DurabilityMode::Wal
            {
                return Err(QuiverError::invalid_config(
                    "control reserve requires a bookmarked WAL",
                ));
            }
            let max_group = segment_size.min(crate::wal::MAX_ROTATION_TARGET_BYTES);
            if !(crate::wal::ENTRY_HEADER_LEN as u64 + 8..=max_group).contains(&frame) {
                return Err(QuiverError::invalid_config(
                    "control reserve must fit a complete WAL frame within the group byte limit",
                ));
            }
            let active = config
                .wal
                .rotation_target_bytes
                .get()
                .min(crate::wal::MAX_ROTATION_TARGET_BYTES);
            // After covering all rotations the active file may still be at
            // its target. It must not strand the next group behind the reserve.
            let headers = 3 * WalWriter::HEADER_BYTES; // active + two possible rotations
            let working = max_group + headers + frame;
            if active + working > wal_max
                || segment_size
                    .checked_add(working)
                    .is_none_or(|n| n > budget.soft_cap())
            {
                return Err(QuiverError::invalid_config(
                    "WAL or disk budget too small for ordinary input and a reserved control frame",
                ));
            }
        }
        if budget.hard_cap() < min_budget && budget.hard_cap() != u64::MAX {
            let message = format!(
                "disk budget must be at least 2x segment size to prevent deadlock: \
                 hard cap {} bytes is too small for WAL max {} bytes + 2 * segment size {} bytes",
                budget.hard_cap(),
                wal_max,
                segment_size,
            );
            otel_error!(
                "quiver.engine.init",
                budget_cap = budget.hard_cap(),
                segment_size,
                min_budget,
                reason = "budget_too_small",
                message = message,
            );
            return Err(QuiverError::invalid_config(message));
        }

        // Validate segment headroom is at least segment_target_size.
        // The soft_cap headroom must reserve room for one full segment
        // finalization, otherwise used can overshoot the hard_cap.
        let headroom = budget.hard_cap().saturating_sub(budget.soft_cap());
        if headroom < segment_size && budget.hard_cap() != u64::MAX {
            return Err(QuiverError::invalid_config(format!(
                "budget segment_headroom ({headroom} bytes) must be at least segment_target_size \
                 ({segment_size} bytes); use DiskBudget::for_config() to construct a correctly \
                 configured budget",
            )));
        }

        let segment_dir = segment_dir(&config);
        if matches!(replay, BookmarkAccess::Open(None)) {
            // Claim the ordinary layout before checking its marker. A racing
            // replay creator must create this same directory exclusively.
            fs::create_dir_all(&segment_dir).map_err(|e| {
                otel_error!(
                    "quiver.engine.init",
                    path = %segment_dir.display(),
                    error = %e,
                    error_type = "io",
                    reason = "dir_create_failed",
                );
                SegmentError::io(segment_dir.clone(), e)
            })?;
        }
        let root = config.data_dir.clone();
        let durability = config.durability;
        let replay = match replay {
            BookmarkAccess::Locked(locked) => Some(locked),
            BookmarkAccess::Open(request) => tokio::task::spawn_blocking(move || {
                ReplayBookmark::open(&root, request, durability)
            })
            .await
            .map_err(|e| SegmentError::io(&config.data_dir, std::io::Error::other(e)))??,
        };

        // Probe whether the filesystem supports chmod/set_permissions.
        // Some filesystems (e.g., Azure Files SMB mounts, certain k8s
        // volumeMounts) return EPERM on permission changes. When unsupported,
        // we skip read-only enforcement for segments and WAL files.
        // The capability-backed profile requires POSIX permissions. Do not
        // probe a diagnostic pathname or degrade a failed chmod in that mode.
        let owner_only = replay.as_ref().is_some_and(|r| r.owner_only);
        let set_permissions_supported =
            owner_only || probe_set_permissions_support(&config.data_dir);

        // Create segment store with configured read mode and budget
        let mut segment_store =
            SegmentStore::with_budget(&segment_dir, config.read_mode, budget.clone());
        segment_store.replay = replay;
        let segment_store = Arc::new(segment_store);

        let mut discovery = segment_store
            .discover_existing(config.retention.max_age)
            .map_err(|e| SegmentError::io(segment_dir, std::io::Error::other(e)))?;

        // Create subscriber registry with segment store as provider
        let registry_config = RegistryConfig::new(&config.data_dir);
        let registry = if owner_only {
            SubscriberRegistry::owner_only(registry_config, segment_store.clone())
        } else {
            SubscriberRegistry::open(registry_config, segment_store.clone()).map_err(|e| {
                otel_error!(
                    "quiver.engine.init",
                    error = %e,
                    error_type = "io",
                    reason = "registry_open_failed",
                );
                SegmentError::io(config.data_dir.clone(), std::io::Error::other(e))
            })?
        };

        // Progress files may reference segments whose files were already
        // cleaned up. Reserve their sequence numbers as well as the ones seen
        // on disk, including candidates for reclamation.
        let discovered_next = match discovery
            .highest_seen
            .max(registry.highest_progress_segment())
        {
            Some(highest) => highest
                .raw()
                .checked_add(1)
                .filter(|&next| next != u64::MAX)
                .ok_or_else(|| SegmentError::InvalidFormat {
                    message: "no segment sequence available after recovery".into(),
                })?,
            None => 0,
        };
        let next_segment_seq = if let Some(bookmark) = &segment_store.replay {
            if discovered_next > bookmark.end() {
                return Err(QuiverError::invalid_config(
                    "subscriber progress beyond finalized replay end",
                ));
            }
            bookmark.end()
        } else {
            discovered_next
        };
        let wal_coverage = segment_store.replay.as_ref().and_then(|b| b.wal_coverage());
        discovery
            .verify_replay_files()
            .map_err(|e| SegmentError::io(&config.data_dir, std::io::Error::other(e)))?;
        // A segment-only bookmark has no WAL authority; in particular never
        // open, create, or "repair" an unrelated WAL at its conventional name.
        let wal_writer = if segment_store.replay.is_some() && wal_coverage.is_none() {
            None
        } else {
            Some(Arc::new(TokioMutex::new(
                initialize_wal_writer(
                    &config,
                    &budget,
                    set_permissions_supported,
                    segment_store.replay.clone(),
                )
                .await
                .map_err(|e| {
                    otel_error!(
                        "quiver.engine.init",
                        error = %e,
                        error_type = "io",
                        reason = "wal_init_failed",
                    );
                    e
                })?,
            )))
        };
        discovery
            .discard_unpublished_tail()
            .map_err(|e| SegmentError::io(&config.data_dir, std::io::Error::other(e)))?;
        let scan = discovery
            .activate()
            .map_err(|e| SegmentError::io(&config.data_dir, std::io::Error::other(e)))?;
        if !scan.found.is_empty() {
            otel_info!(
                "quiver.segment.scan",
                segment_count = scan.found.len(),
                next_segment_seq,
                message = "recovered segments from previous run",
            );
        }
        let mut startup_expired = RetentionLossCounts::default();
        if !scan.deleted.is_empty() {
            otel_info!(
                "quiver.segment.scan",
                deleted_count = scan.deleted.len(),
                next_segment_seq,
            );
            let mut deleted = Vec::with_capacity(scan.deleted.len());
            for (seq, bytes) in scan.deleted {
                startup_expired.segments += 1;
                startup_expired.reclaimed_bytes += bytes;
                deleted.push(seq);
            }
            registry.force_complete_segments(&deleted);
        }

        // Start with empty open segment and default cursor
        // WAL replay will populate these through the normal ingest path
        let engine = Arc::new(Self {
            config,
            control_frame_bytes,
            metrics: PersistenceMetrics::new(),
            wal_writer,
            open_segment: Mutex::new(OpenSegment::new()),
            segment_cursor: Mutex::new(WalConsumerCursor::default()),
            next_segment_seq: AtomicU64::new(next_segment_seq),
            cumulative_wal_bytes: AtomicU64::new(0),
            cumulative_segment_bytes: AtomicU64::new(0),
            force_dropped_segments: AtomicU64::new(0),
            force_dropped_bundles: AtomicU64::new(0),
            force_dropped_items: AtomicU64::new(0),
            force_dropped_bytes: AtomicU64::new(0),
            force_reclaimed_bytes: AtomicU64::new(0),
            dropped_items_by_shape: RwLock::new(HashMap::new()),
            expired_segments: AtomicU64::new(startup_expired.segments),
            expired_bundles: AtomicU64::new(startup_expired.bundles),
            expired_items: AtomicU64::new(startup_expired.items),
            expired_bytes: AtomicU64::new(startup_expired.bytes),
            expired_reclaimed_bytes: AtomicU64::new(startup_expired.reclaimed_bytes),
            pending_reclaimed: Mutex::new(HashMap::new()),
            expired_items_by_shape: RwLock::new(HashMap::new()),
            segment_store,
            registry: registry.clone(),
            budget: budget.clone(),
            set_permissions_supported,
        });

        // Wire segment store callback to notify registry of new segments
        // A strong callback would keep the store (and its writer lock) alive
        // forever through registry -> store -> callback -> registry.
        let registry_for_callback = Arc::downgrade(&registry);
        engine
            .segment_store
            .set_on_segment_registered(move |seq, bundle_count| {
                if let Some(registry) = registry_for_callback.upgrade() {
                    registry.on_segment_finalized(seq, bundle_count);
                }
            });

        // Apply startup max-age retention only after persisted subscriber
        // progress is loaded, so logical loss excludes already-resolved bundles.
        let _ = engine.cleanup_expired_segments().map_err(|e| {
            SegmentError::io(engine.config.data_dir.clone(), std::io::Error::other(e))
        })?;

        // Replay WAL entries that weren't finalized to segments before shutdown/crash
        // This uses the same ingest path as live ingestion (minus WAL writes)
        let replayed = if let Some(wal) = wal_coverage {
            engine
                .wal_writer()?
                .lock()
                .await
                .reclaim_bookmarked(wal.covered)
                .await?;
            let entries = MultiFileWalReader::open_for_replay(
                wal_path(&engine.config),
                engine.segment_store.replay.as_deref(),
                segment_cfg_hash(&engine.config),
            )?
            .required_tail(wal.covered, wal.accepted)?;
            let bundles = entries.map(move |entry| {
                let entry = entry?;
                let mut bundle = ReplayBundle::from_wal_entry(&entry).ok_or(
                    crate::wal::WalError::InvalidEntry("undecodable accepted WAL bundle"),
                )?;
                recover_bundle_counts(
                    &mut bundle,
                    entry.sequence,
                    wal_item_counter.as_ref(),
                    wal_byte_counter.as_ref(),
                );
                Ok::<_, QuiverError>((bundle, WalConsumerCursor::after(&entry)))
            });
            if let Some(frame) = engine.control_frame_bytes {
                let owner = Arc::clone(&engine);
                tokio::task::spawn_blocking(move || {
                    owner.restore_reserved_segment(bundles, frame.get())
                })
                .await
                .map_err(|e| SegmentError::io_no_path(std::io::Error::other(e)))??
            } else {
                let mut count = 0;
                for item in bundles {
                    let (bundle, cursor) = item?;
                    engine
                        .append_to_segment_and_maybe_finalize(&bundle, Some(cursor))
                        .await?;
                    count += 1;
                }
                count
            }
        } else if engine.segment_store.replay.is_some() {
            0
        } else {
            engine
                .replay_wal(wal_item_counter.as_ref(), wal_byte_counter.as_ref())
                .await?
        };
        if replayed > 0 {
            otel_info!("quiver.wal.replay", replayed,);
        }

        Ok(engine)
    }

    /// Inclusive first segment protected for replay, independently of subscriber ACKs.
    #[must_use]
    pub fn replay_keep_from(&self) -> Option<SegmentSeq> {
        self.segment_store.replay_floor()
    }

    /// Exclusive end of durably published replay segments, including when
    /// every earlier segment has been reclaimed.
    #[must_use]
    pub fn replay_finalized_end(&self) -> Option<SegmentSeq> {
        self.segment_store
            .replay
            .as_ref()
            .map(|b| SegmentSeq::new(b.end()))
    }

    /// Exclusively create a fresh owner checkpoint directory in a bookmarked
    /// store (blocking). Publish a genesis head before declaring it ready.
    pub fn create_replay_checkpoint(
        &self,
        name: &str,
        max_bytes: std::num::NonZeroU64,
    ) -> std::io::Result<ReplayCheckpoint> {
        let owner =
            self.segment_store.replay.as_ref().ok_or_else(|| {
                std::io::Error::other("owner checkpoints require a replay bookmark")
            })?;
        ReplayCheckpoint::open(Arc::clone(owner), name, max_bytes, true)
    }

    /// The published, exclusive WAL byte end of a writable bookmarked store.
    /// A sole writer can compare this before and after a *completed* failed
    /// admission to distinguish rejection from an accepted group. This is
    /// not a barrier for an admission whose calling future was cancelled.
    pub fn replay_wal_accepted_end(&self) -> Result<u64> {
        let bookmark = self.segment_store.replay.as_ref().ok_or_else(|| {
            QuiverError::invalid_config("WAL admission position requires a replay bookmark")
        })?;
        bookmark.check_writable()?;
        bookmark
            .wal_coverage()
            .map(|wal| wal.accepted)
            .ok_or_else(|| {
                QuiverError::invalid_config("WAL admission position requires WAL durability")
            })
    }

    fn wal_writer(&self) -> Result<&Arc<TokioMutex<WalWriter>>> {
        self.wal_writer
            .as_ref()
            .ok_or_else(|| QuiverError::invalid_config("segment-only replay store has no WAL"))
    }

    /// Durably release the prefix below `keep_from`. It is the owner's
    /// responsibility to checkpoint its work first. This cannot rewind the
    /// bookmark or release segments that have not yet finalized.
    pub async fn advance_replay_bookmark(&self, keep_from: SegmentSeq) -> Result<()> {
        self.segment_store
            .replay
            .as_ref()
            .ok_or_else(|| QuiverError::invalid_config("no replay bookmark in this store"))?
            .advance(keep_from)
            .await
    }

    /// Returns the configuration backing this engine.
    pub const fn config(&self) -> &QuiverConfig {
        &self.config
    }

    /// Returns the disk budget governing this engine's storage.
    ///
    /// Use this to inspect current usage, available capacity, or to share
    /// the budget with external components.
    pub const fn budget(&self) -> &Arc<crate::budget::DiskBudget> {
        &self.budget
    }

    /// Returns metric counters for instrumentation layers.
    pub const fn metrics(&self) -> &PersistenceMetrics {
        &self.metrics
    }

    /// Returns the cumulative bytes written to WAL since engine creation.
    /// This value never decreases, even as WAL files are rotated and purged.
    /// Useful for accurate throughput measurement without file system sampling.
    pub fn wal_bytes_written(&self) -> u64 {
        self.cumulative_wal_bytes.load(Ordering::Relaxed)
    }

    /// Returns the cumulative bytes written to segments since engine creation.
    /// This value never decreases, even as segments are cleaned up after consumption.
    /// Useful for accurate throughput measurement without file system sampling.
    pub fn segment_bytes_written(&self) -> u64 {
        self.cumulative_segment_bytes.load(Ordering::Relaxed)
    }

    /// Returns the total number of segments written since engine creation.
    ///
    /// This is a monotonically increasing counter, unlike `segment_store().segment_count()`
    /// which only shows currently-loaded segments (after cleanup, count decreases).
    /// Useful for tracking total segments written during a test run.
    pub fn total_segments_written(&self) -> u64 {
        self.next_segment_seq.load(Ordering::Relaxed)
    }

    /// Returns the total number of segments that have been force-dropped
    /// due to the DropOldest retention policy.
    ///
    /// This counter helps demonstrate data loss when using DropOldest vs
    /// Backpressure policy (which should always show 0 dropped segments).
    pub fn force_dropped_segments(&self) -> u64 {
        self.force_dropped_segments.load(Ordering::Relaxed)
    }

    /// Returns the total number of bundles lost due to force-dropped segments.
    ///
    /// This counter tracks the actual data loss (in bundle count) when using
    /// the DropOldest policy. Combined with `force_dropped_segments()`, this
    /// provides visibility into how much data was discarded to stay within
    /// the disk budget.
    pub fn force_dropped_bundles(&self) -> u64 {
        self.force_dropped_bundles.load(Ordering::Relaxed)
    }

    /// Returns the total number of individual data items lost due to
    /// force-dropped segments (DropOldest policy).
    ///
    /// This tracks the same events as [`force_dropped_bundles()`](Self::force_dropped_bundles)
    /// but counts individual records (log records, metric data points, spans)
    /// rather than bundles.
    ///
    /// **By design** this counter resets to zero on restart.  It records
    /// losses that occurred *during the current engine lifetime* only.
    pub fn force_dropped_items(&self) -> u64 {
        self.force_dropped_items.load(Ordering::Relaxed)
    }

    /// Returns cumulative retention-loss totals for this engine lifetime.
    pub fn retention_loss_snapshot(&self) -> RetentionLossSnapshot {
        RetentionLossSnapshot {
            drop_oldest: RetentionLossCounts {
                segments: self.force_dropped_segments(),
                bundles: self.force_dropped_bundles(),
                items: self.force_dropped_items(),
                bytes: self.force_dropped_bytes.load(Ordering::Relaxed),
                reclaimed_bytes: self.force_reclaimed_bytes.load(Ordering::Relaxed),
            },
            expired: RetentionLossCounts {
                segments: self.expired_segments(),
                bundles: self.expired_bundles(),
                items: self.expired_items(),
                bytes: self.expired_bytes.load(Ordering::Relaxed),
                reclaimed_bytes: self.expired_reclaimed_bytes.load(Ordering::Relaxed),
            },
        }
    }

    /// Drains pending dropped items grouped by slot shape for signal classification.
    pub fn drain_dropped_items_by_shape(&self) -> Vec<(Vec<crate::record_bundle::SlotId>, u64)> {
        let map = std::mem::take(&mut *self.dropped_items_by_shape.write());
        map.into_iter().collect()
    }

    /// Returns the total number of segments lost due to max_age retention.
    ///
    /// **By design** this counter resets to zero on restart. It records
    /// losses that occurred during the current engine lifetime only.
    pub fn expired_segments(&self) -> u64 {
        self.expired_segments.load(Ordering::Relaxed)
    }

    /// Returns the total number of bundles lost due to expired segments.
    ///
    /// This counter tracks data loss from segments deleted because they
    /// exceeded the [`RetentionConfig::max_age`]. Unlike `force_dropped_bundles()`
    /// which tracks DropOldest policy, this tracks time-based retention.
    ///
    /// [`RetentionConfig::max_age`]: crate::config::RetentionConfig::max_age
    pub fn expired_bundles(&self) -> u64 {
        self.expired_bundles.load(Ordering::Relaxed)
    }

    /// Returns the total number of individual data items lost due to
    /// expired segments (max_age retention policy).
    ///
    /// **By design** this counter resets to zero on restart.  It records
    /// losses that occurred *during the current engine lifetime* only.
    pub fn expired_items(&self) -> u64 {
        self.expired_items.load(Ordering::Relaxed)
    }

    /// Drains pending expired items grouped by slot shape for signal classification.
    pub fn drain_expired_items_by_shape(&self) -> Vec<(Vec<crate::record_bundle::SlotId>, u64)> {
        let map = std::mem::take(&mut *self.expired_items_by_shape.write());
        map.into_iter().collect()
    }

    /// Returns a snapshot of the open segment's bundle summaries.
    ///
    /// This method acquires a brief lock on the open segment to capture the current
    /// manifest and return per-bundle item counts and populated slot IDs. The
    /// snapshot is useful for telemetry collection and observability without
    /// blocking ingest operations for long.
    pub fn open_segment_bundle_summaries(&self) -> Vec<super::segment::OpenSegmentBundleSummary> {
        let open_seg = self.open_segment.lock();
        open_seg.snapshot_bundles()
    }

    /// Returns WAL statistics (rotation count, purge count).
    ///
    /// Call this before dropping the engine to capture final stats.
    #[cfg(test)]
    pub(crate) async fn wal_stats(&self) -> WalStats {
        let Some(writer) = &self.wal_writer else {
            return WalStats {
                rotation_count: 0,
                purge_count: 0,
            };
        };
        let writer = writer.lock().await;
        WalStats {
            rotation_count: writer.rotation_count(),
            purge_count: writer.purge_count(),
        }
    }

    /// Ingests a `RecordBundle` into the persistence layer.
    ///
    /// The bundle is first appended to the WAL for durability, then accumulated
    /// into the current open segment. If the segment exceeds the configured
    /// size or time threshold, it is finalized and written to disk.
    /// In bookmarked WAL mode a successful call additionally guarantees the
    /// frame and its accepted byte end have both crossed the durability barrier.
    ///
    /// # Budget gating
    ///
    /// The soft-cap check is a best-effort gate, not a serialized barrier.
    /// Multiple concurrent callers may pass the check before any of them
    /// records bytes via the WAL or segment path. This is safe because:
    ///
    /// - WAL appends are serialized (`TokioMutex`), so entries are added
    ///   one at a time.
    /// - Finalization is serialized (`Mutex<OpenSegment>`), so at most one
    ///   segment writes to disk at a time.
    /// - The `hard_cap - soft_cap = segment_target_size` headroom absorbs
    ///   the overshoot from racing callers, since individual WAL entries
    ///   are much smaller than a full segment.
    ///
    /// The hard cap may be temporarily exceeded by a small amount (sum of
    /// in-flight WAL entries), but this is bounded and self-correcting:
    /// once the soft cap is exceeded, subsequent callers are rejected.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The disk budget is over the soft cap (`StorageAtCapacity`)
    /// - WAL append fails
    /// - Segment finalization fails
    pub async fn ingest<B: RecordBundle>(&self, bundle: &B) -> Result<()> {
        self.metrics.record_ingest_attempt();
        if let Some(bookmark) = &self.segment_store.replay {
            if self.config.durability == DurabilityMode::Wal {
                return self
                    .ingest_bookmarked_wal(std::slice::from_ref(bundle), bookmark, false)
                    .await
                    .map(|_| ());
            }
            bookmark.check_writable()?;
        }
        self.check_ingest_capacity(0, self.budget.soft_cap())?;

        // Step 1: Append to WAL for durability (if enabled)
        // WAL bytes are tracked in the shared disk budget by the WalWriter/WalCoordinator.
        // They are released when WAL files are purged after segment finalization.
        let cursor = if self.config.durability == DurabilityMode::Wal {
            let wal_offset = self.append_to_wal_with_capacity_handling(bundle).await?;

            // Track cumulative WAL bytes for throughput measurement
            let wal_entry_bytes = wal_offset.next_offset.saturating_sub(wal_offset.position);
            let _ = self
                .cumulative_wal_bytes
                .fetch_add(wal_entry_bytes, Ordering::Relaxed);

            Some(WalConsumerCursor::from_offset(&wal_offset))
        } else {
            None
        };

        // Step 2: Append to open segment and finalize if threshold exceeded
        self.append_to_segment_and_maybe_finalize(bundle, cursor)
            .await
    }

    /// Durably admit one caller-supplied group to a bookmarked WAL. The
    /// receipt is its absolute WAL byte range `[start, end)` in this store
    /// incarnation, not a segment number or a deduplication key. Every input
    /// remains an independently readable bundle in the original order.
    ///
    /// Submit one to [`Self::MAX_INGEST_GROUP_BUNDLES`] bundles. For multiple
    /// bundles the framed byte limit is the segment target size or 256 MiB,
    /// whichever is smaller, and their Arrow buffers must fit the segment
    /// target. There is no timer or implicit waiting for peers.
    /// Without a control reserve, a singleton retains the ordinary `ingest`
    /// limit. With a reserve, the group limits apply to singletons too, and
    /// the encoded segment must fit the target before any frame is admitted.
    ///
    /// # Errors
    ///
    /// Requires WAL mode and a replay bookmark. The group must fit the
    /// configured storage budgets. After cancellation or an I/O failure the
    /// caller may not know the outcome; recovery admits all or none.
    pub async fn ingest_group<B: RecordBundle>(
        &self,
        bundles: &[B],
    ) -> Result<std::ops::Range<u64>> {
        self.metrics.record_ingest_attempt();
        let bookmark = self
            .segment_store
            .replay
            .as_ref()
            .filter(|_| self.config.durability == DurabilityMode::Wal)
            .ok_or_else(|| {
                QuiverError::invalid_config("group admission requires a bookmarked WAL store")
            })?;
        if bundles.is_empty() || bundles.len() > Self::MAX_INGEST_GROUP_BUNDLES {
            return Err(QuiverError::invalid_config(format!(
                "WAL admission group must contain 1 to {} bundles",
                Self::MAX_INGEST_GROUP_BUNDLES
            )));
        }
        self.ingest_bookmarked_wal(bundles, bookmark, false).await
    }

    /// Admit one bounded control bundle at the normal WAL and disk caps.
    /// Requires [`QuiverEngineBuilder::with_control_reserve`]. Control uses
    /// the same WAL framing, sync and byte-range receipt as data.
    /// An owner must authorize the record kind; a group cannot use this path.
    pub async fn ingest_control<B: RecordBundle>(
        &self,
        bundle: &B,
    ) -> Result<std::ops::Range<u64>> {
        self.metrics.record_ingest_attempt();
        let bookmark = self
            .segment_store
            .replay
            .as_ref()
            .filter(|_| self.control_frame_bytes.is_some())
            .ok_or_else(|| {
                QuiverError::invalid_config("no reserved control admission configured")
            })?;
        self.ingest_bookmarked_wal(std::slice::from_ref(bundle), bookmark, true)
            .await
    }

    fn check_ingest_capacity(&self, required: u64, ceiling: u64) -> Result<()> {
        let fits = || {
            self.budget
                .used()
                .checked_add(required)
                .is_some_and(|n| n <= ceiling)
        };
        if fits() {
            return Ok(());
        }
        if required > ceiling {
            return Err(QuiverError::invalid_config(
                "WAL admission group exceeds the disk budget",
            ));
        }
        let _ = self
            .cleanup_completed_segments()
            .map_err(|e| SegmentError::io(&self.config.data_dir, std::io::Error::other(e)))?;
        if self.budget.policy() == RetentionPolicy::DropOldest {
            while !fits() && self.force_drop_oldest_pending_segments() != 0 {}
        }
        if !fits() {
            return Err(QuiverError::StorageAtCapacity {
                available: ceiling.saturating_sub(self.budget.used()),
                soft_cap: ceiling,
            });
        }
        Ok(())
    }

    /// Core ingest logic: appends a bundle to the open segment and finalizes if thresholds are met.
    ///
    /// This is the shared path used by both live ingestion and WAL replay.
    /// During live ingestion, `cursor` is populated from the WAL offset.
    /// During WAL replay, `cursor` is populated from the WAL entry being replayed.
    ///
    /// Segment finalization writes the segment then records its size via
    /// `budget.add()`. The `hard_cap >= wal_max + 2 * segment_size`
    /// validation guarantees room for at least one finalization even when
    /// the budget is at the soft cap. WAL bytes are released after cursor
    /// persistence and purge.
    #[inline]
    async fn append_to_segment_and_maybe_finalize<B: RecordBundle>(
        &self,
        bundle: &B,
        cursor: Option<WalConsumerCursor>,
    ) -> Result<()> {
        if self.buffer_group(std::slice::from_ref(bundle), cursor)? {
            self.finalize_segment_impl().await?;
        }
        Ok(())
    }

    fn buffer_group<B: RecordBundle>(
        &self,
        bundles: &[B],
        cursor: Option<WalConsumerCursor>,
    ) -> Result<bool> {
        let mut segment = self.open_segment.lock();
        for bundle in bundles {
            let _ = segment.append(bundle)?;
        }
        Ok(self.finish_buffering(&segment, cursor))
    }

    fn finish_buffering(&self, segment: &OpenSegment, cursor: Option<WalConsumerCursor>) -> bool {
        if let Some(c) = cursor {
            *self.segment_cursor.lock() = c;
        }

        // Check if we should finalize based on size threshold
        let estimated_size = segment.estimated_size_bytes();
        let target_size = self.config.segment.target_size_bytes.get() as usize;
        let size_exceeded = estimated_size >= target_size;

        // Check if we should finalize based on time threshold
        let max_duration = self.config.segment.max_open_duration;
        let time_exceeded = segment
            .opened_at()
            .is_some_and(|opened_at| opened_at.elapsed() >= max_duration);

        // Check if we should finalize based on stream count threshold
        // (too many unique (slot, schema) pairs indicates schema evolution pressure)
        let stream_count = segment.stream_count();
        let max_streams = self.config.segment.max_stream_count as usize;
        let streams_exceeded = stream_count >= max_streams;

        size_exceeded || time_exceeded || streams_exceeded
    }

    // Called on the blocking pool during exclusive open. Timer/size cuts
    // between recovered frames would pay for files never reserved at admission.
    fn restore_reserved_segment(
        &self,
        bundles: impl Iterator<Item = Result<(ReplayBundle, WalConsumerCursor)>>,
        control_bytes: u64,
    ) -> Result<usize> {
        let mut tail = OpenSegment::new();
        let mut last = None;
        for item in bundles {
            let (bundle, cursor) = item?;
            let _ = tail.append(&bundle)?;
            last = Some(cursor);
        }
        let Some(cursor) = last else {
            return Ok(0);
        };
        let used = self.budget.used();
        let target = self.config.segment.target_size_bytes.get();
        // An older tail can exceed one target only if actual spare space
        // covers the excess without borrowing the control allocation.
        let spare = self
            .budget
            .soft_cap()
            .saturating_sub(used)
            .saturating_sub(control_bytes + WalWriter::HEADER_BYTES);
        let limit = target
            .max(spare)
            .min(self.budget.hard_cap().saturating_sub(used));
        if !SegmentWriter::certify_size(&mut tail, limit)? {
            return Err(QuiverError::invalid_config(
                "accepted WAL tail cannot fit its encoded finalization budget; increase raw capacity and reopen",
            ));
        }
        let count = tail.bundle_count();
        *self.open_segment.lock() = tail;
        *self.segment_cursor.lock() = cursor;
        Ok(count)
    }

    /// `None` means finalize the existing prefix and retry with an empty segment.
    async fn certified_append<B: RecordBundle, L: Send + 'static>(
        &self,
        bundles: &[B],
        wal_bytes: u64,
        lease: L,
    ) -> Result<(L, Option<OpenSegment>)> {
        let mut candidate = {
            let segment = self.open_segment.lock();
            // Charge prefix re-encoding to the new input, with a 4 KiB
            // floor for fixed IPC/manifest work. A long run of tiny groups
            // must not repeatedly traverse an arbitrarily large prefix.
            let work_limit = wal_bytes.max(4096) * 8;
            if segment
                .certified_bytes
                .unwrap_or(0)
                .max(segment.estimated_size_bytes() as u64)
                > work_limit
            {
                return Ok((lease, None));
            }
            segment.clone()
        };
        let empty = candidate.is_empty();
        for bundle in bundles {
            let _ = candidate.append(bundle)?;
        }
        let target = self.config.segment.target_size_bytes.get();
        tokio::task::spawn_blocking(move || {
            let fits = SegmentWriter::certify_size(&mut candidate, target)?;
            if empty && !fits {
                return Err(QuiverError::invalid_config(
                    "group's encoded segment exceeds the segment target; split the group or increase the target",
                ));
            }
            Ok((lease, fits.then_some(candidate)))
        }).await.map_err(|e| SegmentError::io_no_path(std::io::Error::other(e)))?
    }

    async fn ingest_bookmarked_wal<B: RecordBundle>(
        &self,
        bundles: &[B],
        bookmark: &Arc<ReplayBookmark>,
        control: bool,
    ) -> Result<std::ops::Range<u64>> {
        let target = self.config.segment.target_size_bytes.get();
        let exact = self.control_frame_bytes.is_some() || bundles.len() > 1;
        let reserve = self.control_frame_bytes.filter(|_| !control);
        let ceiling = self.budget.soft_cap()
            - reserve.map_or(0, |n| target + n.get() + WalWriter::HEADER_BYTES);
        let byte_limit = if control {
            self.control_frame_bytes
                .expect("configured control admission")
                .get() as usize
        } else if !exact {
            usize::MAX
        } else {
            target.min(crate::wal::MAX_ROTATION_TARGET_BYTES) as usize
        };
        let mut retried = false;
        loop {
            let permit = bookmark.lock_update().await?;
            if !exact {
                self.check_ingest_capacity(0, ceiling)?;
            } else if !self.open_segment.lock().can_append_group(bundles, target)? {
                drop(permit);
                self.finalize_segment_impl().await?;
                continue;
            }
            let mut writer = Arc::clone(self.wal_writer()?).lock_owned().await;
            let prepared = writer
                .prepare_group(bundles, byte_limit)
                .await
                .map_err(QuiverError::from)
                .and_then(|group| {
                    if let Some(reserve) = reserve {
                        writer.check_control_headroom(&group, reserve.get())?;
                    }
                    if exact {
                        self.check_ingest_capacity(group.disk_growth, ceiling)?;
                    }
                    Ok(group)
                });
            let group = match prepared {
                Ok(group) => group,
                Err(e) if e.is_at_capacity() && !retried => {
                    drop(writer);
                    drop(permit);
                    self.finalize_segment_impl().await?;
                    retried = true;
                    continue;
                }
                Err(e) => return Err(e),
            };
            let range = group.start..group.last.next_offset;
            let cursor = WalConsumerCursor::from_offset(&group.last);
            let (permit, candidate) = if self.control_frame_bytes.is_some() {
                // Keep one sizing worker per namespace even across cancellation.
                let ((permit, _owner), checked) = self
                    .certified_append(
                        bundles,
                        range.end - range.start,
                        (permit, Arc::clone(bookmark)),
                    )
                    .await?;
                let Some(candidate) = checked else {
                    drop(writer);
                    drop(permit);
                    self.finalize_segment_impl().await?;
                    continue;
                };
                (permit, Some(candidate))
            } else {
                (permit, None)
            };
            let admission = bookmark.begin_admission(permit);
            let should_finalize = if let Some(candidate) = candidate {
                let mut segment = self.open_segment.lock();
                *segment = candidate;
                self.finish_buffering(&segment, Some(cursor))
            } else {
                self.buffer_group(bundles, Some(cursor))?
            };
            // Only one transaction owns the update permit. No borrowed input
            // crosses the task boundary: IPC bytes are already in the writer.
            let (start, end) = (range.start, range.end);
            tokio::spawn(async move {
                writer.write_prepared(group).await?;
                let admission = tokio::task::spawn_blocking(move || -> Result<_> {
                    admission.accept(start, end)?;
                    Ok(admission)
                })
                .await
                .map_err(|e| SegmentError::io_no_path(std::io::Error::other(e)))??;
                writer.finish_rotation().await?;
                admission.finish();
                Ok::<_, QuiverError>(())
            })
            .await
            .map_err(|e| SegmentError::io_no_path(std::io::Error::other(e)))??;
            let _ = self
                .cumulative_wal_bytes
                .fetch_add(end - start, Ordering::Relaxed);
            if should_finalize {
                self.finalize_segment_impl().await?;
            }
            return Ok(range);
        }
    }

    /// Replays WAL entries that weren't finalized to segments before shutdown/crash.
    ///
    /// This method reads the WAL starting from the cursor position (entries already
    /// finalized to segments are skipped), and replays the remaining entries through
    /// the normal ingest path. This ensures consistent finalization behavior between
    /// WAL replay and live ingestion.
    ///
    /// # Returns
    ///
    /// The number of WAL entries replayed.
    #[must_use = "the replay count indicates recovery status and should be logged"]
    async fn replay_wal(
        &self,
        wal_item_counter: Option<&WalItemCounter>,
        wal_byte_counter: Option<&WalByteCounter>,
    ) -> Result<usize> {
        let wal_path = wal_path(&self.config);

        // Load cursor sidecar to find where we left off
        let cursor_path = CursorSidecar::path_for(&wal_path);

        // Track whether we're using a potentially stale/missing cursor that could cause duplicates
        let mut cursor_may_cause_duplicates = false;

        let cursor_position = match tokio::fs::read(&cursor_path).await {
            Ok(data) => match CursorSidecar::decode(&data) {
                Ok(c) => c.wal_position,
                Err(e) => {
                    otel_warn!(
                        "quiver.wal.cursor.load",
                        error = %e,
                        error_type = "decode",
                        reason = "decode_failed",
                        message = "replaying from start, duplicates may occur",
                    );
                    cursor_may_cause_duplicates = true;
                    0
                }
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => {
                otel_warn!(
                    "quiver.wal.cursor.load",
                    error = %e,
                    error_type = "io",
                    reason = "read_failed",
                    message = "replaying from start, duplicates may occur",
                );
                cursor_may_cause_duplicates = true;
                0
            }
        };

        // Try to open the multi-file WAL reader (handles both rotated and active files)
        let reader = match MultiFileWalReader::open(&wal_path) {
            Ok(r) => r,
            Err(e) => {
                // WAL files don't exist or are invalid - this is fine on first run
                otel_debug!(
                    "quiver.wal.replay",
                    error = %e,
                    error_type = "io",
                );
                return Ok(0);
            }
        };

        // Clamp cursor_position to actual WAL bounds to handle stale/corrupted sidecar values
        let wal_end = reader.wal_end_position();
        let cursor_position = if cursor_position > wal_end {
            otel_warn!(
                "quiver.wal.cursor.load",
                cursor_position,
                wal_end,
                reason = "clamped",
                message = "cursor position beyond WAL bounds, clamped to end",
            );
            wal_end
        } else {
            cursor_position
        };

        // Log warning if cursor was missing/corrupted and we're replaying from a non-zero position
        if cursor_may_cause_duplicates && cursor_position > 0 {
            otel_warn!(
                "quiver.wal.cursor.load",
                cursor_position,
                reason = "invalid",
                message = "replaying from start with invalid cursor, duplicates possible",
            );
        }

        // Iterate from the cursor position (skip already-finalized entries)
        // The multi-file reader handles finding the right file(s) to start from
        let iter = match reader.iter_from(cursor_position) {
            Ok(iter) => iter,
            Err(e) => {
                otel_warn!(
                    "quiver.wal.replay",
                    error = %e,
                    error_type = "io",
                    cursor_position,
                    message = "starting fresh",
                );
                return Ok(0);
            }
        };

        let mut replayed_count = 0;
        let mut skipped_expired = 0u64;
        let mut stopped_at_corruption = false;

        // Compute max_age cutoff once before the loop so expired WAL entries
        // are not replayed into new segments, which would reset their age and
        // cause them to be retained longer than intended.
        // If max_age is so large that it underflows past the epoch, clamp to
        // UNIX_EPOCH (effectively disabling filtering, which is correct).
        let max_age_cutoff = self
            .config
            .retention
            .max_age
            .map(|max_age| SystemTime::now().checked_sub(max_age).unwrap_or(UNIX_EPOCH));

        for entry_result in iter {
            let entry = match entry_result {
                Ok(e) => e,
                Err(crate::wal::WalError::UnexpectedEof(context)) => {
                    // UnexpectedEof is expected during crash recovery - it means the
                    // last write was incomplete when the process died. This is normal
                    // and we should stop replay here (the partial entry is discarded).
                    otel_debug!(
                        "quiver.wal.replay",
                        context,
                        replayed_so_far = replayed_count,
                        status = "stopped_incomplete",
                        message = "stopped at incomplete entry, expected after crash",
                    );
                    break;
                }
                Err(e) => {
                    // CRC mismatch, InvalidEntry, etc. indicate corruption.
                    // Log prominently but continue - availability > perfect recovery.
                    // We can't safely read past corruption (entry boundaries unknown),
                    // so stop replay here.
                    stopped_at_corruption = true;
                    otel_error!(
                        "quiver.wal.replay",
                        error = %e,
                        error_type = "corruption",
                        replayed_so_far = replayed_count,
                        reason = "corruption",
                        message = "stopping replay at corruption boundary",
                    );
                    break;
                }
            };

            // Skip WAL entries that are older than max_age -- replaying them
            // would effectively reset their age to zero and cause them to be
            // retained longer than intended.
            //
            // Note: WAL entries are NOT assumed to be sorted by ingestion_time,
            // so we check every entry individually rather than short-circuiting.
            //
            // We check the raw timestamp BEFORE decoding to a ReplayBundle to
            // avoid spending cycles on IPC deserialization for expired entries.
            if let Some(cutoff) = max_age_cutoff {
                let entry_time = if entry.ingestion_ts_nanos >= 0 {
                    UNIX_EPOCH + Duration::from_nanos(entry.ingestion_ts_nanos as u64)
                } else {
                    UNIX_EPOCH
                };
                if entry_time < cutoff {
                    skipped_expired += 1;
                    if wal_item_counter.is_some() || wal_byte_counter.is_some() {
                        match ReplayBundle::from_wal_entry(&entry) {
                            Some(bundle) => {
                                if let Some(counter) = wal_item_counter {
                                    match counter(&bundle) {
                                        Some(item_count) => {
                                            let _ = self
                                                .expired_items
                                                .fetch_add(item_count, Ordering::Relaxed);
                                            if item_count > 0 {
                                                let mut slot_ids = entry
                                                    .slots
                                                    .iter()
                                                    .map(|slot| slot.slot_id)
                                                    .collect::<Vec<_>>();
                                                slot_ids.sort_unstable();
                                                *self
                                                    .expired_items_by_shape
                                                    .write()
                                                    .entry(slot_ids)
                                                    .or_insert(0) += item_count;
                                            }
                                        }
                                        None => {
                                            otel_warn!(
                                                "quiver.wal.expiry.accounting",
                                                sequence = entry.sequence,
                                                slot_count = entry.slots.len(),
                                                reason = "item_count_unavailable",
                                                message = "deleting expired WAL entry without item loss accounting because the item counter returned no count",
                                            );
                                        }
                                    }
                                }
                                if let Some(counter) = wal_byte_counter {
                                    match counter(&bundle) {
                                        Some(byte_count) => {
                                            let _ = self
                                                .expired_bytes
                                                .fetch_add(byte_count, Ordering::Relaxed);
                                        }
                                        None => {
                                            otel_warn!(
                                                "quiver.wal.expiry.accounting",
                                                sequence = entry.sequence,
                                                slot_count = entry.slots.len(),
                                                reason = "byte_count_unavailable",
                                                message = "deleting expired WAL entry without byte loss accounting because the byte counter returned no count",
                                            );
                                        }
                                    }
                                }
                            }
                            None => {
                                otel_warn!(
                                    "quiver.wal.expiry.accounting",
                                    sequence = entry.sequence,
                                    slot_count = entry.slots.len(),
                                    reason = "decode_failed",
                                    message = "deleting expired WAL entry without item loss accounting because bundle decoding failed",
                                );
                            }
                        }
                    }
                    // Advance cursor past this entry so it won't be retried.
                    let cursor = WalConsumerCursor::after(&entry);
                    {
                        let mut cp = self.segment_cursor.lock();
                        *cp = cursor;
                    }
                    continue;
                }
            }

            // Decode WAL entry into a ReplayBundle
            let mut bundle = match ReplayBundle::from_wal_entry(&entry) {
                Some(b) => b,
                None => {
                    // Decode failure logged by from_wal_entry with slot details
                    otel_warn!(
                        "quiver.wal.entry.decode",
                        sequence = entry.sequence,
                        slot_count = entry.slots.len(),
                        scope = "entry",
                    );
                    // Still update cursor past this entry so we don't retry it
                    let cursor = WalConsumerCursor::after(&entry);
                    {
                        let mut cp = self.segment_cursor.lock();
                        *cp = cursor;
                    }
                    continue;
                }
            };

            recover_bundle_counts(
                &mut bundle,
                entry.sequence,
                wal_item_counter,
                wal_byte_counter,
            );

            // Replay through the normal ingest path (minus WAL write)
            let cursor = WalConsumerCursor::after(&entry);
            if let Err(e) = self
                .append_to_segment_and_maybe_finalize(&bundle, Some(cursor))
                .await
            {
                // Log segment errors prominently - these could indicate disk issues
                otel_error!(
                    "quiver.wal.replay",
                    error = %e,
                    error_type = "io",
                    sequence = entry.sequence,
                );
                // For critical errors like disk full, we should stop replay
                // to avoid silent data loss. The next restart will retry.
                return Err(e);
            }

            replayed_count += 1;
        }

        if skipped_expired > 0 {
            otel_info!(
                "quiver.wal.replay",
                skipped_expired,
                message = "skipped expired WAL entries during replay (max_age)"
            );
            let _ = self
                .expired_bundles
                .fetch_add(skipped_expired, Ordering::Relaxed);

            // If we only skipped entries (nothing replayed), persist the cursor
            // so subsequent restarts don't re-scan the same expired WAL tail.
            if replayed_count == 0 {
                let cursor = *self.segment_cursor.lock();
                let mut wal_writer = self.wal_writer()?.lock().await;
                wal_writer.persist_cursor(&cursor).await?;
            }
        }

        if replayed_count > 0 || stopped_at_corruption {
            otel_info!(
                "quiver.wal.replay",
                replayed_count,
                stopped_at_corruption,
                cursor_position,
            );
        }

        Ok(replayed_count)
    }

    /// Appends a bundle to the WAL asynchronously, handling capacity errors transparently.
    ///
    /// If the WAL is at capacity, this method:
    /// 1. Finalizes the current segment to advance the WAL cursor
    /// 2. Retries the WAL append
    ///
    /// This allows the engine to handle large segment sizes that exceed the
    /// WAL capacity without requiring caller intervention.
    async fn append_to_wal_with_capacity_handling<B: RecordBundle>(
        &self,
        bundle: &B,
    ) -> Result<crate::wal::WalOffset> {
        // First attempt
        let first_result = {
            let mut writer = self.wal_writer()?.lock().await;
            writer.append_bundle(bundle).await
        };

        match first_result {
            Ok(offset) => Ok(offset),
            Err(ref e) if e.is_at_capacity() => {
                // WAL is full - finalize the current segment to advance the cursor
                // and free WAL space, then retry the append.
                otel_warn!(
                    "quiver.wal.backpressure",
                    message = "finalizing segment to free space before retry",
                );
                self.finalize_segment_impl().await?;

                // Retry the append after finalization freed space
                let mut writer = self.wal_writer()?.lock().await;
                writer.append_bundle(bundle).await.map_err(Into::into)
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Flushes the current open segment to disk, making all ingested data
    /// available to subscribers.
    ///
    /// This is a checkpoint operation--the engine remains fully operational
    /// and can continue accepting new bundles. Use this when you need to
    /// ensure all ingested data is durable and visible to subscribers without
    /// shutting down.
    ///
    /// Note: Normally segments are finalized automatically based on size and
    /// time thresholds. This method is primarily useful for testing or when
    /// you need immediate durability guarantees.
    ///
    /// # Errors
    ///
    /// Returns an error if segment finalization fails.
    pub async fn flush(&self) -> Result<()> {
        self.finalize_segment_impl().await
    }

    /// Gracefully shuts down the engine, finalizing any open segment.
    ///
    /// After calling this, the engine should not be used for further ingestion.
    /// This ensures that any accumulated data in the open segment is written
    /// to disk. Without calling this, data in the open segment will only be
    /// recoverable via WAL replay.
    ///
    /// For checkpointing without shutdown, use [`flush()`](Self::flush) instead.
    ///
    /// # Errors
    ///
    /// Returns an error if segment finalization fails.
    pub async fn shutdown(&self) -> Result<()> {
        let result = self.finalize_segment_impl().await;
        if let Err(ref e) = result {
            if self.config.durability == DurabilityMode::Wal {
                otel_warn!(
                    "quiver.engine.stop",
                    error = %e,
                    error_type = "io",
                    message = "data recoverable via WAL replay",
                );
            } else {
                otel_error!(
                    "quiver.engine.stop",
                    error = %e,
                    error_type = "io",
                    message = "data in open segment will be lost, WAL is disabled",
                );
            }
        }
        otel_info!(
            "quiver.engine.stop",
            cumulative_segment_bytes = self.cumulative_segment_bytes.load(Ordering::Relaxed),
            force_dropped_segments = self.force_dropped_segments.load(Ordering::Relaxed),
            force_dropped_bundles = self.force_dropped_bundles.load(Ordering::Relaxed),
        );
        result
    }

    /// Finalizes the current open segment and writes it to disk asynchronously.
    ///
    /// Uses async I/O for segment writing and WAL cursor persistence.
    ///
    /// Budget accounting: the segment is written first, then its size is
    /// recorded via `budget.add()`. The `soft_cap` (= `hard_cap - segment_size`)
    /// guarantees that even if `used` was at the soft cap before finalization,
    /// the resulting `used` won't exceed `hard_cap`.
    async fn finalize_segment_impl(&self) -> Result<()> {
        let replay_update = match &self.segment_store.replay {
            Some(bookmark) => Some((Arc::clone(bookmark), bookmark.lock_update().await?)),
            None => None,
        };
        let (seq, segment, cursor) = {
            let mut segment_guard = self.open_segment.lock();
            if segment_guard.is_empty() {
                return Ok(());
            }
            // Reserve the sequence before taking buffered data. Wrapping here
            // could overwrite an existing segment after recovery.
            let raw = self.next_segment_seq.load(Ordering::SeqCst);
            if let Some((bookmark, _)) = &replay_update
                && (raw != bookmark.end() || raw >= u64::MAX - 1)
            {
                bookmark.stop_writes();
                return Err(QuiverError::invalid_config(
                    "cannot allocate contiguous replay segment; reopen the store",
                ));
            }
            let next = raw
                .checked_add(1)
                .ok_or_else(|| SegmentError::InvalidFormat {
                    message: "no segment sequence available for finalization".into(),
                })?;
            self.next_segment_seq.store(next, Ordering::SeqCst);
            let mut cursor_guard = self.segment_cursor.lock();
            let segment = std::mem::take(&mut *segment_guard);
            let cursor = std::mem::take(&mut *cursor_guard);
            (SegmentSeq::new(raw), segment, cursor)
        };

        // Write the segment file (streaming serialization - no intermediate buffer)
        let segment_path = self.segment_path(seq);
        let writer = SegmentWriter::new(seq, self.set_permissions_supported);
        if let Some((bookmark, permit)) = replay_update {
            // Do not cancel publication midway if the flush future is dropped.
            // Both the segment publication and any subsequent WAL retirement
            // own the namespace lock and update permit until I/O completes.
            let store = Arc::clone(&self.segment_store);
            let publication = tokio::task::spawn_blocking(move || -> Result<_> {
                let size = store.finalize_bookmarked(
                    &bookmark,
                    &permit,
                    writer,
                    segment,
                    cursor.position(),
                )?;
                Ok((size, bookmark, permit))
            });
            let size = if self.config.durability == DurabilityMode::Wal {
                let wal = Arc::clone(self.wal_writer()?);
                tokio::spawn(async move {
                    let (size, bookmark, _permit) = publication
                        .await
                        .map_err(std::io::Error::other)
                        .map_err(SegmentError::io_no_path)??;
                    wal.lock()
                        .await
                        .reclaim_bookmarked(cursor.position())
                        .await
                        .inspect_err(|_| bookmark.stop_writes())?;
                    Ok::<_, QuiverError>(size)
                })
                .await
                .map_err(|e| SegmentError::io(&segment_path, std::io::Error::other(e)))?
            } else {
                publication
                    .await
                    .map_err(|e| SegmentError::io(&segment_path, std::io::Error::other(e)))?
                    .map(|(size, _, _)| size)
            }
            .inspect_err(|_| self.metrics.record_flush_failure())?;
            let _ = self
                .cumulative_segment_bytes
                .fetch_add(size, Ordering::Relaxed);
            return Ok(());
        }
        let (bytes_written, _checksum) = writer
            .write_segment(&segment_path, segment)
            .await
            .map_err(|e| {
                self.metrics.record_flush_failure();
                otel_error!(
                    "quiver.segment.flush",
                    segment = seq.raw(),
                    path = %segment_path.display(),
                    error = %e,
                    error_type = "io",
                    message = "data may only be recoverable via WAL replay",
                );
                // Attempt immediate cleanup of the partially-written file.
                // On failure (e.g., file still locked on Windows), the file will be
                // cleaned up via the periodic retry mechanism in maintain().
                let cleanup_path = segment_path.clone();
                let cleanup_seq = seq;
                match fs::remove_file(&cleanup_path) {
                    Ok(()) => {
                        otel_debug!(
                            "quiver.segment.cleanup",
                            segment = cleanup_seq.raw(),
                            path = %cleanup_path.display(),
                            message = "successfully removed stale partial segment file",
                        );
                    }
                    Err(rm_err) if rm_err.kind() == std::io::ErrorKind::NotFound => {
                        // File was already removed (e.g., concurrent cleanup).
                        otel_debug!(
                            "quiver.segment.cleanup",
                            segment = cleanup_seq.raw(),
                            message = "file already removed",
                        );
                    }
                    Err(rm_err) => {
                        // File removal failed (e.g., still locked). Schedule deferred cleanup
                        // via segment_store's pending delete retry mechanism.
                        otel_warn!(
                            "quiver.segment.cleanup",
                            segment = cleanup_seq.raw(),
                            path = %cleanup_path.display(),
                            error = %rm_err,
                            message = "deferred cleanup - will retry via maintain()",
                        );
                        self.segment_store
                            .defer_orphaned_segment_cleanup(cleanup_seq);
                    }
                }
                e
            })?;

        otel_debug!("quiver.segment.flush", segment = seq.raw(), bytes_written,);

        // Track cumulative bytes (never decreases, for accurate throughput measurement)
        let _ = self
            .cumulative_segment_bytes
            .fetch_add(bytes_written, Ordering::Relaxed);

        // Record the segment's bytes in the budget.
        // This is safe: the soft_cap reserves headroom for exactly this.
        self.budget.add(bytes_written);

        // Step 5: Advance WAL cursor now that segment is durable
        {
            let mut wal_writer = self.wal_writer()?.lock().await;
            wal_writer.persist_cursor(&cursor).await.map_err(|e| {
                otel_error!(
                    "quiver.segment.flush",
                    segment = seq.raw(),
                    error = %e,
                    error_type = "io",
                    message = "WAL replay may produce duplicates on restart",
                );
                e
            })?;
        }

        // Step 6: Register segment with store (triggers subscriber notification).
        // Budget was already recorded above, so register_segment will skip
        // duplicate accounting (the file size was already added).
        let _ = self.segment_store.register_new_segment(seq);

        Ok(())
    }

    // -------------------------------------------------------------------------
    // Subscriber API
    // -------------------------------------------------------------------------

    /// Registers a new subscriber with the given ID.
    ///
    /// If a progress file exists for this subscriber, its state is loaded.
    /// The subscriber starts in inactive state; call `activate` to begin
    /// receiving bundles.
    ///
    /// # Errors
    ///
    /// Returns an error if the subscriber is already registered.
    pub fn register_subscriber(
        &self,
        id: SubscriberId,
    ) -> std::result::Result<(), SubscriberError> {
        self.registry.register(id)
    }

    /// Activates a subscriber, enabling bundle delivery.
    ///
    /// # Errors
    ///
    /// Returns an error if the subscriber is not registered.
    pub fn activate_subscriber(
        &self,
        id: &SubscriberId,
    ) -> std::result::Result<(), SubscriberError> {
        self.registry.activate(id)
    }

    /// Polls for the next available bundle for the subscriber.
    ///
    /// Non-blocking: returns `None` immediately if no bundles are available.
    /// Returns an RAII handle that must be resolved via `ack()`, `reject()`,
    /// or `defer()` before being dropped.
    ///
    /// For async waiting, use [`next_bundle`](Self::next_bundle).
    pub fn poll_next_bundle(
        self: &Arc<Self>,
        id: &SubscriberId,
    ) -> std::result::Result<Option<BundleHandle<RegistryCallback<SegmentStore>>>, SubscriberError>
    {
        self.registry.poll_next_bundle(id)
    }

    /// Waits asynchronously for the next available bundle.
    ///
    /// This is the primary async API for consuming bundles. It awaits until
    /// a bundle becomes available, the timeout expires, or cancellation is requested.
    ///
    /// Returns an RAII handle that must be resolved via `ack()`, `reject()`,
    /// or `defer()` before being dropped.
    ///
    /// # Arguments
    ///
    /// * `id` - The subscriber ID
    /// * `timeout` - Maximum time to wait for a bundle. If `None`, waits indefinitely.
    /// * `cancel` - Optional cancellation token for graceful shutdown.
    ///
    /// # Returns
    ///
    /// * `Ok(Some(handle))` - A bundle is available
    /// * `Ok(None)` - Timeout expired with no bundle available
    /// * `Err(SubscriberError::Cancelled)` - Cancellation was requested
    /// * `Err(_)` - Subscriber not found or not active
    ///
    /// # Example
    ///
    /// ```ignore
    /// use std::time::Duration;
    /// use otel_arrow_dfe_quiver::CancellationToken;
    ///
    /// let cancel = CancellationToken::new();
    ///
    /// // Wait up to 5 seconds for a bundle, with cancellation support
    /// let handle = engine
    ///     .next_bundle(&subscriber_id, Some(Duration::from_secs(5)), Some(&cancel))
    ///     .await?;
    ///
    /// if let Some(bundle) = handle {
    ///     // Process the bundle...
    ///     bundle.ack();
    /// }
    /// ```
    pub async fn next_bundle(
        self: &Arc<Self>,
        id: &SubscriberId,
        timeout: Option<Duration>,
        cancel: Option<&tokio_util::sync::CancellationToken>,
    ) -> std::result::Result<Option<BundleHandle<RegistryCallback<SegmentStore>>>, SubscriberError>
    {
        self.registry.next_bundle(id, timeout, cancel).await
    }

    /// Claims a specific bundle for a subscriber.
    ///
    /// Used for retry scenarios where the embedding layer needs to re-acquire
    /// a previously deferred bundle.
    ///
    /// # Errors
    ///
    /// Returns an error if the bundle is not available (already resolved or claimed).
    pub fn claim_bundle(
        self: &Arc<Self>,
        id: &SubscriberId,
        bundle_ref: BundleRef,
    ) -> std::result::Result<BundleHandle<RegistryCallback<SegmentStore>>, SubscriberError> {
        self.registry.claim_bundle(id, bundle_ref)
    }

    // -------------------------------------------------------------------------
    // Maintenance API
    // -------------------------------------------------------------------------

    /// Deletes segment files that have been fully processed by all subscribers.
    ///
    /// Finds the minimum incomplete segment across all active subscribers
    /// and deletes all segments before that threshold.
    ///
    /// Returns the number of segments deleted.
    ///
    /// # Errors
    ///
    /// Returns an error if segment deletion fails.
    pub fn cleanup_completed_segments(&self) -> std::result::Result<usize, SubscriberError> {
        let retried = if self.segment_store.replay.is_some() {
            // Intake may be paused until a previously authorized unlink succeeds.
            self.retry_pending_deletes()
        } else {
            0
        };
        Ok(retried + self.delete_completed_prefix()?)
    }

    fn delete_completed_prefix(&self) -> std::result::Result<usize, SubscriberError> {
        // Find the oldest incomplete segment across all subscribers.
        // All segments before this are fully processed.
        let delete_boundary = match self.registry.oldest_incomplete_segment() {
            Some(seq) => seq, // Delete segments strictly before this
            None => {
                // No incomplete segments. This could mean:
                // 1. No subscribers or no segments tracked yet - should not delete
                // 2. All tracked segments are complete - can delete up to highest
                match self.registry.min_highest_tracked_segment() {
                    Some(highest) => {
                        // All segments up through `highest` are complete.
                        // Delete segments up to and including it.
                        highest.next()
                    }
                    None => match self.replay_keep_from() {
                        Some(floor) if self.registry.subscriber_count() == 0 => floor,
                        _ => return Ok(0),
                    },
                }
            }
        };
        let delete_boundary = self
            .replay_keep_from()
            .map_or(delete_boundary, |floor| delete_boundary.min(floor));

        // Delete segment files before the boundary
        let mut deleted = 0;
        for seq in self.segment_store.segments_before(delete_boundary) {
            match self.segment_store.delete_segment(seq) {
                Ok(None) if self.segment_store.replay.is_some() => {} // still charged
                Ok(_) => deleted += 1,
                Err(e) => {
                    otel_warn!("quiver.segment.drop", segment = seq.raw(), error = %e, error_type = "io", reason = "completed")
                }
            }
        }

        // Clean up registry internal state for deleted segments
        self.registry.cleanup_segments_before(delete_boundary);

        Ok(deleted)
    }

    /// Force-drops the oldest pending segments that have no active readers.
    ///
    /// This is used by the `DropOldest` retention policy to reclaim disk space
    /// when at capacity. Unlike `cleanup_completed_segments`, this will drop
    /// segments that haven't been fully consumed by all subscribers, as long
    /// as no subscriber is currently reading from them (has claimed bundles).
    ///
    /// # Warning
    ///
    /// This causes data loss for subscribers that haven't consumed these segments.
    /// Subscribers will see a gap in their segment sequence but can continue
    /// processing from the next available segment.
    ///
    /// The replay bookmark, if present, takes precedence over this policy.
    /// Returns the number of segments force-dropped.
    pub fn force_drop_oldest_pending_segments(&self) -> usize {
        let (to_drop, unresolved_by_segment) = self
            .registry
            .force_drop_oldest_pending_segments_with_unresolved();

        if to_drop.is_empty() {
            return 0;
        }

        let mut deleted = 0;
        let mut bundles_dropped: u64 = 0;
        let mut items_dropped: u64 = 0;
        let mut bytes_dropped = Some(0u64);
        let mut reclaimed_segments = 0u64;
        let mut reclaimed_bytes = 0u64;
        for seq in &to_drop {
            let unresolved = unresolved_by_segment
                .get(seq)
                .expect("the selected segment has an unresolved set");
            bundles_dropped += unresolved.len() as u64;

            if !unresolved.is_empty() {
                match (
                    self.segment_store.retention_drop_counts(*seq),
                    self.segment_store.bundle_metadata(*seq),
                ) {
                    (Ok((_, exact_items, _)), Ok(metadata)) => {
                        let mut selected_bytes = Some(0u64);
                        let mut map = self.dropped_items_by_shape.write();
                        for &bundle_index in unresolved {
                            let Some(bundle) = metadata.get(bundle_index.raw() as usize) else {
                                selected_bytes = None;
                                otel_warn!(
                                    "quiver.segment.drop_metadata_missing_bundle",
                                    segment = seq.raw(),
                                    bundle = bundle_index.raw(),
                                    error_type = "invalid_data",
                                    reason = "force_drop"
                                );
                                continue;
                            };
                            if exact_items.is_some() {
                                items_dropped += bundle.item_count;
                                let mut key = bundle.slot_ids.clone();
                                key.sort_unstable();
                                *map.entry(key).or_insert(0) += bundle.item_count;
                            }
                            selected_bytes = selected_bytes.and_then(|total| {
                                bundle.byte_count.and_then(|count| total.checked_add(count))
                            });
                        }
                        if let Some(bytes) = selected_bytes {
                            bytes_dropped =
                                bytes_dropped.and_then(|total| total.checked_add(bytes));
                        } else {
                            bytes_dropped = None;
                        }
                    }
                    (_, Err(e)) => {
                        bytes_dropped = None;
                        otel_warn!(
                            "quiver.segment.drop_metadata_failed",
                            segment = seq.raw(),
                            error = %e,
                            error_type = "io",
                            reason = "force_drop"
                        );
                    }
                    (Err(_), Ok(_)) => {
                        bytes_dropped = None;
                    }
                }
            }

            let deletion = self
                .segment_store
                .delete_segment(*seq)
                .expect("physical deletion failures are deferred");
            if let Some(file_size) = deletion {
                reclaimed_segments += 1;
                reclaimed_bytes = reclaimed_bytes.saturating_add(file_size);
            } else {
                let _ = self
                    .pending_reclaimed
                    .lock()
                    .insert(*seq, ReclamationReason::DropOldest);
            }
            otel_info!(
                "quiver.segment.drop",
                segment = seq.raw(),
                reason = "force_drop",
            );
            deleted += 1;
        }

        // Update the force-dropped counters
        let _ = self
            .force_dropped_segments
            .fetch_add(reclaimed_segments, Ordering::Relaxed);
        let _ = self
            .force_dropped_bundles
            .fetch_add(bundles_dropped, Ordering::Relaxed);
        let _ = self
            .force_dropped_items
            .fetch_add(items_dropped, Ordering::Relaxed);
        if let Some(bytes_dropped) = bytes_dropped {
            let _ = self
                .force_dropped_bytes
                .fetch_add(bytes_dropped, Ordering::Relaxed);
        }
        let _ = self
            .force_reclaimed_bytes
            .fetch_add(reclaimed_bytes, Ordering::Relaxed);

        // Clean up registry internal state
        if let Some(&max_dropped) = to_drop.iter().max() {
            self.registry.cleanup_segments_before(max_dropped.next());
        }

        deleted
    }

    /// Deletes segments that have exceeded the configured maximum age.
    ///
    /// This implements time-based retention: unprotected segments older than
    /// [`RetentionConfig::max_age`] are deleted regardless of whether
    /// subscribers have consumed them.
    ///
    /// Returns the number of segments deleted due to age expiration.
    ///
    /// # Errors
    ///
    /// Returns an error if segment deletion fails.
    ///
    /// [`RetentionConfig::max_age`]: crate::config::RetentionConfig::max_age
    pub fn cleanup_expired_segments(&self) -> std::result::Result<usize, SubscriberError> {
        let Some(max_age) = self.config.retention.max_age else {
            // max_age not configured, nothing to expire
            return Ok(0);
        };
        let expired_segments = self.segment_store.segments_older_than(max_age);

        if expired_segments.is_empty() {
            return Ok(0);
        }

        // Snapshot logical loss while force-completing the segments, before
        // deleting the physical files. The union prevents multiple subscribers
        // from charging the same stored bundle more than once.
        let unresolved_by_segment = self
            .registry
            .force_complete_segments_with_unresolved(&expired_segments);

        let mut deleted = 0;
        let mut bundles_expired: u64 = 0;
        let mut items_expired: u64 = 0;
        let mut bytes_expired = Some(0u64);
        let mut reclaimed_segments = 0u64;
        let mut reclaimed_bytes: u64 = 0;
        for seq in &expired_segments {
            let unresolved = unresolved_by_segment
                .as_ref()
                .and_then(|by_segment| by_segment.get(seq));
            let drop_counts = self.segment_store.retention_drop_counts(*seq);

            if let Ok((stored_bundles, exact_items, exact_bytes)) = drop_counts {
                bundles_expired +=
                    unresolved.map_or(stored_bundles as u64, |indices| indices.len() as u64);

                if unresolved.is_none() {
                    items_expired += exact_items.unwrap_or(0);
                    bytes_expired = bytes_expired
                        .and_then(|total| exact_bytes.and_then(|bytes| total.checked_add(bytes)));
                }

                let needs_metadata = unresolved.is_some_and(|indices| !indices.is_empty())
                    || (unresolved.is_none() && exact_items.is_some());
                if needs_metadata {
                    let metadata = self.segment_store.bundle_metadata(*seq);
                    match (unresolved, metadata) {
                        (Some(indices), Ok(metadata)) => {
                            let mut selected_bytes = Some(0u64);
                            let mut map = self.expired_items_by_shape.write();
                            for &bundle_index in indices {
                                let Some(bundle) = metadata.get(bundle_index.raw() as usize) else {
                                    selected_bytes = None;
                                    otel_warn!(
                                        "quiver.segment.drop_metadata_missing_bundle",
                                        segment = seq.raw(),
                                        bundle = bundle_index.raw(),
                                        error_type = "invalid_data",
                                        reason = "expired"
                                    );
                                    continue;
                                };
                                if exact_items.is_some() {
                                    items_expired += bundle.item_count;
                                    let mut key = bundle.slot_ids.clone();
                                    key.sort_unstable();
                                    *map.entry(key).or_insert(0) += bundle.item_count;
                                }
                                selected_bytes = selected_bytes.and_then(|total| {
                                    bundle.byte_count.and_then(|count| total.checked_add(count))
                                });
                            }
                            if let Some(bytes) = selected_bytes {
                                bytes_expired =
                                    bytes_expired.and_then(|total| total.checked_add(bytes));
                            } else {
                                bytes_expired = None;
                            }
                        }
                        (None, Ok(metadata)) => {
                            let mut map = self.expired_items_by_shape.write();
                            for bundle in metadata {
                                let mut key = bundle.slot_ids;
                                key.sort_unstable();
                                *map.entry(key).or_insert(0) += bundle.item_count;
                            }
                        }
                        (_, Err(e)) => {
                            if unresolved.is_some_and(|indices| !indices.is_empty()) {
                                bytes_expired = None;
                            }
                            otel_warn!(
                                "quiver.segment.drop_metadata_failed",
                                segment = seq.raw(),
                                error = %e,
                                error_type = "io",
                                reason = "expired"
                            );
                        }
                    }
                } else if unresolved.is_none_or(|indices| !indices.is_empty()) {
                    bytes_expired = None;
                }
            }

            let deletion = self
                .segment_store
                .delete_segment(*seq)
                .expect("physical deletion failures are deferred");
            if let Some(file_size) = deletion {
                reclaimed_segments += 1;
                reclaimed_bytes = reclaimed_bytes.saturating_add(file_size);
            } else {
                let _ = self
                    .pending_reclaimed
                    .lock()
                    .insert(*seq, ReclamationReason::Expired);
            }
            otel_info!(
                "quiver.segment.drop",
                segment = seq.raw(),
                max_age_secs = max_age.as_secs(),
                reason = "expired",
            );
            deleted += 1;
        }

        // Clean up registry internal state for deleted segments
        if let Some(&max_deleted) = expired_segments.iter().max() {
            self.registry.cleanup_segments_before(max_deleted.next());
        }

        // Track expired segments, bundles, and items in the dedicated counters.
        let _ = self
            .expired_segments
            .fetch_add(reclaimed_segments, Ordering::Relaxed);
        if bundles_expired > 0 {
            let _ = self
                .expired_bundles
                .fetch_add(bundles_expired, Ordering::Relaxed);
        }
        if items_expired > 0 {
            let _ = self
                .expired_items
                .fetch_add(items_expired, Ordering::Relaxed);
        }
        if let Some(bytes_expired) = bytes_expired.filter(|bytes| *bytes > 0) {
            let _ = self
                .expired_bytes
                .fetch_add(bytes_expired, Ordering::Relaxed);
        }
        if reclaimed_bytes > 0 {
            let _ = self
                .expired_reclaimed_bytes
                .fetch_add(reclaimed_bytes, Ordering::Relaxed);
        }

        Ok(deleted)
    }

    /// Flushes dirty subscriber progress to disk.
    ///
    /// Returns the number of subscribers whose progress was flushed.
    ///
    /// # Errors
    ///
    /// Returns an error if any progress file cannot be written.
    pub async fn flush_progress(&self) -> std::result::Result<usize, SubscriberError> {
        self.registry.flush_progress().await
    }

    /// Performs combined maintenance: flushes progress and cleans up segments.
    ///
    /// This is the recommended periodic maintenance call. It:
    /// 1. Flushes dirty subscriber progress to disk
    /// 2. Deletes fully-processed segment files
    /// 3. Deletes segments that have exceeded max_age retention
    /// 4. Retries deletion of segments that were previously deferred (e.g., Windows sharing violations)
    ///
    /// # Errors
    ///
    /// Returns an error if either operation fails.
    pub async fn maintain(&self) -> std::result::Result<MaintenanceStats, SubscriberError> {
        let flushed = self.flush_progress().await?;
        let deleted = self.delete_completed_prefix()?;
        let expired = self.cleanup_expired_segments()?;
        let pending_deletes_cleared = self.retry_pending_deletes();

        if flushed > 0 || deleted > 0 || expired > 0 || pending_deletes_cleared > 0 {
            otel_debug!(
                "quiver.engine.tick",
                flushed,
                deleted,
                expired,
                pending_deletes_cleared,
            );
        }

        Ok(MaintenanceStats {
            flushed,
            deleted,
            expired,
            pending_deletes_cleared,
        })
    }

    fn retry_pending_deletes(&self) -> usize {
        let pending_results = self.segment_store.retry_pending_deletes_with_results();
        let pending_deletes_cleared = pending_results.cleared();
        if pending_deletes_cleared > 0 {
            let mut pending_reclaimed = self.pending_reclaimed.lock();
            for (seq, bytes) in pending_results.removed {
                match pending_reclaimed.remove(&seq) {
                    Some(ReclamationReason::DropOldest) => {
                        let _ = self.force_dropped_segments.fetch_add(1, Ordering::Relaxed);
                        let _ = self
                            .force_reclaimed_bytes
                            .fetch_add(bytes, Ordering::Relaxed);
                    }
                    Some(ReclamationReason::Expired) => {
                        let _ = self.expired_segments.fetch_add(1, Ordering::Relaxed);
                        let _ = self
                            .expired_reclaimed_bytes
                            .fetch_add(bytes, Ordering::Relaxed);
                    }
                    None => {}
                }
            }
            for seq in pending_results.abandoned {
                let _ = pending_reclaimed.remove(&seq);
            }
        }

        pending_deletes_cleared
    }

    // -------------------------------------------------------------------------
    // Accessors
    // -------------------------------------------------------------------------

    /// Returns a reference to the underlying segment store.
    ///
    /// This is useful for advanced use cases like custom segment queries.
    #[must_use]
    pub const fn segment_store(&self) -> &Arc<SegmentStore> {
        &self.segment_store
    }

    /// Returns a reference to the underlying subscriber registry.
    ///
    /// This is useful for advanced use cases like custom subscriber management.
    #[must_use]
    pub const fn registry(&self) -> &Arc<SubscriberRegistry<SegmentStore>> {
        &self.registry
    }

    /// Returns the path for a segment file with the given sequence number.
    fn segment_path(&self, seq: SegmentSeq) -> PathBuf {
        segment_dir(&self.config).join(seq.filename())
    }

    /// Subtracts `offset` from the open segment's `opened_at` timestamp,
    /// making it appear older for time-based finalization tests.
    #[cfg(test)]
    pub(crate) fn test_backdate_open_segment(&self, offset: Duration) {
        self.open_segment.lock().test_backdate_opened_at(offset);
    }
}

fn recover_bundle_counts(
    bundle: &mut ReplayBundle,
    sequence: u64,
    items: Option<&WalItemCounter>,
    bytes: Option<&WalByteCounter>,
) {
    if let Some(counter) = items {
        match counter(bundle) {
            Some(count) => bundle.set_item_count(count),
            None => otel_warn!(
                "quiver.wal.replay.accounting",
                sequence,
                slot_count = bundle.descriptor().slots.len(),
                reason = "item_count_unavailable",
                message = "replaying WAL entry without an item count; future segment loss accounting may be incomplete"
            ),
        }
    }
    if let Some(counter) = bytes {
        match counter(bundle) {
            Some(count) => bundle.set_byte_count(count),
            None => otel_warn!(
                "quiver.wal.replay.accounting",
                sequence,
                slot_count = bundle.descriptor().slots.len(),
                reason = "byte_count_unavailable",
                message = "replaying WAL entry without a byte count; future segment loss accounting may be incomplete"
            ),
        }
    }
}

fn segment_dir(config: &QuiverConfig) -> PathBuf {
    config.data_dir.join("segments")
}

async fn initialize_wal_writer(
    config: &QuiverConfig,
    budget: &Arc<crate::budget::DiskBudget>,
    set_permissions_supported: bool,
    owner: Option<Arc<ReplayBookmark>>,
) -> Result<WalWriter> {
    use crate::wal::FlushPolicy;

    let wal_path = wal_path(config);
    let flush_policy = if config.wal.flush_interval.is_zero() {
        FlushPolicy::Immediate
    } else {
        FlushPolicy::EveryDuration(config.wal.flush_interval)
    };
    let mut options = WalWriterOptions::new(wal_path, segment_cfg_hash(config), flush_policy)
        .with_max_wal_size(config.wal.max_size_bytes.get())
        .with_max_rotated_files(config.wal.max_rotated_files as usize)
        .with_rotation_target(config.wal.rotation_target_bytes.get())
        .with_budget(budget.clone())
        .with_enforce_file_readonly(set_permissions_supported);
    options.replay = owner.as_ref().and_then(|b| b.wal_coverage());
    options.owner = owner;
    Ok(WalWriter::open(options).await?)
}

fn wal_path(config: &QuiverConfig) -> PathBuf {
    config.data_dir.join("wal").join("quiver.wal")
}

/// Prefix for the temporary probe file created by [`probe_set_permissions_support`].
const PERMS_PROBE_PREFIX: &str = ".quiver_perms_probe.";

/// Probes whether the filesystem at `dir` supports `chmod`/`set_permissions`.
///
/// Creates a temporary probe file with a unique name (using PID and timestamp),
/// attempts to change its permissions, and returns `true` if the operation
/// succeeds. This detects filesystems (e.g., Azure Files SMB/CIFS mounts,
/// certain Kubernetes volumeMounts) that return `EPERM` on permission changes.
///
/// The probe file is always cleaned up, regardless of outcome. The randomized
/// name avoids conflicts if a previous probe file was not properly deleted.
fn probe_set_permissions_support(dir: &Path) -> bool {
    let probe_name = format!(
        "{}{}.{}",
        PERMS_PROBE_PREFIX,
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or(Duration::ZERO)
            .as_nanos(),
    );
    let probe_path = dir.join(&probe_name);

    // Create a temporary probe file. If this fails (disk full, quota exceeded,
    // directory missing, etc.) we cannot probe permissions at all. Treat this as
    // a setup error rather than evidence that permissions are unsupported --
    // default to `true` so we don't silently disable readonly enforcement.
    let file_created = match fs::File::create(&probe_path) {
        Ok(_file) => true,
        Err(e) => {
            otel_warn!(
                "quiver.engine.init",
                error = %e,
                path = %dir.display(),
                reason = "permissions_probe_create_failed",
                message = "could not create probe file to test permission support; \
                    assuming permissions are supported",
            );
            return true;
        }
    };
    debug_assert!(file_created);

    // Attempt to set permissions and verify they took effect.
    let result = (|| -> std::io::Result<()> {
        // Some filesystems (e.g., FAT32/vfat) silently accept chmod but
        // don't actually change the permission bits. We must read back
        // and compare to detect this.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let target_mode = 0o440;
            let permissions = fs::Permissions::from_mode(target_mode);
            fs::set_permissions(&probe_path, permissions)?;

            // Read back and verify the mode actually changed
            let actual_mode = fs::metadata(&probe_path)?.permissions().mode() & 0o777;
            if actual_mode != target_mode {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    format!(
                        "chmod succeeded but permissions were not applied \
                         (requested {target_mode:#o}, got {actual_mode:#o}); \
                         filesystem likely does not support permission changes"
                    ),
                ));
            }
        }

        #[cfg(not(unix))]
        {
            let mut permissions = fs::metadata(&probe_path)?.permissions();
            permissions.set_readonly(true);
            fs::set_permissions(&probe_path, permissions)?;

            // Read back and verify readonly actually took effect
            if !fs::metadata(&probe_path)?.permissions().readonly() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "set_readonly succeeded but file is still writable; \
                     filesystem likely does not support permission changes",
                ));
            }
        }

        Ok(())
    })();

    // Always clean up the probe file
    let _ = fs::remove_file(&probe_path);

    match result {
        Ok(()) => {
            otel_debug!(
                "quiver.engine.init",
                path = %dir.display(),
                set_permissions_supported = true,
            );
            true
        }
        Err(e) => {
            otel_warn!(
                "quiver.engine.init",
                error = %e,
                path = %dir.display(),
                reason = "set_permissions_unsupported",
                message = "filesystem does not support permission changes; \
                    immutability enforcement via read-only file permissions \
                    will be skipped for segment and WAL files",
            );
            false
        }
    }
}

const fn segment_cfg_hash(_config: &QuiverConfig) -> [u8; 16] {
    // Placeholder: the segment_cfg_hash should be derived from adapter-owned
    // layout contracts (slot id -> payload mappings, per-slot ordering, checksum
    // policy toggles) once available. Operational knobs like segment.target_size,
    // flush cadence, or retention caps are intentionally excluded so that tuning
    // never invalidates an otherwise healthy WAL.
    //
    // For now we return a fixed placeholder until adapter metadata is implemented.
    //
    // Future implementation might look like:
    // ```
    // let mut hasher = Hasher::new();
    // hasher.update(&adapter.slot_layout_fingerprint());
    // hasher.update(&adapter.checksum_policy().to_le_bytes());
    // // ... other adapter-specific layout settings
    // let digest = hasher.finalize();
    // let mut hash = [0u8; 16];
    // hash.copy_from_slice(&digest.as_bytes()[..16]);
    // hash
    // ```
    *b"QUIVER_SEGCFG\0\0\0"
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::budget::DiskBudget;
    use crate::config::{RetentionConfig, RetentionPolicy, SegmentConfig, WalConfig};
    use crate::record_bundle::{
        BundleDescriptor, PayloadRef, RecordBundle, SlotDescriptor, SlotId,
    };
    use crate::segment_store::SegmentReadMode;
    use crate::subscriber::SubscriberId;
    use crate::wal::{CURSOR_SIDECAR_FILENAME, WalReader};
    use arrow_array::builder::Int64Builder;
    use arrow_schema::{DataType, Field, Schema};
    use std::num::NonZeroU64;
    use std::sync::Arc;
    use tempfile::tempdir;

    struct DummyBundle {
        descriptor: BundleDescriptor,
        batch: arrow_array::RecordBatch,
        byte_count: Option<u64>,
    }

    impl DummyBundle {
        fn new() -> Self {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int64,
                false,
            )]));
            Self {
                descriptor: BundleDescriptor::new(vec![SlotDescriptor::new(
                    SlotId::new(0),
                    "Logs",
                )]),
                batch: arrow_array::RecordBatch::new_empty(schema),
                byte_count: None,
            }
        }

        /// Creates a bundle with the specified number of rows.
        fn with_rows(num_rows: usize) -> Self {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int64,
                false,
            )]));

            let mut builder = Int64Builder::new();
            for i in 0..num_rows {
                builder.append_value(i as i64);
            }
            let array = builder.finish();

            let batch =
                arrow_array::RecordBatch::try_new(schema.clone(), vec![Arc::new(array)]).unwrap();

            Self {
                descriptor: BundleDescriptor::new(vec![SlotDescriptor::new(
                    SlotId::new(0),
                    "Logs",
                )]),
                batch,
                byte_count: None,
            }
        }

        fn with_byte_count(mut self, byte_count: u64) -> Self {
            self.byte_count = Some(byte_count);
            self
        }
    }

    impl RecordBundle for DummyBundle {
        fn descriptor(&self) -> &BundleDescriptor {
            &self.descriptor
        }

        fn ingestion_time(&self) -> SystemTime {
            SystemTime::now()
        }

        fn payload(&self, slot: SlotId) -> Option<PayloadRef<'_>> {
            if slot == SlotId::new(0) {
                Some(PayloadRef {
                    schema_fingerprint: [0; 32],
                    batch: &self.batch,
                })
            } else {
                None
            }
        }

        fn item_count(&self) -> u64 {
            self.batch.num_rows() as u64
        }

        fn byte_count(&self) -> Option<u64> {
            self.byte_count
        }
    }

    /// A bundle wrapper that returns a fixed ingestion time instead of `now()`.
    /// Used to test time-dependent behavior like max_age filtering during WAL replay.
    struct TimestampedBundle {
        inner: DummyBundle,
        ingestion_time: SystemTime,
    }

    impl TimestampedBundle {
        fn with_rows_and_time(num_rows: usize, ingestion_time: SystemTime) -> Self {
            Self {
                inner: DummyBundle::with_rows(num_rows),
                ingestion_time,
            }
        }
    }

    impl RecordBundle for TimestampedBundle {
        fn descriptor(&self) -> &BundleDescriptor {
            self.inner.descriptor()
        }

        fn ingestion_time(&self) -> SystemTime {
            self.ingestion_time
        }

        fn payload(&self, slot: SlotId) -> Option<PayloadRef<'_>> {
            self.inner.payload(slot)
        }

        fn item_count(&self) -> u64 {
            self.inner.item_count()
        }
    }

    /// Creates a large test budget (1 GB) for tests that don't specifically test budget limits.
    fn test_budget() -> Arc<DiskBudget> {
        Arc::new(DiskBudget::unlimited())
    }

    async fn flush_wal_for_replay(engine: &QuiverEngine) {
        engine
            .wal_writer()
            .expect("WAL fixture")
            .lock()
            .await
            .flush()
            .await
            .expect("flush WAL");
    }

    /// Backdates all `.qseg` files in the given data directory's `segments/`
    /// subdirectory by setting their mtime to `now - offset`.
    /// Used to make segment files appear older for startup-scan tests.
    fn backdate_segment_files(data_dir: &Path, offset: Duration) {
        use std::fs::FileTimes;

        let seg_dir = data_dir.join("segments");
        let old_time = SystemTime::now()
            .checked_sub(offset)
            .unwrap_or(SystemTime::UNIX_EPOCH);
        let times = FileTimes::new().set_modified(old_time);

        for entry in fs::read_dir(&seg_dir).expect("read segment dir") {
            let entry = entry.expect("dir entry");
            let path = entry.path();
            if path.extension().is_some_and(|ext| ext == "qseg") {
                // Segment files may be read-only: temporarily make writable
                let meta = fs::metadata(&path).expect("metadata");
                let original_perms = meta.permissions();
                if original_perms.readonly() {
                    let mut perms = original_perms.clone();
                    #[allow(clippy::permissions_set_readonly_false)]
                    perms.set_readonly(false);
                    fs::set_permissions(&path, perms).expect("make writable");
                }

                let f = fs::File::options()
                    .write(true)
                    .open(&path)
                    .expect("open segment file for time update");
                f.set_times(times).expect("set file times");
                drop(f);

                // Restore original permissions
                if original_perms.readonly() {
                    fs::set_permissions(&path, original_perms).expect("restore readonly");
                }
            }
        }
    }

    /// Small WAL config for budget-constrained tests.
    ///
    /// Uses a small but functional max_size_bytes so that
    /// `cap >= wal_max + segment_size` is satisfiable with modest budget caps
    /// while still being large enough for actual WAL entries.
    fn small_wal_config() -> WalConfig {
        WalConfig {
            max_size_bytes: NonZeroU64::new(32 * 1024).expect("non-zero"), // 32 KB
            max_rotated_files: 2,
            rotation_target_bytes: NonZeroU64::new(16 * 1024).expect("non-zero"), // 16 KB
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn ingest_succeeds_and_records_metrics() {
        let temp_dir = tempdir().expect("tempdir");
        let config = QuiverConfig::default().with_data_dir(temp_dir.path());
        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("config valid");
        let bundle = DummyBundle::new();

        // Ingest should now succeed
        engine.ingest(&bundle).await.expect("ingest succeeds");
        assert_eq!(engine.metrics().ingest_attempts(), 1);
    }

    #[tokio::test]
    async fn config_returns_engine_configuration() {
        let temp_dir = tempdir().expect("tempdir");
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .build()
            .expect("builder should produce valid config");
        let engine = QuiverEngine::open(config.clone(), test_budget())
            .await
            .expect("config valid");

        assert_eq!(engine.config(), &config);
    }

    #[tokio::test]
    async fn ingest_appends_to_wal() {
        let temp_dir = tempdir().expect("tempdir");
        let config = QuiverConfig::default().with_data_dir(temp_dir.path());
        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("config valid");
        let bundle = DummyBundle::new();

        engine.ingest(&bundle).await.expect("ingest succeeds");

        engine.shutdown().await.expect("shutdown succeeds");

        let wal_path = temp_dir.path().join("wal").join("quiver.wal");
        let mut reader = WalReader::open(&wal_path).expect("wal opens");
        let mut iter = reader.iter_from(0).expect("iterator");
        let entry = iter.next().expect("entry exists").expect("entry decodes");

        assert_eq!(entry.sequence, 0);
        assert_eq!(entry.slots.len(), 1);
        assert_eq!(entry.slot_bitmap.count_ones(), 1);
    }

    /// Test that DurabilityMode::SegmentOnly skips WAL writes.
    ///
    /// This test verifies:
    /// 1. Ingest succeeds with SegmentOnly mode
    /// 2. WAL file is not written to (or contains no entries)
    /// 3. Segments are still created normally
    #[tokio::test]
    async fn ingest_segment_only_mode_skips_wal() {
        use crate::config::DurabilityMode;
        use crate::segment::SegmentReader;

        let temp_dir = tempdir().expect("tempdir");

        // Small segment to trigger finalization
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(100).unwrap(),
            ..Default::default()
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(segment_config)
            .durability(DurabilityMode::SegmentOnly)
            .build()
            .expect("config valid");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine created");

        // Ingest a bundle
        let bundle = DummyBundle::with_rows(10);
        engine.ingest(&bundle).await.expect("ingest succeeds");

        // Verify metrics
        assert_eq!(engine.metrics().ingest_attempts(), 1);

        engine.shutdown().await.expect("shutdown");

        // === Verify segment file was created ===
        let segment_dir = temp_dir.path().join("segments");
        let segment_files: Vec<_> = fs::read_dir(&segment_dir)
            .expect("read segment dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "qseg"))
            .collect();

        assert_eq!(segment_files.len(), 1, "expected one segment file");

        // Verify segment contents
        let segment_path = segment_files[0].path();
        let reader = SegmentReader::open(&segment_path).expect("open segment");
        assert_eq!(reader.bundle_count(), 1);

        let manifest = reader.manifest();
        let reconstructed = reader.read_bundle(&manifest[0]).expect("read bundle");
        let payload = reconstructed
            .payload(SlotId::new(0))
            .expect("slot 0 exists");
        assert_eq!(payload.num_rows(), 10);

        // === Verify WAL contains no entries ===
        let wal_path = temp_dir.path().join("wal").join("quiver.wal");
        let mut wal_reader = WalReader::open(&wal_path).expect("open WAL");
        let mut iter = wal_reader.iter_from(0).expect("iterator");

        // WAL should have no entries when using SegmentOnly mode
        assert!(
            iter.next().is_none(),
            "WAL should have no entries in SegmentOnly mode"
        );
    }

    #[tokio::test]
    async fn ingest_finalizes_segment_when_threshold_exceeded() {
        let temp_dir = tempdir().expect("tempdir");

        // Use a tiny segment size to trigger finalization
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(100).unwrap(), // Very small
            ..Default::default()
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(segment_config)
            .build()
            .expect("config valid");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine created");

        // Ingest enough data to exceed the threshold
        // With 100 byte threshold and ~100 bytes per row estimate,
        // a few rows should trigger finalization
        let bundle = DummyBundle::with_rows(10);
        engine.ingest(&bundle).await.expect("ingest succeeds");

        engine.shutdown().await.expect("shutdown");

        // Check that a segment file was created
        let segment_dir = temp_dir.path().join("segments");
        let entries: Vec<_> = fs::read_dir(&segment_dir)
            .expect("read segment dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "qseg"))
            .collect();

        assert_eq!(entries.len(), 1, "expected one segment file");
    }

    #[test]
    fn dummy_bundle_payload_handles_missing_slot() {
        let bundle = DummyBundle::new();
        assert!(bundle.payload(SlotId::new(10)).is_none());
    }

    /// End-to-end test validating the full ingest -> segment -> WAL cursor flow.
    ///
    /// This test verifies:
    /// 1. Bundles are appended to the WAL
    /// 2. Segment file is created when threshold is exceeded
    /// 3. Segment file contains the expected data
    /// 4. WAL cursor is advanced after segment finalization
    #[tokio::test]
    async fn e2e_ingest_creates_segment_and_advances_wal_cursor() {
        use crate::segment::SegmentReader;
        use crate::wal::CursorSidecar;

        let temp_dir = tempdir().expect("tempdir");

        // Use a tiny segment size to trigger finalization
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(100).unwrap(),
            ..Default::default()
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(segment_config)
            .build()
            .expect("config valid");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine created");

        // Ingest a bundle with enough data to trigger finalization
        let bundle = DummyBundle::with_rows(10);
        engine.ingest(&bundle).await.expect("ingest succeeds");

        // Shutdown engine to ensure all writes are flushed
        engine.shutdown().await.expect("shutdown");

        // === Verify segment file was created ===
        let segment_dir = temp_dir.path().join("segments");
        let segment_files: Vec<_> = fs::read_dir(&segment_dir)
            .expect("read segment dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "qseg"))
            .collect();
        assert_eq!(segment_files.len(), 1, "expected one segment file");

        // === Verify segment contents ===
        let segment_path = segment_files[0].path();
        let reader = SegmentReader::open(&segment_path).expect("open segment");

        // Should have 1 bundle in manifest
        assert_eq!(reader.bundle_count(), 1, "expected 1 bundle in segment");

        // Should have 1 stream (one slot type)
        assert_eq!(reader.stream_count(), 1, "expected 1 stream");

        // Read the bundle and verify it has the expected data
        let manifest = reader.manifest();
        let reconstructed = reader.read_bundle(&manifest[0]).expect("read bundle");
        assert_eq!(reconstructed.slot_count(), 1, "expected 1 slot");

        let payload = reconstructed
            .payload(SlotId::new(0))
            .expect("slot 0 exists");
        assert_eq!(payload.num_rows(), 10, "expected 10 rows in payload");

        // === Verify WAL cursor was advanced ===
        let sidecar_path = temp_dir.path().join("wal").join(CURSOR_SIDECAR_FILENAME);
        let sidecar = CursorSidecar::read_from_sync(&sidecar_path).expect("read sidecar");

        // The cursor should be > 0 (advanced past the header)
        assert!(
            sidecar.wal_position > 0,
            "cursor should be advanced after segment finalization"
        );

        // === Verify WAL contains the entry ===
        let wal_path = temp_dir.path().join("wal").join("quiver.wal");
        let mut wal_reader = WalReader::open(&wal_path).expect("open WAL");
        let mut iter = wal_reader.iter_from(0).expect("iterator");
        let entry = iter.next().expect("entry exists").expect("entry decodes");

        // The WAL entry should have sequence 0 and 1 slot
        assert_eq!(entry.sequence, 0);
        assert_eq!(entry.slots.len(), 1);

        // The cursor should point past this entry.
        // Both wal_position and next_offset are now in global coordinates.
        assert_eq!(
            sidecar.wal_position, entry.next_offset,
            "cursor should point past the finalized entry"
        );
    }

    /// Tests that the engine transparently handles WAL capacity by finalizing segments.
    ///
    /// This test verifies that when:
    /// 1. Segment size is larger than WAL max size
    /// 2. WAL fills up before segment finalization threshold is reached
    ///
    /// The engine will:
    /// 1. Detect the WAL is at capacity
    /// 2. Finalize the current segment to advance the WAL cursor and free space
    /// 3. Retry the WAL append transparently
    /// 4. Continue accepting ingestion without returning errors to the caller
    #[tokio::test]
    async fn ingest_handles_wal_capacity_transparently() {
        let temp_dir = tempdir().expect("tempdir");

        // Configure WAL to be smaller than segment target size.
        // WAL max: 8KB, Segment target: 32KB
        // This means WAL will fill up before segment size threshold is reached.
        let wal_config = WalConfig {
            max_size_bytes: NonZeroU64::new(8 * 1024).unwrap(),
            rotation_target_bytes: NonZeroU64::new(4 * 1024).unwrap(),
            max_rotated_files: 2,
            flush_interval: Duration::ZERO,
        };
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(32 * 1024).unwrap(),
            ..Default::default()
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .wal(wal_config)
            .segment(segment_config)
            .build()
            .expect("config valid");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine created");

        // Ingest many bundles - WAL will fill up multiple times
        // Each bundle is ~100-200 bytes, so we need enough to fill the 8KB WAL
        for i in 0..30 {
            let bundle = DummyBundle::with_rows(5);
            engine
                .ingest(&bundle)
                .await
                .unwrap_or_else(|e| panic!("ingest {} failed: {:?}", i, e));
        }

        // Verify we created multiple segments (WAL capacity forced early finalization)
        let segment_dir = temp_dir.path().join("segments");
        let segment_count = fs::read_dir(&segment_dir)
            .expect("read segment dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "qseg"))
            .count();

        // We should have multiple segments since WAL capacity forced finalization
        // before the segment size threshold was reached
        assert!(
            segment_count >= 2,
            "expected at least 2 segments due to WAL capacity (got {})",
            segment_count
        );

        // Verify all bundles were ingested
        assert_eq!(
            engine.metrics().ingest_attempts(),
            30,
            "all ingests should succeed"
        );
    }

    /// End-to-end test for ingesting many bundles that span multiple segments.
    ///
    /// This test verifies:
    /// 1. Multiple bundles accumulate correctly in the open segment
    /// 2. Multiple segment files are created as thresholds are exceeded
    /// 3. Each segment contains the expected bundles
    /// 4. WAL cursor advances correctly after each segment finalization
    /// 5. WAL entries match the total number of ingested bundles
    /// 6. All data can be reconstructed from segments + WAL replay
    #[tokio::test]
    async fn e2e_many_bundles_across_multiple_segments() {
        use crate::segment::SegmentReader;
        use crate::wal::CursorSidecar;

        let temp_dir = tempdir().expect("tempdir");

        // Use a small segment size so we get multiple segments
        // Each bundle with 5 rows is ~500 bytes, so 1KB threshold = ~2 bundles per segment
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(1024).unwrap(),
            ..Default::default()
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(segment_config)
            .build()
            .expect("config valid");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine created");

        // Ingest 10 bundles with varying row counts
        let bundle_row_counts = [5, 8, 3, 12, 7, 4, 9, 6, 11, 2];
        let total_rows: usize = bundle_row_counts.iter().sum();

        for &row_count in &bundle_row_counts {
            let bundle = DummyBundle::with_rows(row_count);
            engine.ingest(&bundle).await.expect("ingest succeeds");
        }

        // Verify metrics
        assert_eq!(
            engine.metrics().ingest_attempts(),
            bundle_row_counts.len() as u64
        );

        // Shutdown engine to flush all writes
        engine.shutdown().await.expect("shutdown");

        // === Verify multiple segment files were created ===
        let segment_dir = temp_dir.path().join("segments");
        let mut segment_files: Vec<_> = fs::read_dir(&segment_dir)
            .expect("read segment dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "qseg"))
            .map(|e| e.path())
            .collect();
        segment_files.sort(); // Sort by filename (sequence number)

        assert!(
            segment_files.len() >= 2,
            "expected at least 2 segment files, got {}",
            segment_files.len()
        );

        // === Count data in finalized segments ===
        let mut segment_rows = 0;
        let mut segment_bundles = 0;

        for segment_path in &segment_files {
            let reader = SegmentReader::open(segment_path).expect("open segment");

            for entry in reader.manifest() {
                let bundle = reader.read_bundle(entry).expect("read bundle");
                if let Some(payload) = bundle.payload(SlotId::new(0)) {
                    segment_rows += payload.num_rows();
                }
                segment_bundles += 1;
            }
        }

        // === Verify WAL contains all entries ===
        let wal_path = temp_dir.path().join("wal").join("quiver.wal");
        let mut wal_reader = WalReader::open(&wal_path).expect("open WAL");
        let iter = wal_reader.iter_from(0).expect("iterator");

        let mut wal_entry_count = 0;
        let mut wal_total_rows = 0;
        let mut last_entry_next_offset = 0;
        for result in iter {
            let entry = result.expect("entry decodes");
            assert_eq!(
                entry.sequence, wal_entry_count,
                "WAL sequence should be monotonic"
            );
            // Count rows in WAL entries
            for slot in &entry.slots {
                wal_total_rows += slot.row_count as usize;
            }
            last_entry_next_offset = entry.next_offset;
            wal_entry_count += 1;
        }

        assert_eq!(
            wal_entry_count,
            bundle_row_counts.len() as u64,
            "WAL should contain one entry per ingested bundle"
        );

        // WAL contains ALL data (it's the durability source)
        assert_eq!(
            wal_total_rows, total_rows,
            "WAL should contain all ingested rows"
        );

        // Segments contain only finalized data (some bundles may still be in open segment)
        assert!(
            segment_bundles <= bundle_row_counts.len(),
            "segment bundles ({}) should not exceed total bundles ({})",
            segment_bundles,
            bundle_row_counts.len()
        );
        assert!(
            segment_rows <= total_rows,
            "segment rows ({}) should not exceed total rows ({})",
            segment_rows,
            total_rows
        );

        // === Verify cursor is at or past the last finalized segment ===
        let sidecar_path = temp_dir.path().join("wal").join(CURSOR_SIDECAR_FILENAME);
        let sidecar = CursorSidecar::read_from_sync(&sidecar_path).expect("read sidecar");

        // Cursor should be > 0 (some segments were finalized)
        assert!(
            sidecar.wal_position > 0,
            "cursor should advance after segment finalization"
        );

        // If there's still an open segment (not finalized), cursor won't be at the very end.
        // It should be <= last_entry_next_offset
        assert!(
            sidecar.wal_position <= last_entry_next_offset,
            "cursor ({}) should not exceed last WAL entry ({})",
            sidecar.wal_position,
            last_entry_next_offset
        );

        // === Verify recovery: WAL entries after cursor can restore missing data ===
        // Count WAL entries after the cursor (these are in the open segment)
        let mut wal_reader2 = WalReader::open(&wal_path).expect("open WAL");
        let iter2 = wal_reader2
            .iter_from(sidecar.wal_position)
            .expect("iterator from cursor");

        let mut uncommitted_bundles = 0;
        let mut uncommitted_rows = 0;
        for result in iter2 {
            let entry = result.expect("entry decodes");
            for slot in &entry.slots {
                uncommitted_rows += slot.row_count as usize;
            }
            uncommitted_bundles += 1;
        }

        // Segments + uncommitted WAL entries should equal total
        assert_eq!(
            segment_bundles + uncommitted_bundles,
            bundle_row_counts.len(),
            "finalized bundles ({}) + uncommitted ({}) should equal total ({})",
            segment_bundles,
            uncommitted_bundles,
            bundle_row_counts.len()
        );
        assert_eq!(
            segment_rows + uncommitted_rows,
            total_rows,
            "finalized rows ({}) + uncommitted ({}) should equal total ({})",
            segment_rows,
            uncommitted_rows,
            total_rows
        );
    }

    /// Test that bundles with different schemas create separate streams.
    #[tokio::test]
    async fn e2e_bundles_with_different_schemas_create_separate_streams() {
        use crate::segment::SegmentReader;

        let temp_dir = tempdir().expect("tempdir");

        // Small segment size to trigger finalization
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(500).unwrap(),
            ..Default::default()
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(segment_config)
            .build()
            .expect("config valid");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine created");

        // Create bundles with different fingerprints (simulating schema evolution)
        let bundle1 = DummyBundleWithFingerprint::new([0x11; 32], 5);
        let bundle2 = DummyBundleWithFingerprint::new([0x22; 32], 5);
        let bundle3 = DummyBundleWithFingerprint::new([0x11; 32], 5); // Same as bundle1

        engine.ingest(&bundle1).await.expect("ingest bundle1");
        engine.ingest(&bundle2).await.expect("ingest bundle2");
        engine.ingest(&bundle3).await.expect("ingest bundle3");

        engine.shutdown().await.expect("shutdown");

        // Find the segment file(s)
        let segment_dir = temp_dir.path().join("segments");
        let segment_files: Vec<_> = fs::read_dir(&segment_dir)
            .expect("read segment dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "qseg"))
            .map(|e| e.path())
            .collect();

        assert!(!segment_files.is_empty(), "expected at least one segment");

        // Count total streams across all segments
        let mut total_streams = 0;
        let mut total_bundles = 0;
        for path in &segment_files {
            let reader = SegmentReader::open(path).expect("open segment");
            total_streams += reader.stream_count();
            total_bundles += reader.bundle_count();
        }

        // Should have 2 distinct streams (fingerprint 0x11 and 0x22)
        // But bundles might be split across segments, so check total bundles
        assert_eq!(total_bundles, 3, "expected 3 bundles total");

        // Streams should reflect the two distinct fingerprints
        // (actual count depends on how bundles landed in segments)
        assert!(
            total_streams >= 1,
            "expected at least 1 stream, got {}",
            total_streams
        );
    }

    /// Helper struct for testing bundles with custom fingerprints.
    struct DummyBundleWithFingerprint {
        descriptor: BundleDescriptor,
        batch: arrow_array::RecordBatch,
        fingerprint: [u8; 32],
    }

    impl DummyBundleWithFingerprint {
        fn new(fingerprint: [u8; 32], num_rows: usize) -> Self {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int64,
                false,
            )]));

            let mut builder = Int64Builder::new();
            for i in 0..num_rows {
                builder.append_value(i as i64);
            }
            let array = builder.finish();

            let batch =
                arrow_array::RecordBatch::try_new(schema.clone(), vec![Arc::new(array)]).unwrap();

            Self {
                descriptor: BundleDescriptor::new(vec![SlotDescriptor::new(
                    SlotId::new(0),
                    "Logs",
                )]),
                batch,
                fingerprint,
            }
        }
    }

    impl RecordBundle for DummyBundleWithFingerprint {
        fn descriptor(&self) -> &BundleDescriptor {
            &self.descriptor
        }

        fn ingestion_time(&self) -> SystemTime {
            SystemTime::now()
        }

        fn payload(&self, slot: SlotId) -> Option<PayloadRef<'_>> {
            if slot == SlotId::new(0) {
                Some(PayloadRef {
                    schema_fingerprint: self.fingerprint,
                    batch: &self.batch,
                })
            } else {
                None
            }
        }
    }

    /// Stress test: ingest thousands of bundles creating many segments.
    ///
    /// This test exercises:
    /// - High volume ingestion (1000+ bundles)
    /// - Many segment file creations (50+ segments)
    /// - Large total row counts (100K+ rows)
    /// - WAL rotation and cursor advancement
    /// - Data integrity across all segments
    ///
    /// Run manually with: `cargo test stress_high_volume_ingestion -- --ignored`
    #[tokio::test]
    #[ignore]
    async fn stress_high_volume_ingestion() {
        use crate::config::WalConfig;
        use crate::segment::SegmentReader;
        use crate::wal::CursorSidecar;
        use std::time::Instant;

        let temp_dir = tempdir().expect("tempdir");

        // Configure for stress testing:
        // - Small segments (8KB) to create many segment files
        // - Small WAL rotation (64KB) to exercise rotation
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(8 * 1024).unwrap(), // 8KB segments
            ..Default::default()
        };
        let wal_config = WalConfig {
            rotation_target_bytes: NonZeroU64::new(64 * 1024).unwrap(), // 64KB rotation
            max_size_bytes: NonZeroU64::new(1024 * 1024).unwrap(),      // 1MB max
            ..Default::default()
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(segment_config)
            .wal(wal_config)
            .build()
            .expect("config valid");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine created");

        // Stress parameters
        const NUM_BUNDLES: usize = 10_000;
        const ROWS_PER_BUNDLE: usize = 100;
        const TOTAL_EXPECTED_ROWS: usize = NUM_BUNDLES * ROWS_PER_BUNDLE;

        // Pre-generate a small pool of bundles to reuse (avoids 1M allocations)
        const BUNDLE_POOL_SIZE: usize = 100;
        let bundle_pool: Vec<_> = (0..BUNDLE_POOL_SIZE)
            .map(|_| DummyBundle::with_rows(ROWS_PER_BUNDLE))
            .collect();

        let start = Instant::now();

        // Ingest many bundles, cycling through the pool
        for i in 0..NUM_BUNDLES {
            let bundle = &bundle_pool[i % BUNDLE_POOL_SIZE];
            engine
                .ingest(bundle)
                .await
                .unwrap_or_else(|e| panic!("ingest {} failed: {}", i, e));
        }

        let ingest_duration = start.elapsed();

        // Verify metrics
        assert_eq!(engine.metrics().ingest_attempts(), NUM_BUNDLES as u64);

        // Capture WAL stats before shutdown
        let wal_stats = engine.wal_stats().await;

        // Shutdown engine to flush
        engine.shutdown().await.expect("shutdown");

        let total_duration = start.elapsed();

        // === Count segment files ===
        let segment_dir = temp_dir.path().join("segments");
        let segment_files: Vec<_> = fs::read_dir(&segment_dir)
            .expect("read segment dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "qseg"))
            .map(|e| e.path())
            .collect();

        // With 8KB segments and ~1KB per bundle (100 rows), expect ~8 bundles per segment
        // 1000 bundles / 8 = ~125 segments minimum
        assert!(
            segment_files.len() >= 50,
            "expected at least 50 segments, got {}",
            segment_files.len()
        );

        // === Verify data integrity across all segments ===
        let mut segment_rows = 0;
        let mut segment_bundles = 0;
        let mut total_segment_bytes = 0u64;

        for path in &segment_files {
            let metadata = fs::metadata(path).expect("segment metadata");
            total_segment_bytes += metadata.len();

            let reader = SegmentReader::open(path).expect("open segment");
            for entry in reader.manifest() {
                let bundle = reader.read_bundle(entry).expect("read bundle");
                if let Some(payload) = bundle.payload(SlotId::new(0)) {
                    segment_rows += payload.num_rows();
                }
                segment_bundles += 1;
            }
        }

        // === Verify WAL + cursor state ===
        let wal_dir = temp_dir.path().join("wal");
        let sidecar_path = wal_dir.join(CURSOR_SIDECAR_FILENAME);
        let sidecar = CursorSidecar::read_from_sync(&sidecar_path).expect("read sidecar");

        // Count WAL files and sizes
        let wal_files: Vec<_> = fs::read_dir(&wal_dir)
            .expect("read wal dir")
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.path()
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("quiver.wal"))
            })
            .collect();

        let active_wal_path = wal_dir.join("quiver.wal");
        let active_wal_size = fs::metadata(&active_wal_path).map(|m| m.len()).unwrap_or(0);

        let rotated_wal_count = wal_files.len().saturating_sub(1); // exclude active
        let total_wal_bytes: u64 = wal_files
            .iter()
            .filter_map(|e| fs::metadata(e.path()).ok())
            .map(|m| m.len())
            .sum();

        // Read uncommitted entries (after cursor)
        let wal_path = temp_dir.path().join("wal").join("quiver.wal");
        let mut wal_reader = WalReader::open(&wal_path).expect("open WAL");
        let iter = wal_reader
            .iter_from(sidecar.wal_position)
            .expect("iterator from cursor");

        let mut uncommitted_bundles = 0usize;
        let mut uncommitted_rows = 0usize;
        for result in iter {
            let entry = result.expect("entry decodes");
            for slot in &entry.slots {
                uncommitted_rows += slot.row_count as usize;
            }
            uncommitted_bundles += 1;
        }

        // Segment data + uncommitted WAL data should equal total
        assert_eq!(
            segment_rows + uncommitted_rows,
            TOTAL_EXPECTED_ROWS,
            "segment rows ({}) + uncommitted ({}) != total ({})",
            segment_rows,
            uncommitted_rows,
            TOTAL_EXPECTED_ROWS
        );

        assert_eq!(
            segment_bundles + uncommitted_bundles,
            NUM_BUNDLES,
            "segment bundles ({}) + uncommitted ({}) != total ({})",
            segment_bundles,
            uncommitted_bundles,
            NUM_BUNDLES
        );

        // === Print performance summary ===
        eprintln!("\n=== Stress Test Results ===");
        eprintln!("Bundles ingested: {}", NUM_BUNDLES);
        eprintln!("Rows per bundle: {}", ROWS_PER_BUNDLE);
        eprintln!("Total rows: {}", TOTAL_EXPECTED_ROWS);
        eprintln!();
        eprintln!("--- Segment Statistics ---");
        eprintln!("Segment files created: {}", segment_files.len());
        eprintln!(
            "Total segment bytes: {} KB ({:.2} MB)",
            total_segment_bytes / 1024,
            total_segment_bytes as f64 / (1024.0 * 1024.0)
        );
        eprintln!("Bundles in segments: {}", segment_bundles);
        eprintln!("Rows in segments: {}", segment_rows);
        eprintln!(
            "Avg segment size: {:.1} KB",
            total_segment_bytes as f64 / segment_files.len() as f64 / 1024.0
        );
        eprintln!();
        eprintln!("--- WAL Statistics ---");
        eprintln!(
            "WAL rotations: {} (purged: {})",
            wal_stats.rotation_count, wal_stats.purge_count
        );
        eprintln!("Rotated WAL files remaining: {}", rotated_wal_count);
        eprintln!("Active WAL size: {} KB", active_wal_size / 1024);
        eprintln!(
            "Total WAL bytes on disk: {} KB ({:.2} MB)",
            total_wal_bytes / 1024,
            total_wal_bytes as f64 / (1024.0 * 1024.0)
        );
        eprintln!(
            "Cursor WAL position: {} bytes ({:.2} MB)",
            sidecar.wal_position,
            sidecar.wal_position as f64 / (1024.0 * 1024.0)
        );
        eprintln!("Uncommitted bundles in WAL: {}", uncommitted_bundles);
        eprintln!("Uncommitted rows in WAL: {}", uncommitted_rows);
        eprintln!();
        eprintln!("--- Performance ---");
        eprintln!("Ingest duration: {:?}", ingest_duration);
        eprintln!("Total duration (with flush): {:?}", total_duration);
        eprintln!(
            "Throughput: {:.0} bundles/sec",
            NUM_BUNDLES as f64 / ingest_duration.as_secs_f64()
        );
        eprintln!(
            "Throughput: {:.0} rows/sec",
            TOTAL_EXPECTED_ROWS as f64 / ingest_duration.as_secs_f64()
        );
        eprintln!(
            "Throughput: {:.2} MB/sec (segments)",
            total_segment_bytes as f64 / ingest_duration.as_secs_f64() / (1024.0 * 1024.0)
        );
    }

    /// Stress test with multiple slots per bundle (simulating OTAP payloads).
    ///
    /// OTAP bundles typically have multiple payload slots (Logs, LogAttrs,
    /// ScopeAttrs, ResourceAttrs). This test exercises that pattern.
    #[tokio::test]
    async fn stress_multi_slot_bundles() {
        use crate::segment::SegmentReader;

        let temp_dir = tempdir().expect("tempdir");

        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(16 * 1024).unwrap(), // 16KB segments
            ..Default::default()
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(segment_config)
            .build()
            .expect("config valid");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine created");

        const NUM_BUNDLES: usize = 20;

        for _ in 0..NUM_BUNDLES {
            let bundle = MultiSlotBundle::new();
            engine.ingest(&bundle).await.expect("ingest");
        }

        engine.shutdown().await.expect("shutdown");

        // Verify all segments can be read
        let segment_dir = temp_dir.path().join("segments");
        let segment_files: Vec<_> = fs::read_dir(&segment_dir)
            .expect("read segment dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "qseg"))
            .map(|e| e.path())
            .collect();

        let mut total_bundles = 0;
        let mut streams_seen = std::collections::HashSet::new();

        for path in &segment_files {
            let reader = SegmentReader::open(path).expect("open segment");

            // Track unique streams
            for stream in reader.streams() {
                let _ = streams_seen.insert((stream.slot_id, stream.schema_fingerprint));
            }

            for entry in reader.manifest() {
                let bundle = reader.read_bundle(entry).expect("read bundle");
                // Each bundle should have 4 slots
                assert!(
                    bundle.slot_count() >= 1,
                    "bundle should have at least 1 slot"
                );
                total_bundles += 1;
            }
        }

        // Should have 4 distinct streams (one per slot type)
        // All slots use the same schema, so 4 (slot_id, fingerprint) pairs
        assert_eq!(
            streams_seen.len(),
            4,
            "expected 4 distinct streams for 4 slots"
        );

        eprintln!("\n=== Multi-Slot Stress Test ===");
        eprintln!("Bundles ingested: {}", NUM_BUNDLES);
        eprintln!("Segment files: {}", segment_files.len());
        eprintln!("Bundles in segments: {}", total_bundles);
        eprintln!("Distinct streams: {}", streams_seen.len());
    }

    /// Multi-slot bundle simulating OTAP structure (Logs, LogAttrs, ScopeAttrs, ResourceAttrs).
    struct MultiSlotBundle {
        descriptor: BundleDescriptor,
        batches: [arrow_array::RecordBatch; 4],
    }

    impl MultiSlotBundle {
        fn new() -> Self {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int64,
                false,
            )]));

            // Different row counts per slot (realistic OTAP pattern)
            let row_counts = [50, 50, 5, 1]; // Logs, LogAttrs, ScopeAttrs, ResourceAttrs

            let batches = row_counts.map(|rows| {
                let mut builder = Int64Builder::new();
                for i in 0..rows {
                    builder.append_value(i as i64);
                }
                arrow_array::RecordBatch::try_new(schema.clone(), vec![Arc::new(builder.finish())])
                    .unwrap()
            });

            Self {
                descriptor: BundleDescriptor::new(vec![
                    SlotDescriptor::new(SlotId::new(0), "Logs"),
                    SlotDescriptor::new(SlotId::new(1), "LogAttrs"),
                    SlotDescriptor::new(SlotId::new(2), "ScopeAttrs"),
                    SlotDescriptor::new(SlotId::new(3), "ResourceAttrs"),
                ]),
                batches,
            }
        }
    }

    impl RecordBundle for MultiSlotBundle {
        fn descriptor(&self) -> &BundleDescriptor {
            &self.descriptor
        }

        fn ingestion_time(&self) -> SystemTime {
            SystemTime::now()
        }

        fn payload(&self, slot: SlotId) -> Option<PayloadRef<'_>> {
            let idx = slot.0 as usize;
            if idx < 4 {
                Some(PayloadRef {
                    schema_fingerprint: [idx as u8; 32], // Different fingerprint per slot
                    batch: &self.batches[idx],
                })
            } else {
                None
            }
        }
    }

    /// Stress test with schema evolution (many different fingerprints).
    #[tokio::test]
    async fn stress_schema_evolution() {
        use crate::segment::SegmentReader;

        let temp_dir = tempdir().expect("tempdir");

        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(32 * 1024).unwrap(), // 32KB segments
            ..Default::default()
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(segment_config)
            .build()
            .expect("config valid");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine created");

        // Simulate schema evolution: 20 different schemas, 5 bundles each
        const NUM_SCHEMAS: usize = 20;
        const BUNDLES_PER_SCHEMA: usize = 5;
        const ROWS_PER_BUNDLE: usize = 20;

        for schema_id in 0..NUM_SCHEMAS {
            let mut fingerprint = [0u8; 32];
            fingerprint[0] = (schema_id >> 8) as u8;
            fingerprint[1] = schema_id as u8;

            for _ in 0..BUNDLES_PER_SCHEMA {
                let bundle = DummyBundleWithFingerprint::new(fingerprint, ROWS_PER_BUNDLE);
                engine.ingest(&bundle).await.expect("ingest");
            }
        }

        engine.shutdown().await.expect("shutdown");

        // Verify segments
        let segment_dir = temp_dir.path().join("segments");
        let segment_files: Vec<_> = fs::read_dir(&segment_dir)
            .expect("read segment dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "qseg"))
            .map(|e| e.path())
            .collect();

        let mut total_rows = 0;
        let mut unique_fingerprints = std::collections::HashSet::new();

        for path in &segment_files {
            let reader = SegmentReader::open(path).expect("open segment");

            for stream in reader.streams() {
                let _ = unique_fingerprints.insert(stream.schema_fingerprint);
            }

            for entry in reader.manifest() {
                let bundle = reader.read_bundle(entry).expect("read bundle");
                if let Some(payload) = bundle.payload(SlotId::new(0)) {
                    total_rows += payload.num_rows();
                }
            }
        }

        // We created 20 unique fingerprints, but only count those in finalized segments
        assert!(
            unique_fingerprints.len() >= 10,
            "expected many unique fingerprints, got {}",
            unique_fingerprints.len()
        );

        eprintln!("\n=== Schema Evolution Stress Test ===");
        eprintln!("Schemas simulated: {}", NUM_SCHEMAS);
        eprintln!("Bundles per schema: {}", BUNDLES_PER_SCHEMA);
        eprintln!("Total bundles: {}", NUM_SCHEMAS * BUNDLES_PER_SCHEMA);
        eprintln!("Segment files: {}", segment_files.len());
        eprintln!("Rows in segments: {}", total_rows);
        eprintln!(
            "Unique fingerprints in segments: {}",
            unique_fingerprints.len()
        );
    }

    #[tokio::test]
    async fn ingest_finalizes_segment_when_max_open_duration_exceeded() {
        use std::time::Duration;

        let temp_dir = tempdir().expect("tempdir");

        // Use a very short max_open_duration to trigger time-based finalization
        // Use a large size so size-based finalization won't trigger
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(), // 100 MB
            max_open_duration: Duration::from_millis(50),                   // Very short duration
            ..Default::default()
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(segment_config)
            .build()
            .expect("config valid");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine created");

        // First ingest - starts the timer
        let bundle1 = DummyBundle::with_rows(1);
        engine
            .ingest(&bundle1)
            .await
            .expect("first ingest succeeds");

        // Backdate the open segment so it appears past max_open_duration
        engine.test_backdate_open_segment(Duration::from_millis(100));

        // Second ingest - should trigger time-based finalization
        let bundle2 = DummyBundle::with_rows(1);
        engine
            .ingest(&bundle2)
            .await
            .expect("second ingest succeeds");

        engine.shutdown().await.expect("shutdown");

        // Check that at least one segment file was created due to time-based finalization
        let segment_dir = temp_dir.path().join("segments");
        let entries: Vec<_> = fs::read_dir(&segment_dir)
            .expect("read segment dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "qseg"))
            .collect();

        assert!(
            !entries.is_empty(),
            "expected segment file from time-based finalization"
        );
    }

    #[tokio::test]
    async fn shutdown_finalizes_open_segment() {
        use crate::segment::SegmentReader;

        let temp_dir = tempdir().expect("tempdir");

        // Use a large size threshold so size-based finalization won't trigger
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(), // 100 MB
            max_open_duration: Duration::from_secs(3600),                   // 1 hour
            ..Default::default()
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(segment_config)
            .build()
            .expect("config valid");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine created");

        // Ingest a small bundle that won't trigger size or time finalization
        let bundle = DummyBundle::with_rows(5);
        engine.ingest(&bundle).await.expect("ingest succeeds");

        // Verify no segment file exists yet
        let segment_dir = temp_dir.path().join("segments");
        let initial_entries: Vec<_> = fs::read_dir(&segment_dir)
            .expect("read segment dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "qseg"))
            .collect();
        assert!(
            initial_entries.is_empty(),
            "no segment should exist before shutdown"
        );

        // Call shutdown to finalize the open segment
        engine.shutdown().await.expect("shutdown succeeds");

        // Verify segment file was created
        let final_entries: Vec<_> = fs::read_dir(&segment_dir)
            .expect("read segment dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "qseg"))
            .collect();
        assert_eq!(
            final_entries.len(),
            1,
            "expected one segment file after shutdown"
        );

        // Verify the segment contains the correct data
        let segment_path = final_entries[0].path();
        let reader = SegmentReader::open(&segment_path).expect("open segment");
        assert_eq!(reader.bundle_count(), 1, "expected 1 bundle in segment");

        let manifest = reader.manifest();
        let reconstructed = reader.read_bundle(&manifest[0]).expect("read bundle");
        let payload = reconstructed
            .payload(SlotId::new(0))
            .expect("slot 0 exists");
        assert_eq!(payload.num_rows(), 5, "expected 5 rows in payload");
    }

    #[tokio::test]
    async fn shutdown_on_empty_segment_succeeds() {
        let temp_dir = tempdir().expect("tempdir");
        let config = QuiverConfig::default().with_data_dir(temp_dir.path());
        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("config valid");

        // Shutdown without ingesting anything should succeed
        engine
            .shutdown()
            .await
            .expect("shutdown on empty segment succeeds");

        // No segment files should be created
        let segment_dir = temp_dir.path().join("segments");
        let entries: Vec<_> = fs::read_dir(&segment_dir)
            .expect("read segment dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "qseg"))
            .collect();
        assert!(entries.is_empty(), "no segment file for empty segment");
    }

    #[tokio::test]
    async fn ingest_finalizes_segment_when_max_stream_count_exceeded() {
        let temp_dir = tempdir().expect("tempdir");

        // Use a tiny max_stream_count to trigger stream-based finalization
        // Use large size and time thresholds so they won't trigger
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(), // 100 MB
            max_open_duration: Duration::from_secs(3600),                   // 1 hour
            max_stream_count: 3, // Very small - will trigger after 3 unique streams
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(segment_config)
            .build()
            .expect("config valid");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine created");

        // Each bundle with a different schema fingerprint creates a new stream.
        // We need to exceed max_stream_count (3) to trigger finalization.
        for i in 0u8..4 {
            let bundle = DummyBundleWithFingerprint::new([i; 32], 1);
            engine.ingest(&bundle).await.expect("ingest succeeds");
        }

        engine.shutdown().await.expect("shutdown");

        // Check that at least one segment file was created due to stream count finalization
        let segment_dir = temp_dir.path().join("segments");
        let entries: Vec<_> = fs::read_dir(&segment_dir)
            .expect("read segment dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "qseg"))
            .collect();

        assert!(
            !entries.is_empty(),
            "expected segment file from stream count finalization"
        );
    }

    #[tokio::test]
    async fn budget_tracks_segment_bytes() {
        let temp_dir = tempdir().expect("tempdir");
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(1).expect("non-zero"), // 1 byte - immediate finalization
            ..Default::default()
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(segment_config)
            .wal(small_wal_config())
            .build()
            .expect("config valid");

        // Create a budget with plenty of room
        let budget = Arc::new(DiskBudget::new(
            100 * 1024 * 1024,
            1, // segment_headroom matches target_size_bytes
            RetentionPolicy::Backpressure,
        ));
        let engine = QuiverEngine::open(config, budget.clone())
            .await
            .expect("engine created");

        // Budget starts with WAL header bytes (tracked in the shared disk budget)
        let initial_used = budget.used();
        assert!(
            initial_used > 0,
            "budget should include WAL header bytes, got {}",
            initial_used
        );

        // Ingest a bundle - this will trigger segment finalization due to tiny target size
        let bundle = DummyBundle::with_rows(10);
        engine.ingest(&bundle).await.expect("ingest succeeds");

        // Budget should now reflect segment file size + WAL bytes
        let used = budget.used();
        assert!(
            used > initial_used,
            "budget should increase after segment write, got {} (was {})",
            used,
            initial_used
        );

        // Verify headroom decreased
        let headroom = budget.soft_cap_headroom();
        assert!(headroom < 100 * 1024 * 1024, "headroom should decrease");
    }

    #[tokio::test]
    async fn budget_returns_storage_at_capacity_when_exceeded() {
        let temp_dir = tempdir().expect("tempdir");
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(1024).expect("non-zero"), // 1 KB segments
            ..Default::default()
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(segment_config)
            .wal(small_wal_config())
            .build()
            .expect("config valid");

        // Budget sized to allow a few ingests then saturate.
        // min_budget = wal_max(32KB) + 2 * segment(1KB) = 34KB.
        // Use hard_cap just above minimum so the budget fills quickly.
        // soft_cap = 36KB - 1KB = 35KB.
        let hard_cap: u64 = 36 * 1024;
        let segment_headroom: u64 = 1024;
        let budget = Arc::new(DiskBudget::new(
            hard_cap,
            segment_headroom,
            RetentionPolicy::Backpressure,
        ));
        let engine = QuiverEngine::open(config, budget.clone())
            .await
            .expect("engine created");

        // Ingest until budget exceeds soft_cap, then verify rejection.
        // With a 35KB soft_cap and 32KB WAL, the budget fills within a handful
        // of ingests. We use a generous iteration limit but assert on budget
        // state if it's unexpectedly never reached.
        let bundle = DummyBundle::with_rows(100);
        let max_iterations = 200;
        for i in 0..max_iterations {
            match engine.ingest(&bundle).await {
                Ok(()) => {
                    // Safety valve: if budget is over soft_cap but ingest somehow
                    // succeeded, something is wrong with the gating logic.
                    if i > 10 && budget.is_over_soft_cap() {
                        panic!(
                            "budget is over soft_cap (used={}, soft_cap={}) \
                             but ingest succeeded on iteration {}",
                            budget.used(),
                            budget.soft_cap(),
                            i
                        );
                    }
                }
                Err(e) => {
                    assert!(e.is_at_capacity(), "expected StorageAtCapacity, got {e:?}");
                    assert!(
                        budget.is_over_soft_cap(),
                        "budget should be over soft_cap when ingest is rejected"
                    );
                    return;
                }
            }
        }
        panic!(
            "expected StorageAtCapacity within {max_iterations} ingests, \
             but all succeeded (budget used={}, soft_cap={}, hard_cap={})",
            budget.used(),
            budget.soft_cap(),
            budget.hard_cap()
        );
    }

    #[tokio::test]
    async fn budget_at_capacity_blocks_subsequent_ingest() {
        // Verifies that once the budget soft_cap is exceeded, further ingest
        // attempts are consistently rejected with StorageAtCapacity.
        let temp_dir = tempdir().expect("tempdir");
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(1024).expect("non-zero"), // 1 KB segments
            ..Default::default()
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(segment_config)
            .wal(small_wal_config())
            .build()
            .expect("config valid");

        // Budget sized to saturate after a small amount of data.
        let hard_cap: u64 = 36 * 1024;
        let budget = Arc::new(DiskBudget::new(
            hard_cap,
            1024,
            RetentionPolicy::Backpressure,
        ));
        let engine = QuiverEngine::open(config, budget.clone())
            .await
            .expect("engine created");

        // Ingest until we hit capacity.
        let bundle = DummyBundle::with_rows(100);
        loop {
            if engine.ingest(&bundle).await.is_err() {
                break;
            }
        }

        // Subsequent ingest should also fail.
        let result = engine.ingest(&bundle).await;
        assert!(result.is_err(), "expected StorageAtCapacity error");
        assert!(
            result.as_ref().unwrap_err().is_at_capacity(),
            "expected is_at_capacity() to be true, got {:?}",
            result
        );

        // Engine should still be functional (no panic).
        assert!(engine.metrics().ingest_attempts() >= 2);
    }

    #[tokio::test]
    async fn budget_drop_oldest_reclaims_completed_segments() {
        let temp_dir = tempdir().expect("tempdir");
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(1024).expect("non-zero"), // 1 KB segments
            ..Default::default()
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(segment_config)
            .wal(small_wal_config())
            .build()
            .expect("config valid");

        // Create a budget with DropOldest policy - large enough for a few segments
        let budget = Arc::new(DiskBudget::new(
            50 * 1024,
            1024,
            RetentionPolicy::DropOldest,
        ));
        let engine = QuiverEngine::open(config, budget.clone())
            .await
            .expect("engine created");

        // Register a subscriber so segments can be marked as "complete"
        let sub_id = SubscriberId::new("test-sub").expect("valid id");
        engine
            .register_subscriber(sub_id.clone())
            .expect("register");
        engine.activate_subscriber(&sub_id).expect("activate");

        // Ingest bundles to create segments
        for _ in 0..5 {
            let bundle = DummyBundle::with_rows(100);
            engine.ingest(&bundle).await.expect("ingest succeeds");
        }
        engine.flush().await.expect("flush");

        // Consume all bundles to mark segments as complete
        while let Ok(Some(handle)) = engine.poll_next_bundle(&sub_id) {
            handle.ack();
        }

        // Verify some segments were created
        let initial_segment_count = engine.segment_store.segment_count();
        assert!(initial_segment_count > 0, "should have created segments");

        // Run cleanup to complete segment lifecycle
        let _ = engine.cleanup_completed_segments();

        // Cleanup should reclaim completed segments and free budget space.
        // (With the watermark design, cleanup is called inline during ingest
        // when the soft cap is exceeded -- this test verifies the mechanism works.)
    }

    /// Scenario: DropOldest removes one pending segment without active readers.
    /// Guarantees: The loss snapshot reports its exact segment, bundle, and persisted-byte totals.
    #[tokio::test]
    async fn force_drop_oldest_drops_pending_segments_without_readers() {
        let temp_dir = tempdir().expect("tempdir");
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(1024).expect("non-zero"), // 1 KB segments
            ..Default::default()
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(segment_config)
            .wal(small_wal_config())
            .build()
            .expect("config valid");

        let budget = Arc::new(DiskBudget::new(
            100 * 1024,
            1024,
            RetentionPolicy::DropOldest,
        ));
        let engine = QuiverEngine::open(config, budget.clone())
            .await
            .expect("engine created");

        // Register and activate a subscriber
        let sub_id = SubscriberId::new("test-sub").expect("valid id");
        engine
            .register_subscriber(sub_id.clone())
            .expect("register");
        engine.activate_subscriber(&sub_id).expect("activate");

        // Ingest bundles to create multiple segments
        for _ in 0..10 {
            let bundle = DummyBundle::with_rows(100);
            engine.ingest(&bundle).await.expect("ingest succeeds");
        }
        engine.flush().await.expect("flush");

        // Verify we have some segments pending
        let initial_count = engine.segment_store.segment_count();
        assert!(initial_count >= 2, "should have multiple segments");
        let oldest = engine
            .segment_store()
            .segment_sequences()
            .into_iter()
            .min()
            .expect("oldest segment");
        let oldest_file_size = engine
            .segment_store()
            .segment_file_size(oldest)
            .expect("segment file size");

        // Do NOT consume any bundles - they're all pending
        // But we also have no claimed bundles (no active reads)

        // Counter should start at 0
        assert_eq!(engine.force_dropped_segments(), 0);

        // Force drop should drop the oldest pending segment
        let dropped = engine.force_drop_oldest_pending_segments();
        assert_eq!(dropped, 1, "should have dropped exactly one segment");

        // Counter should be incremented
        assert_eq!(engine.force_dropped_segments(), 1);
        let loss = engine.retention_loss_snapshot();
        assert_eq!(loss.drop_oldest.segments, 1);
        assert!(loss.drop_oldest.bundles > 0);
        assert_eq!(loss.drop_oldest.bytes, 0);
        assert_eq!(loss.drop_oldest.reclaimed_bytes, oldest_file_size);
        assert_eq!(loss.expired, RetentionLossCounts::default());

        // Segment count should decrease
        let new_count = engine.segment_store.segment_count();
        assert_eq!(
            new_count,
            initial_count - 1,
            "segment count should decrease by 1"
        );

        // Can still consume remaining bundles
        let mut consumed = 0;
        while let Ok(Some(handle)) = engine.poll_next_bundle(&sub_id) {
            handle.ack();
            consumed += 1;
        }
        // Should have lost some bundles from the dropped segment
        assert!(consumed > 0, "should still have some bundles to consume");
    }

    #[tokio::test]
    async fn force_drop_skips_segments_with_active_readers() {
        let temp_dir = tempdir().expect("tempdir");
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(1024).expect("non-zero"), // 1 KB segments
            ..Default::default()
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(segment_config)
            .wal(small_wal_config())
            .build()
            .expect("config valid");

        let budget = Arc::new(DiskBudget::new(
            100 * 1024,
            1024,
            RetentionPolicy::DropOldest,
        ));
        let engine = QuiverEngine::open(config, budget.clone())
            .await
            .expect("engine created");

        // Register and activate a subscriber
        let sub_id = SubscriberId::new("test-sub").expect("valid id");
        engine
            .register_subscriber(sub_id.clone())
            .expect("register");
        engine.activate_subscriber(&sub_id).expect("activate");

        // Ingest bundles to create multiple segments
        for _ in 0..10 {
            let bundle = DummyBundle::with_rows(100);
            engine.ingest(&bundle).await.expect("ingest succeeds");
        }
        engine.flush().await.expect("flush");

        let initial_count = engine.segment_store.segment_count();
        assert!(initial_count >= 2, "should have multiple segments");

        // Claim a bundle from the oldest segment (creating an active reader)
        let handle = engine
            .poll_next_bundle(&sub_id)
            .expect("next_bundle succeeds")
            .expect("bundle available");

        // Keep the handle alive (bundle is claimed)
        // Try to force drop - should skip the segment with the active reader
        let dropped = engine.force_drop_oldest_pending_segments();

        // If there are other segments without readers, one of those should be dropped
        // Otherwise, nothing should be dropped
        if initial_count > 1 {
            // The oldest segment has a reader, so it should be skipped
            // The second oldest should be dropped
            assert_eq!(
                engine.segment_store.segment_count(),
                initial_count - dropped,
                "dropped segments should be reflected in count"
            );
        }

        // Clean up
        handle.ack();
    }

    /// Test that existing segments from a previous engine run are loaded on startup.
    ///
    /// This verifies that `scan_existing()` is called during engine initialization.
    #[tokio::test]
    async fn engine_loads_existing_segments_on_startup() {
        let temp_dir = tempdir().expect("tempdir");
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(100).expect("non-zero"), // Small segments
            ..Default::default()
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(segment_config.clone())
            .build()
            .expect("config valid");

        // First engine: create some segments
        let segments_created = {
            let engine = QuiverEngine::open(config.clone(), test_budget())
                .await
                .expect("engine created");

            // Ingest enough data to create multiple segments
            for _ in 0..5 {
                let bundle = DummyBundle::with_rows(50);
                engine.ingest(&bundle).await.expect("ingest succeeds");
            }
            engine.flush().await.expect("flush");

            let count = engine.segment_store.segment_count();
            assert!(count >= 2, "should create multiple segments, got {count}");
            count
        };

        // Second engine: should discover existing segments automatically
        {
            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine created");

            // The segment store should have loaded the existing segments
            assert_eq!(
                engine.segment_store.segment_count(),
                segments_created,
                "new engine should load existing segments"
            );
        }
    }

    /// Test that subscribers can consume bundles from segments that existed
    /// before the engine was created (recovery scenario).
    #[tokio::test]
    async fn subscriber_can_consume_from_recovered_segments() {
        let temp_dir = tempdir().expect("tempdir");
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(100).expect("non-zero"), // Small segments
            ..Default::default()
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(segment_config.clone())
            .build()
            .expect("config valid");

        // First engine: create segments with data
        {
            let engine = QuiverEngine::open(config.clone(), test_budget())
                .await
                .expect("engine created");

            for _ in 0..3 {
                let bundle = DummyBundle::with_rows(50);
                engine.ingest(&bundle).await.expect("ingest succeeds");
            }
            engine.flush().await.expect("flush");

            assert!(
                engine.segment_store.segment_count() >= 1,
                "should have at least one segment"
            );
        }

        // Second engine: new subscriber should be able to consume the recovered data
        {
            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine created");

            // Register and activate a new subscriber
            let sub_id = SubscriberId::new("recovery-sub").expect("valid id");
            engine
                .register_subscriber(sub_id.clone())
                .expect("register");
            engine.activate_subscriber(&sub_id).expect("activate");

            // Should be able to consume bundles from recovered segments
            let mut consumed = 0;
            while let Some(handle) = engine.poll_next_bundle(&sub_id).expect("next_bundle") {
                handle.ack();
                consumed += 1;
            }

            assert!(
                consumed >= 3,
                "should consume bundles from recovered segments, got {consumed}"
            );
        }
    }

    /// Test that engine handles empty segment directory gracefully.
    #[tokio::test]
    async fn engine_handles_empty_segment_directory() {
        let temp_dir = tempdir().expect("tempdir");
        let config = QuiverConfig::default().with_data_dir(temp_dir.path());

        // Create engine - should work fine with no existing segments
        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine created");

        assert_eq!(
            engine.segment_store.segment_count(),
            0,
            "should start with no segments"
        );

        // Register a subscriber - should work even with no segments
        let sub_id = SubscriberId::new("empty-sub").expect("valid id");
        engine
            .register_subscriber(sub_id.clone())
            .expect("register");
        engine.activate_subscriber(&sub_id).expect("activate");

        // next_bundle should return None (no bundles available)
        let bundle = engine.poll_next_bundle(&sub_id).expect("next_bundle");
        assert!(bundle.is_none(), "should have no bundles");
    }

    /// Integration test for crash recovery with progress files.
    ///
    /// This test simulates a crash-recovery scenario:
    /// 1. Ingest bundles and consume some (partially)
    /// 2. Drop the engine (simulating crash before flush)
    /// 3. Manually flush progress to simulate graceful shutdown
    /// 4. Recreate engine and verify progress is restored
    #[tokio::test]
    async fn crash_recovery_with_progress_files() {
        let temp_dir = tempdir().expect("tempdir");
        let sub_id = SubscriberId::new("recovery-sub").expect("valid id");

        // Small segment size to force finalization
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(100).unwrap(),
            ..Default::default()
        };

        // Phase 1: Create engine, ingest bundles, consume some
        let bundles_acked;
        {
            let config = QuiverConfig::builder()
                .data_dir(temp_dir.path())
                .segment(segment_config.clone())
                .build()
                .expect("valid config");

            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine created");

            // Register subscriber before ingesting
            engine
                .register_subscriber(sub_id.clone())
                .expect("register");
            engine.activate_subscriber(&sub_id).expect("activate");

            // Ingest bundles to create multiple segments
            for _ in 0..5 {
                let bundle = DummyBundle::with_rows(10);
                engine.ingest(&bundle).await.expect("ingest");
            }
            engine.flush().await.expect("flush segments");

            // Consume and ack some bundles (but not all)
            let mut acked = 0;
            for _ in 0..3 {
                if let Some(handle) = engine.poll_next_bundle(&sub_id).expect("next_bundle") {
                    handle.ack();
                    acked += 1;
                }
            }
            bundles_acked = acked;

            // Flush progress to disk (simulating graceful shutdown)
            let flushed = engine.flush_progress().await.expect("flush progress");
            assert!(flushed > 0, "should have flushed progress");

            // Engine dropped here (simulating crash/shutdown)
        }

        // Phase 2: Recreate engine and verify recovery
        {
            let config = QuiverConfig::builder()
                .data_dir(temp_dir.path())
                .segment(segment_config)
                .build()
                .expect("valid config");

            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine recreated");

            // Scan existing segments from previous run
            let scan_result = engine.segment_store.scan_existing().expect("scan existing");
            assert!(
                !scan_result.found.is_empty(),
                "should find segments from previous run"
            );

            // Re-register the subscriber (should load from progress file)
            engine
                .register_subscriber(sub_id.clone())
                .expect("re-register");
            engine.activate_subscriber(&sub_id).expect("activate");

            // Count remaining bundles to consume
            let mut remaining = 0;
            while let Some(handle) = engine.poll_next_bundle(&sub_id).expect("next_bundle") {
                handle.ack();
                remaining += 1;
            }

            // Should only see the bundles we didn't ack before
            assert_eq!(
                remaining,
                5 - bundles_acked,
                "should only see unacked bundles from previous run"
            );
        }
    }

    // -------------------------------------------------------------------------
    // Async API tests
    // -------------------------------------------------------------------------

    /// Helper to create an engine and ingest data asynchronously.
    async fn setup_engine_with_data(dir: &Path, bundle_count: usize) -> Arc<QuiverEngine> {
        let config = QuiverConfig::builder()
            .data_dir(dir)
            .build()
            .expect("config");
        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine");

        for _ in 0..bundle_count {
            let bundle = DummyBundle::with_rows(100);
            engine.ingest(&bundle).await.expect("ingest");
        }
        if bundle_count > 0 {
            engine.flush().await.expect("flush");
        }
        engine
    }

    #[tokio::test]
    async fn next_bundle_returns_available_bundle() {
        let dir = tempdir().expect("tempdir");
        let engine = setup_engine_with_data(dir.path(), 10).await;

        // Register and activate subscriber
        let sub_id = SubscriberId::new("async-test").unwrap();
        engine
            .register_subscriber(sub_id.clone())
            .expect("register");
        engine.activate_subscriber(&sub_id).expect("activate");

        // Use async next_bundle
        let handle = engine
            .next_bundle(&sub_id, Some(Duration::from_secs(5)), None)
            .await
            .expect("next_bundle")
            .expect("should have bundle");

        assert_eq!(handle.bundle_ref().bundle_index.raw(), 0);
        handle.ack();
    }

    #[tokio::test]
    async fn next_bundle_timeout_when_no_bundles() {
        let dir = tempdir().expect("tempdir");
        let engine = setup_engine_with_data(dir.path(), 0).await;

        // Register and activate subscriber (but don't ingest anything)
        let sub_id = SubscriberId::new("timeout-test").unwrap();
        engine
            .register_subscriber(sub_id.clone())
            .expect("register");
        engine.activate_subscriber(&sub_id).expect("activate");

        // Async next_bundle should timeout quickly
        let result = engine
            .next_bundle(&sub_id, Some(Duration::from_millis(1)), None)
            .await
            .expect("next_bundle");

        assert!(result.is_none(), "should timeout with no bundles");
    }

    #[tokio::test]
    async fn next_bundle_wakes_on_segment_finalized() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = tempdir().expect("tempdir");
        let engine = setup_engine_with_data(dir.path(), 0).await;

        // Register and activate subscriber before any data
        let sub_id = SubscriberId::new("wake-test").unwrap();
        engine
            .register_subscriber(sub_id.clone())
            .expect("register");
        engine.activate_subscriber(&sub_id).expect("activate");

        let got_bundle = Arc::new(AtomicBool::new(false));
        let got_bundle_clone = got_bundle.clone();
        let engine_clone = engine.clone();
        let sub_id_clone = sub_id.clone();

        // Spawn async task to wait for bundle
        let consumer = tokio::spawn(async move {
            let result = engine_clone
                .next_bundle(&sub_id_clone, Some(Duration::from_secs(10)), None)
                .await
                .expect("next_bundle");
            if result.is_some() {
                got_bundle_clone.store(true, Ordering::Relaxed);
            }
        });

        // Give consumer time to start waiting
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        // Now ingest data and flush (which finalizes segment and notifies)
        for _ in 0..5 {
            let bundle = DummyBundle::with_rows(100);
            engine.ingest(&bundle).await.expect("ingest");
        }
        engine.flush().await.expect("flush");

        // Consumer should complete
        let result = tokio::time::timeout(Duration::from_secs(5), consumer).await;
        assert!(result.is_ok(), "consumer task should complete");
        assert!(
            got_bundle.load(Ordering::Relaxed),
            "should have received bundle"
        );
    }

    #[tokio::test]
    async fn next_bundle_interleaves_with_poll() {
        let dir = tempdir().expect("tempdir");
        let engine = setup_engine_with_data(dir.path(), 10).await;

        // Register and activate subscriber
        let sub_id = SubscriberId::new("interleave-test").unwrap();
        engine
            .register_subscriber(sub_id.clone())
            .expect("register");
        engine.activate_subscriber(&sub_id).expect("activate");

        // Alternate between async and poll methods
        let h1 = engine
            .next_bundle(&sub_id, Some(Duration::from_secs(1)), None)
            .await
            .expect("async 1")
            .expect("bundle 1");
        h1.ack();

        let h2 = engine
            .poll_next_bundle(&sub_id)
            .expect("poll 1")
            .expect("bundle 2");
        h2.ack();

        let h3 = engine
            .next_bundle(&sub_id, Some(Duration::from_secs(1)), None)
            .await
            .expect("async 2")
            .expect("bundle 3");
        h3.ack();

        // All three bundles should have sequential indices
        // (we can't check indices directly since we already acked, but test completes successfully)
    }

    #[tokio::test]
    async fn flush_progress_writes_dirty_subscribers() {
        let dir = tempdir().expect("tempdir");
        let engine = setup_engine_with_data(dir.path(), 5).await;

        // Register and activate subscriber
        let sub_id = SubscriberId::new("flush-test").unwrap();
        engine
            .register_subscriber(sub_id.clone())
            .expect("register");
        engine.activate_subscriber(&sub_id).expect("activate");

        // Consume a bundle to make the subscriber dirty
        let handle = engine
            .next_bundle(&sub_id, Some(Duration::from_secs(1)), None)
            .await
            .expect("next_bundle")
            .expect("bundle");
        handle.ack();

        // Flush progress asynchronously
        let flushed = engine.flush_progress().await.expect("flush_progress");
        assert_eq!(flushed, 1, "should have flushed one subscriber");

        // Flush again - should be 0 since nothing is dirty now
        let flushed2 = engine.flush_progress().await.expect("flush_progress 2");
        assert_eq!(flushed2, 0, "should have flushed zero subscribers");
    }

    #[tokio::test]
    async fn maintain_flushes_and_cleans() {
        let dir = tempdir().expect("tempdir");
        let engine = setup_engine_with_data(dir.path(), 10).await;

        // Register and consume all bundles
        let sub_id = SubscriberId::new("maintain-test").unwrap();
        engine
            .register_subscriber(sub_id.clone())
            .expect("register");
        engine.activate_subscriber(&sub_id).expect("activate");

        // Consume all bundles
        loop {
            match engine
                .next_bundle(&sub_id, Some(Duration::from_millis(1)), None)
                .await
            {
                Ok(Some(h)) => h.ack(),
                Ok(None) => break,
                Err(_) => break,
            }
        }

        // Run async maintain
        let stats = engine.maintain().await.expect("maintain");

        // Should have flushed at least the one dirty subscriber
        assert!(
            stats.flushed >= 1,
            "should have flushed at least one subscriber"
        );
        // deleted can be any non-negative number (usize)
    }

    #[tokio::test]
    async fn ingest_and_flush_creates_segment() {
        let dir = tempdir().expect("tempdir");
        let engine = setup_engine_with_data(dir.path(), 0).await;

        // Ingest some data
        for _ in 0..5 {
            let bundle = DummyBundle::with_rows(100);
            engine.ingest(&bundle).await.expect("ingest");
        }

        // Flush to create segment
        engine.flush().await.expect("flush");

        // Verify segment created
        assert_eq!(engine.total_segments_written(), 1);
        assert_eq!(engine.segment_store().segment_count(), 1);
    }

    #[tokio::test]
    async fn full_pipeline_ingest_to_consume() {
        let dir = tempdir().expect("tempdir");
        let engine = setup_engine_with_data(dir.path(), 10).await;

        // Register and activate subscriber
        let sub_id = SubscriberId::new("async-pipeline").unwrap();
        engine
            .register_subscriber(sub_id.clone())
            .expect("register");
        engine.activate_subscriber(&sub_id).expect("activate");

        // Consume all bundles using async next_bundle
        let mut consumed = 0;
        loop {
            match engine
                .next_bundle(&sub_id, Some(Duration::from_millis(1)), None)
                .await
            {
                Ok(Some(h)) => {
                    h.ack();
                    consumed += 1;
                }
                Ok(None) => break,
                Err(_) => break,
            }
        }

        assert_eq!(consumed, 10, "should have consumed all bundles");
    }

    #[tokio::test]
    async fn ingest_triggers_segment_finalization() {
        use std::num::NonZeroU64;

        let dir = tempdir().expect("tempdir");

        // Use a tiny segment size to trigger finalization during ingest
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(1024).unwrap(), // 1KB
                ..Default::default()
            })
            .build()
            .expect("config");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine");

        // Ingest enough data to trigger segment finalization
        for _ in 0..10 {
            let bundle = DummyBundle::with_rows(100);
            engine.ingest(&bundle).await.expect("ingest");
        }

        // Should have auto-finalized at least one segment
        assert!(
            engine.total_segments_written() >= 1,
            "should have finalized at least one segment"
        );
    }

    /// Test that segment sequence numbers are correctly recovered after engine restart.
    ///
    /// The test verifies:
    /// 1. First engine run creates segment files (e.g., 00000000.qseg, 00000001.qseg)
    /// 2. After shutdown and restart, next_segment_seq is initialized to max(existing) + 1
    /// 3. New segments after restart use non-colliding sequence numbers
    /// 4. All segment files have unique sequence numbers
    #[tokio::test]
    async fn restart_recovers_segment_sequence_numbers() {
        use std::collections::HashSet;

        let dir = tempdir().expect("tempdir");
        let segment_dir = dir.path().join("segments");

        // === First engine run: create some segments ===
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(100).unwrap(), // Very small to trigger finalization
                ..Default::default()
            })
            .build()
            .expect("config");

        let engine = QuiverEngine::open(config.clone(), test_budget())
            .await
            .expect("first engine open");

        // Ingest data to create multiple segment files
        for _ in 0..5 {
            let bundle = DummyBundle::with_rows(50);
            engine.ingest(&bundle).await.expect("ingest");
        }
        engine.flush().await.expect("flush");

        let segments_before_restart = engine.total_segments_written();
        assert!(
            segments_before_restart >= 1,
            "should have created at least one segment before restart"
        );

        // Shutdown cleanly
        engine.shutdown().await.expect("first shutdown");
        drop(engine);

        // Collect segment files created in first run
        let files_after_first_run: HashSet<_> = fs::read_dir(&segment_dir)
            .expect("read segment dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "qseg"))
            .map(|e| e.file_name().to_string_lossy().to_string())
            .collect();

        assert!(
            !files_after_first_run.is_empty(),
            "should have segment files after first run"
        );

        // === Second engine run: verify sequence recovery ===
        let engine2 = QuiverEngine::open(config.clone(), test_budget())
            .await
            .expect("second engine open");

        // The next segment sequence should be >= segments created in first run
        // (it tracks total segments ever created, not just loaded)
        assert!(
            engine2.total_segments_written() >= segments_before_restart,
            "next_segment_seq should be initialized from existing segments: got {}, expected >= {}",
            engine2.total_segments_written(),
            segments_before_restart
        );

        // Ingest more data to create additional segments
        for _ in 0..5 {
            let bundle = DummyBundle::with_rows(50);
            engine2.ingest(&bundle).await.expect("ingest after restart");
        }
        engine2.flush().await.expect("flush after restart");

        let segments_after_restart = engine2.total_segments_written();
        assert!(
            segments_after_restart > segments_before_restart,
            "should have created more segments after restart"
        );

        engine2.shutdown().await.expect("second shutdown");
        drop(engine2);

        // === Verify no sequence collisions ===
        // Collect all segment files and verify unique sequence numbers
        let all_files: Vec<_> = fs::read_dir(&segment_dir)
            .expect("read segment dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "qseg"))
            .map(|e| e.file_name().to_string_lossy().to_string())
            .collect();

        let unique_files: HashSet<_> = all_files.iter().cloned().collect();

        assert_eq!(
            all_files.len(),
            unique_files.len(),
            "all segment files should have unique names (no sequence collisions)"
        );

        // Verify new segments were created (not overwriting old ones)
        assert!(
            all_files.len() > files_after_first_run.len(),
            "should have more segment files after restart: {} vs {}",
            all_files.len(),
            files_after_first_run.len()
        );

        // Verify all original files still exist (weren't overwritten)
        for original_file in &files_after_first_run {
            assert!(
                unique_files.contains(original_file),
                "original segment file {} should still exist after restart",
                original_file
            );
        }
    }

    /// Scenario: All finalized segments are older than the configured max_age.
    /// Guarantees: Expiry reports their exact segment, bundle, and persisted-byte totals.
    #[tokio::test]
    async fn cleanup_expired_segments_deletes_old_segments() {
        let dir = tempdir().expect("tempdir");

        // Configure a short max_age for testing
        let retention = RetentionConfig {
            max_age: Some(Duration::from_secs(1)),
        };
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(100).unwrap(),
                ..Default::default()
            })
            .retention(retention)
            .build()
            .expect("config");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine");

        // Ingest data to create segments
        for _ in 0..5 {
            let bundle = DummyBundle::with_rows(50);
            engine.ingest(&bundle).await.expect("ingest");
        }
        engine.flush().await.expect("flush");

        let initial_segment_count = engine.segment_store().segment_count();
        assert!(
            initial_segment_count >= 1,
            "should have at least one segment"
        );
        let expected_bytes = engine
            .segment_store()
            .segment_sequences()
            .into_iter()
            .map(|seq| {
                engine
                    .segment_store()
                    .segment_file_size(seq)
                    .expect("segment file size")
            })
            .sum::<u64>();

        // Backdate segments so they appear older than max_age
        engine
            .segment_store()
            .backdate_all_segments(Duration::from_secs(2));

        // Cleanup expired segments
        let expired_count = engine.cleanup_expired_segments().expect("cleanup");

        // All segments should have been deleted (they're all older than 1 second)
        assert_eq!(
            expired_count, initial_segment_count,
            "all segments should have expired"
        );
        assert_eq!(
            engine.segment_store().segment_count(),
            0,
            "no segments should remain after cleanup"
        );
        let loss = engine.retention_loss_snapshot();
        assert_eq!(loss.expired.segments, initial_segment_count as u64);
        assert_eq!(loss.expired.bundles, 5);
        assert_eq!(loss.expired.bytes, 0);
        assert_eq!(loss.expired.reclaimed_bytes, expected_bytes);
        assert_eq!(loss.drop_oldest, RetentionLossCounts::default());
    }

    /// Test that cleanup_expired_segments force-completes segments with claimed bundles.
    ///
    /// When a segment expires while a subscriber has claimed (but not yet resolved) bundles,
    /// the segment should still be deleted, but the registry should be updated first so
    /// subscribers don't try to read from deleted segments.
    #[tokio::test]
    async fn cleanup_expired_segments_handles_claimed_bundles() {
        let temp_dir = tempdir().expect("tempdir");
        let retention = RetentionConfig {
            max_age: Some(Duration::from_secs(1)), // Very short max_age for testing
        };
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(100).unwrap(),
                ..Default::default()
            })
            .retention(retention)
            .build()
            .expect("config");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine");

        // Register and activate a subscriber
        let sub_id = SubscriberId::new("test-sub").expect("valid id");
        engine
            .register_subscriber(sub_id.clone())
            .expect("register");
        engine.activate_subscriber(&sub_id).expect("activate");

        // Ingest data to create segments
        for _ in 0..3 {
            let bundle = DummyBundle::with_rows(50);
            engine.ingest(&bundle).await.expect("ingest");
        }
        engine.flush().await.expect("flush");

        let initial_segment_count = engine.segment_store().segment_count();
        assert!(
            initial_segment_count >= 1,
            "should have at least one segment"
        );

        // Claim a bundle (but don't resolve it yet)
        let handle = engine
            .poll_next_bundle(&sub_id)
            .expect("poll succeeds")
            .expect("bundle available");

        // Backdate segments so they appear older than max_age
        engine
            .segment_store()
            .backdate_all_segments(Duration::from_secs(2));

        // Cleanup expired segments - should succeed even with claimed bundles
        let expired_count = engine.cleanup_expired_segments().expect("cleanup");
        assert_eq!(
            expired_count, initial_segment_count,
            "all segments should have been deleted"
        );
        assert_eq!(
            engine.segment_store().segment_count(),
            0,
            "segment store should be empty after cleanup"
        );

        // Verify the expired_bundles counter was incremented
        assert!(
            engine.expired_bundles() > 0,
            "expired_bundles counter should be incremented"
        );

        // The handle is now pointing to a deleted segment.
        // When we try to resolve it, the segment will already be force-completed
        // in the registry, so we should NOT attempt to read from it.
        // The handle.ack() should succeed because force_complete_segment already
        // abandoned the claimed bundle.

        // Ack the handle - this should be safe because the segment was force-completed
        handle.ack();

        // Verify the subscriber can continue (no bundles left since all expired)
        let result = engine
            .poll_next_bundle(&sub_id)
            .expect("poll should succeed");
        assert!(
            result.is_none(),
            "no bundles should remain after all segments expired"
        );
    }

    /// Scenario: An expired segment contains one unresolved empty bundle and one ACKed item.
    /// Guarantees: Logical loss excludes the ACKed bundle and is smaller than physical reclamation.
    #[tokio::test]
    async fn cleanup_expired_segments_counts_only_unresolved_bundles_and_items() {
        let temp_dir = tempdir().expect("tempdir");
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(),
                ..Default::default()
            })
            .retention(RetentionConfig {
                max_age: Some(Duration::from_secs(1)),
            })
            .build()
            .expect("config");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine");
        let sub_id = SubscriberId::new("partial-ack").expect("valid id");
        engine
            .register_subscriber(sub_id.clone())
            .expect("register");
        engine.activate_subscriber(&sub_id).expect("activate");

        let unresolved_logical_bytes = 64;
        engine
            .ingest(&DummyBundle::new().with_byte_count(unresolved_logical_bytes))
            .await
            .expect("ingest empty bundle");
        engine
            .ingest(&DummyBundle::with_rows(1).with_byte_count(512))
            .await
            .expect("ingest non-empty bundle");
        engine.flush().await.expect("flush");
        assert_eq!(
            engine.segment_store().segment_count(),
            1,
            "both bundles must share one segment"
        );

        let unresolved = engine
            .poll_next_bundle(&sub_id)
            .expect("poll empty bundle")
            .expect("empty bundle available");
        assert_eq!(unresolved.item_count(), 0);

        let resolved = engine
            .poll_next_bundle(&sub_id)
            .expect("poll non-empty bundle")
            .expect("non-empty bundle available");
        assert_eq!(resolved.item_count(), 1);
        resolved.ack();

        engine
            .segment_store()
            .backdate_all_segments(Duration::from_secs(2));
        assert_eq!(engine.cleanup_expired_segments().expect("cleanup"), 1);

        let expired = engine.retention_loss_snapshot().expired;
        unresolved.ack();
        assert_eq!(expired.segments, 1);
        assert_eq!(
            (expired.bundles, expired.items, expired.bytes),
            (1, 0, unresolved_logical_bytes),
            "only the unresolved empty bundle should be counted as expired"
        );
        assert!(
            expired.reclaimed_bytes > expired.bytes,
            "physical segment reclamation must exceed the unresolved bundle's logical bytes"
        );
    }

    /// Scenario: A completed segment remains behind an older incomplete cleanup boundary until both expire.
    /// Guarantees: The completed segment contributes physical segment bytes but no logical bundle or item loss.
    #[tokio::test]
    async fn cleanup_expired_segments_excludes_completed_segment_behind_incomplete_gap() {
        let temp_dir = tempdir().expect("tempdir");
        let config = QuiverConfig::builder()
            .data_dir(temp_dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(),
                ..Default::default()
            })
            .retention(RetentionConfig {
                max_age: Some(Duration::from_secs(1)),
            })
            .build()
            .expect("config");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine");
        let sub_id = SubscriberId::new("completed-behind-gap").expect("valid id");
        engine
            .register_subscriber(sub_id.clone())
            .expect("register");
        engine.activate_subscriber(&sub_id).expect("activate");

        engine
            .ingest(&DummyBundle::new())
            .await
            .expect("ingest unresolved bundle");
        engine.flush().await.expect("flush first segment");
        let unresolved = engine
            .poll_next_bundle(&sub_id)
            .expect("poll unresolved bundle")
            .expect("unresolved bundle available");

        engine
            .ingest(&DummyBundle::with_rows(1))
            .await
            .expect("ingest resolved bundle");
        engine.flush().await.expect("flush second segment");
        let resolved = engine
            .poll_next_bundle(&sub_id)
            .expect("poll resolved bundle")
            .expect("resolved bundle available");
        resolved.ack();

        assert_eq!(engine.segment_store().segment_count(), 2);
        assert_eq!(
            engine.cleanup_completed_segments().expect("cleanup"),
            0,
            "the older incomplete segment must retain the completed successor"
        );

        engine
            .segment_store()
            .backdate_all_segments(Duration::from_secs(2));
        assert_eq!(engine.cleanup_expired_segments().expect("cleanup"), 2);

        let expired = engine.retention_loss_snapshot().expired;
        unresolved.ack();
        assert_eq!(expired.segments, 2);
        assert_eq!(
            (expired.bundles, expired.items),
            (1, 0),
            "the completed successor must not contribute logical expiry loss"
        );
    }

    /// Test that cleanup_expired_segments is a no-op when max_age is None (default).
    #[tokio::test]
    async fn cleanup_expired_segments_noop_when_disabled() {
        let dir = tempdir().expect("tempdir");

        // Use default config (max_age = None)
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(100).unwrap(),
                ..Default::default()
            })
            .build()
            .expect("config");

        // Verify max_age is None by default
        assert!(
            config.retention.max_age.is_none(),
            "max_age should be None by default"
        );

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine");

        // Ingest data to create segments
        for _ in 0..3 {
            let bundle = DummyBundle::with_rows(50);
            engine.ingest(&bundle).await.expect("ingest");
        }
        engine.flush().await.expect("flush");

        let initial_segment_count = engine.segment_store().segment_count();
        assert!(
            initial_segment_count >= 1,
            "should have at least one segment"
        );

        // Cleanup should be a no-op since max_age is not configured
        // (no sleep needed - the test verifies that time doesn't matter when max_age is None)
        let expired_count = engine.cleanup_expired_segments().expect("cleanup");

        assert_eq!(
            expired_count, 0,
            "no segments should expire when max_age is None"
        );
        assert_eq!(
            engine.segment_store().segment_count(),
            initial_segment_count,
            "all segments should remain when max_age is disabled"
        );
    }

    /// Test that cleanup_expired_segments preserves segments newer than max_age.
    #[tokio::test]
    async fn cleanup_expired_segments_preserves_recent_segments() {
        let dir = tempdir().expect("tempdir");

        // Configure a long max_age (1 hour) so segments won't expire
        let retention = RetentionConfig {
            max_age: Some(Duration::from_secs(3600)),
        };
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(100).unwrap(),
                ..Default::default()
            })
            .retention(retention)
            .build()
            .expect("config");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine");

        // Ingest data to create segments
        for _ in 0..3 {
            let bundle = DummyBundle::with_rows(50);
            engine.ingest(&bundle).await.expect("ingest");
        }
        engine.flush().await.expect("flush");

        let initial_segment_count = engine.segment_store().segment_count();
        assert!(
            initial_segment_count >= 1,
            "should have at least one segment"
        );

        // Cleanup expired segments (none should be expired)
        let expired_count = engine.cleanup_expired_segments().expect("cleanup");

        // No segments should have been deleted
        assert_eq!(expired_count, 0, "no segments should have expired");
        assert_eq!(
            engine.segment_store().segment_count(),
            initial_segment_count,
            "all segments should remain"
        );
    }

    /// Test that maintain() includes expired segment cleanup in its stats.
    #[tokio::test]
    async fn maintain_includes_expired_segment_cleanup() {
        let dir = tempdir().expect("tempdir");

        // Configure a short max_age for testing
        let retention = RetentionConfig {
            max_age: Some(Duration::from_secs(1)),
        };
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(100).unwrap(),
                ..Default::default()
            })
            .retention(retention)
            .build()
            .expect("config");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine");

        // Ingest data to create segments
        for _ in 0..3 {
            let bundle = DummyBundle::with_rows(50);
            engine.ingest(&bundle).await.expect("ingest");
        }
        engine.flush().await.expect("flush");

        let initial_segment_count = engine.segment_store().segment_count();
        assert!(
            initial_segment_count >= 1,
            "should have at least one segment"
        );

        // Backdate segments so they appear older than max_age
        engine
            .segment_store()
            .backdate_all_segments(Duration::from_secs(2));

        // Run maintenance
        let stats = engine.maintain().await.expect("maintain");

        // The expired segments should be included in the deleted count
        assert!(
            stats.expired >= initial_segment_count,
            "maintain should report expired segments: got {}, expected >= {}",
            stats.expired,
            initial_segment_count
        );
    }

    /// Scenario: Finalized segments expire while the engine is stopped.
    /// Guarantees: Startup deletion reports exact expired segment, bundle, item, and slot totals.
    #[tokio::test]
    async fn startup_deletes_expired_segments_with_exact_loss() {
        let dir = tempdir().expect("tempdir");

        // Phase 1: Create segments with a long max_age config
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(100).unwrap(),
            ..Default::default()
        };
        let config_long_age = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(segment_config.clone())
            .retention(RetentionConfig {
                max_age: Some(Duration::from_secs(3600)), // 1 hour - won't expire yet
            })
            .build()
            .expect("config");

        let segments_created;
        let expired_bytes;
        {
            let engine = QuiverEngine::open(config_long_age, test_budget())
                .await
                .expect("engine");

            // Ingest data to create multiple segments
            for _ in 0..5 {
                let bundle = DummyBundle::with_rows(50);
                engine.ingest(&bundle).await.expect("ingest");
            }
            engine.flush().await.expect("flush");

            segments_created = engine.segment_store().segment_count();
            assert!(segments_created >= 1, "should create at least one segment");
            expired_bytes = engine
                .segment_store()
                .segment_sequences()
                .into_iter()
                .map(|seq| {
                    engine
                        .segment_store()
                        .segment_file_size(seq)
                        .expect("segment file size")
                })
                .sum::<u64>();
        }

        // Backdate segment files so they appear older than our short max_age
        backdate_segment_files(dir.path(), Duration::from_secs(1));

        // Phase 2: Create new engine with very short max_age
        let config_short_age = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(segment_config)
            .retention(RetentionConfig {
                max_age: Some(Duration::from_millis(10)), // Very short - segments should be expired
            })
            .build()
            .expect("config");

        let engine2 = QuiverEngine::open(config_short_age, test_budget())
            .await
            .expect("engine");

        // The expired segments should have been deleted during startup scan
        assert_eq!(
            engine2.segment_store().segment_count(),
            0,
            "expired segments should be deleted during startup, not loaded"
        );

        let loss = engine2.retention_loss_snapshot();
        let expired_by_shape = engine2.drain_expired_items_by_shape();
        assert_eq!(
            (loss.expired, expired_by_shape),
            (
                RetentionLossCounts {
                    segments: segments_created as u64,
                    bundles: 5,
                    items: 250,
                    bytes: 0,
                    reclaimed_bytes: expired_bytes,
                },
                vec![(vec![SlotId::new(0)], 250)],
            ),
            "startup expiry should report the finalized data deleted during recovery"
        );
    }

    /// Scenario: Saved subscriber progress is corrupt, with an expired corrupt segment waiting for reclamation.
    /// Guarantees: Failed recovery preserves the file; a later successful open reclaims and accounts for it once.
    #[tokio::test]
    async fn startup_reclaims_corrupt_segments_only_after_restoring_progress() {
        let dir = tempdir().expect("tempdir");
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .durability(DurabilityMode::SegmentOnly)
            .read_mode(SegmentReadMode::Standard)
            .retention(RetentionConfig {
                max_age: Some(Duration::from_secs(60)),
            })
            .build()
            .expect("config");
        let segments = segment_dir(&config);
        fs::create_dir(&segments).expect("segment directory");
        let path = segments.join("0000000000000042.qseg");
        let corrupt = b"invalid finalized segment";
        fs::write(&path, corrupt).expect("write fixture");
        backdate_segment_files(dir.path(), Duration::from_secs(3600));

        let id = SubscriberId::new("recover").expect("subscriber");
        let progress_path = crate::subscriber::progress_file_path(dir.path(), &id);
        fs::write(&progress_path, b"damaged progress").expect("write unreadable progress");
        let err = QuiverEngine::open(config.clone(), test_budget())
            .await
            .expect_err("invalid saved progress must stop recovery");
        assert!(err.to_string().contains("quiver.sub.recover"), "{err}");
        assert_eq!(fs::read(&path).expect("preserved on failed open"), corrupt);

        crate::subscriber::write_progress_file(dir.path(), &id, SegmentSeq::new(42), &[])
            .await
            .expect("restore usable progress");
        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("reopen");
        assert!(!path.exists());
        assert_eq!(
            engine.retention_loss_snapshot().expired,
            RetentionLossCounts {
                segments: 1,
                reclaimed_bytes: corrupt.len() as u64,
                ..Default::default()
            }
        );
    }

    /// Scenario: A subscriber ACKs ahead of a replay owner; recovery, expiry and DropOldest run at capacity.
    /// Guarantees: The inclusive pinned suffix stays readable, only a durable advance releases its prefix, and protected obligations remain pending.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn replay_bookmark_survives_ack_pressure_and_restart() {
        use crate::subscriber::BundleIndex;

        let parent = tempdir().expect("store parent");
        let root = parent.path().join("store");
        let mut config = QuiverConfig::builder()
            .data_dir(&root)
            .durability(DurabilityMode::SegmentOnly)
            .read_mode(SegmentReadMode::Standard)
            .build()
            .expect("config");
        let sub = SubscriberId::new("downstream").expect("subscriber");
        {
            let engine = QuiverEngine::builder(config.clone())
                .create_replay_bookmark("integrator", 17)
                .build()
                .await
                .expect("create");
            engine.register_subscriber(sub.clone()).expect("register");
            engine.activate_subscriber(&sub).expect("activate");
            for n in 1..=3 {
                engine
                    .ingest(&DummyBundle::with_rows(n))
                    .await
                    .expect("ingest");
                engine.flush().await.expect("finalize");
                if n < 3 {
                    engine
                        .poll_next_bundle(&sub)
                        .expect("poll")
                        .expect("delivery")
                        .ack();
                }
            }
            assert_eq!(
                engine
                    .cleanup_completed_segments()
                    .expect("completed cleanup"),
                0
            );
            assert_eq!(engine.flush_progress().await.expect("persist ACKs"), 1);
        }

        backdate_segment_files(&root, Duration::from_secs(3600));
        config.retention.max_age = Some(Duration::from_secs(60));
        let cap = config.segment.target_size_bytes.get() * 2;
        let budget = Arc::new(
            DiskBudget::for_config(cap, &config, RetentionPolicy::DropOldest).expect("budget"),
        );
        let engine = QuiverEngine::builder(config.clone())
            .with_budget(Arc::clone(&budget))
            .resume_replay_bookmark("integrator", 17)
            .build()
            .await
            .expect("resume");
        engine.activate_subscriber(&sub).expect("resume delivery");
        budget.add(budget.soft_cap());
        assert!(
            engine
                .ingest(&DummyBundle::new())
                .await
                .expect_err("all candidates pinned")
                .is_at_capacity()
        );
        assert_eq!(
            engine.retention_loss_snapshot(),
            RetentionLossSnapshot::default()
        );
        for n in 0..3 {
            let seq = SegmentSeq::new(n);
            let bundle = engine
                .segment_store()
                .read_bundle(BundleRef::new(seq, BundleIndex::new(0)))
                .expect("replay pinned bundle");
            assert_eq!(
                bundle.payload(SlotId::new(0)),
                Some(&DummyBundle::with_rows(n as usize + 1).batch)
            );
            assert!(engine.segment_store().delete_segment(seq).is_err());
            assert!(engine.segment_store().unregister_segment(seq).is_err());
        }
        engine
            .registry()
            .force_complete_segments(&[SegmentSeq::new(2)]);
        let pending = engine
            .poll_next_bundle(&sub)
            .expect("poll")
            .expect("last delivery still pending");
        assert_eq!(pending.bundle_ref().segment_seq, SegmentSeq::new(2));
        pending.ack();
        engine
            .advance_replay_bookmark(SegmentSeq::new(1))
            .await
            .expect("release only zero");
        assert!(
            engine
                .advance_replay_bookmark(SegmentSeq::new(0))
                .await
                .is_err()
        );
        assert!(
            engine
                .advance_replay_bookmark(SegmentSeq::new(4))
                .await
                .is_err()
        );
        assert_eq!(
            engine
                .cleanup_expired_segments()
                .expect("expire released prefix"),
            1
        );
        drop(engine);

        let engine = QuiverEngine::builder(config)
            .resume_replay_bookmark("integrator", 17)
            .build()
            .await
            .expect("reopen advanced bookmark");
        assert_eq!(engine.replay_keep_from(), Some(SegmentSeq::new(1)));
        assert_eq!(
            engine.segment_store().segment_sequences(),
            vec![SegmentSeq::new(1), SegmentSeq::new(2)]
        );
    }

    /// Scenario: A protected store loses its last committed segment while an expired prefix awaits cleanup.
    /// Guarantees: The durable end detects the missing tail before deletion, even when no subscriber recorded its existence.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn required_replay_tail_is_validated_before_expiry() {
        let parent = tempdir().expect("store parent");
        let root = parent.path().join("store");
        let mut config = QuiverConfig::builder()
            .data_dir(&root)
            .durability(DurabilityMode::SegmentOnly)
            .build()
            .expect("config");
        let engine = QuiverEngine::builder(config.clone())
            .create_replay_bookmark("owner", 1)
            .build()
            .await
            .expect("create");
        for _ in 0..2 {
            engine
                .ingest(&DummyBundle::with_rows(3))
                .await
                .expect("ingest");
            engine.flush().await.expect("finalize");
        }

        engine
            .advance_replay_bookmark(SegmentSeq::new(1))
            .await
            .expect("release zero");
        let prefix = engine.segment_path(SegmentSeq::new(0));
        let tail = engine.segment_path(SegmentSeq::new(1));
        drop(engine);
        fs::remove_file(tail).expect("remove required segment");
        backdate_segment_files(&root, Duration::from_secs(3600));
        config.retention.max_age = Some(Duration::from_secs(60));
        let error = QuiverEngine::builder(config)
            .resume_replay_bookmark("owner", 1)
            .build()
            .await
            .expect_err("missing tail must fail closed");
        assert!(error.to_string().contains("segment 1 not found"), "{error}");
        assert!(
            prefix.is_file(),
            "do not reclaim even the expired prefix on failed recovery"
        );
    }

    /// Scenario: A caller reattaches to a live, mismatched, corrupt or missing bookmark.
    /// Guarantees: Only the original owner/incarnation can resume, and ordinary open or create cannot silently reset the pin.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn replay_bookmark_requires_its_original_registry() {
        let parent = tempdir().expect("store parent");
        let root = parent.path().join("store");
        let config = QuiverConfig::builder()
            .data_dir(&root)
            .durability(DurabilityMode::SegmentOnly)
            .build()
            .expect("config");
        let builder = || QuiverEngine::builder(config.clone());
        let engine = builder()
            .create_replay_bookmark("owner", 9)
            .build()
            .await
            .expect("create");
        assert!(
            builder()
                .resume_replay_bookmark("owner", 9)
                .build()
                .await
                .is_err(),
            "single writer"
        );
        drop(engine);
        assert!(builder().build().await.is_err());
        let wal_config = QuiverConfig {
            durability: DurabilityMode::Wal,
            ..config.clone()
        };
        assert!(
            QuiverEngine::builder(wal_config)
                .resume_replay_bookmark("owner", 9)
                .build()
                .await
                .is_err(),
            "a segment-only registry has no WAL admission boundary"
        );
        assert!(
            builder()
                .create_replay_bookmark("owner", 9)
                .build()
                .await
                .is_err()
        );
        assert!(
            builder()
                .resume_replay_bookmark("other", 9)
                .build()
                .await
                .is_err()
        );
        assert!(
            builder()
                .resume_replay_bookmark("owner", 10)
                .build()
                .await
                .is_err()
        );
        let path = root.join("quiver.replay").join("bookmark");
        let mut bytes = fs::read(&path).expect("registry");
        *bytes.last_mut().expect("CRC") ^= 1;
        fs::write(&path, bytes).expect("corrupt registry checksum");
        assert!(
            builder()
                .resume_replay_bookmark("owner", 9)
                .build()
                .await
                .is_err()
        );
        fs::remove_file(path).expect("remove registry");
        assert!(
            builder()
                .resume_replay_bookmark("owner", 9)
                .build()
                .await
                .is_err()
        );
        assert!(builder().build().await.is_err());
    }

    /// Scenario: The active WAL file or its directory is replaced between two group admissions.
    /// Guarantees: The second group changes neither file and receives no receipt; after restoring the namespace only the original admission replays.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn substituted_active_wal_stops_admission() {
        for replace_dir in [false, true] {
            let parent = tempdir().unwrap();
            let config = QuiverConfig::builder()
                .data_dir(parent.path().join("store"))
                .segment(SegmentConfig {
                    max_open_duration: Duration::MAX,
                    ..Default::default()
                })
                .build()
                .unwrap();
            let engine = QuiverEngine::builder(config.clone())
                .create_replay_bookmark("owner", 81)
                .build()
                .await
                .unwrap();
            engine.ingest(&DummyBundle::with_rows(3)).await.unwrap();
            let accepted = engine.replay_wal_accepted_end().unwrap();
            let active = wal_path(&config);
            let previous = fs::read(&active).unwrap();
            let saved = parent.path().join("original");
            let original_file = if replace_dir {
                let dir = active.parent().unwrap();
                fs::rename(dir, &saved).unwrap();
                fs::create_dir(dir).unwrap();
                saved.join("quiver.wal")
            } else {
                fs::rename(&active, &saved).unwrap();
                saved.clone()
            };
            fs::write(&active, &previous).unwrap();
            assert!(engine.ingest(&DummyBundle::with_rows(2)).await.is_err());
            assert!(engine.replay_wal_accepted_end().is_err());
            assert_eq!(fs::read(&active).unwrap(), previous);
            assert_eq!(fs::read(original_file).unwrap(), previous);
            drop(engine);
            fs::remove_file(&active).unwrap();
            if replace_dir {
                let dir = active.parent().unwrap();
                fs::remove_dir(dir).unwrap();
                fs::rename(saved, dir).unwrap();
            } else {
                fs::rename(saved, active).unwrap();
            }
            let resumed = QuiverEngine::builder(config)
                .resume_replay_bookmark("owner", 81)
                .build()
                .await
                .unwrap();
            assert_eq!(resumed.replay_wal_accepted_end().unwrap(), accepted);
            resumed.flush().await.unwrap();
            assert_eq!(
                resumed
                    .segment_store()
                    .bundle_count(SegmentSeq::new(0))
                    .unwrap(),
                1
            );
        }
    }

    /// Scenario: A rotated WAL is aliased by a hard link or a noncanonical numeric name while the active file contains speculative bytes.
    /// Guarantees: Resume rejects the inventory before trimming the active tail or removing the rotation.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn aliased_wal_preserves_speculative_tail_on_failed_open() {
        use std::io::Write;
        for hard_link in [false, true] {
            let parent = tempdir().unwrap();
            let mut config = QuiverConfig::builder()
                .data_dir(parent.path().join("store"))
                .build()
                .unwrap();
            config.wal.rotation_target_bytes = NonZeroU64::MIN;
            config.segment.max_open_duration = Duration::MAX;
            let engine = QuiverEngine::builder(config.clone())
                .create_replay_bookmark("owner", 85)
                .build()
                .await
                .unwrap();
            engine.ingest(&DummyBundle::new()).await.unwrap();
            drop(engine);
            let active = wal_path(&config);
            let rotation = active.with_extension("wal.1");
            let previous = fs::read(&rotation).unwrap();
            if hard_link {
                fs::hard_link(&rotation, parent.path().join("alias")).unwrap();
            } else {
                fs::rename(&rotation, active.with_extension("wal.01")).unwrap();
            }
            fs::OpenOptions::new()
                .append(true)
                .open(&active)
                .unwrap()
                .write_all(b"speculative")
                .unwrap();
            let speculative = fs::read(&active).unwrap();
            assert!(
                QuiverEngine::builder(config)
                    .resume_replay_bookmark("owner", 85)
                    .build()
                    .await
                    .is_err()
            );
            assert_eq!(fs::read(&active).unwrap(), speculative);
            assert_eq!(
                fs::read(if hard_link {
                    rotation
                } else {
                    active.with_extension("wal.01")
                })
                .unwrap(),
                previous
            );
        }
    }

    /// Scenario: A crash leaves no active header after rotation; the only copy of an admitted frame fails CRC in the rotated file.
    /// Guarantees: Failed recovery neither creates the replacement header nor removes the rotation. Restoring the frame permits normal recovery and purge.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn validates_required_rotation_before_repairing_active() {
        let parent = tempdir().unwrap();
        let mut config = QuiverConfig::builder()
            .data_dir(parent.path().join("store"))
            .build()
            .unwrap();
        config.wal.rotation_target_bytes = NonZeroU64::MIN;
        config.segment.max_open_duration = Duration::MAX;
        let engine = QuiverEngine::builder(config.clone())
            .create_replay_bookmark("owner", 82)
            .build()
            .await
            .unwrap();
        engine.ingest(&DummyBundle::new()).await.unwrap();
        drop(engine);
        let wal = wal_path(&config);
        fs::remove_file(&wal).unwrap();
        let rotation = wal.with_extension("wal.1");
        let original = parent.path().join("original");
        fs::rename(&rotation, &original).unwrap();
        let mut bytes = fs::read(&original).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(&rotation, &bytes).unwrap();
        assert!(
            QuiverEngine::builder(config.clone())
                .resume_replay_bookmark("owner", 82)
                .build()
                .await
                .is_err()
        );
        assert!(!wal.exists());
        assert_eq!(fs::read(&rotation).unwrap(), bytes);
        fs::remove_file(&rotation).unwrap();
        fs::rename(original, &rotation).unwrap();
        let resumed = QuiverEngine::builder(config)
            .resume_replay_bookmark("owner", 82)
            .build()
            .await
            .unwrap();
        resumed.flush().await.unwrap();
        assert!(wal.is_file());
        assert!(!rotation.exists());
        assert_eq!(
            resumed
                .segment_store()
                .bundle_count(SegmentSeq::new(0))
                .unwrap(),
            1
        );
    }

    /// Scenario: A different regular file occupies the next rotation name immediately before an admitted group crosses the rotation target.
    /// Guarantees: Rotation never overwrites that file. Reopening after the conflict is resolved recovers the already accepted group without resubmission.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn rotation_refuses_unexpected_destination() {
        let parent = tempdir().unwrap();
        let mut config = QuiverConfig::builder()
            .data_dir(parent.path().join("store"))
            .build()
            .unwrap();
        config.wal.rotation_target_bytes = NonZeroU64::MIN;
        let engine = QuiverEngine::builder(config.clone())
            .create_replay_bookmark("owner", 83)
            .build()
            .await
            .unwrap();
        let dest = wal_path(&config).with_extension("wal.1");
        fs::write(&dest, b"foreign").unwrap();
        assert!(engine.ingest(&DummyBundle::new()).await.is_err());
        assert_eq!(fs::read(&dest).unwrap(), b"foreign");
        drop(engine);
        fs::remove_file(dest).unwrap();
        let resumed = QuiverEngine::builder(config)
            .resume_replay_bookmark("owner", 83)
            .build()
            .await
            .unwrap();
        resumed.flush().await.unwrap();
        assert_eq!(
            resumed
                .segment_store()
                .bundle_count(SegmentSeq::new(0))
                .unwrap(),
            1
        );
    }

    /// Scenario: A segment-only bookmarked store is created and reopened with an unrelated artifact at the conventional WAL location.
    /// Guarantees: Neither provisioning nor resume initializes or repairs a WAL for a mode whose recovery authority is exclusively segments.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn segment_only_replay_never_opens_wal() {
        let parent = tempdir().unwrap();
        let config = QuiverConfig::builder()
            .data_dir(parent.path().join("store"))
            .durability(DurabilityMode::SegmentOnly)
            .build()
            .unwrap();
        drop(
            QuiverEngine::builder(config.clone())
                .create_replay_bookmark("owner", 84)
                .build()
                .await
                .unwrap(),
        );
        let dir = config.data_dir.join("wal");
        assert!(!dir.exists());
        fs::write(&dir, b"leave alone").unwrap();
        let engine = QuiverEngine::builder(config)
            .resume_replay_bookmark("owner", 84)
            .build()
            .await
            .unwrap();
        engine.ingest(&DummyBundle::new()).await.unwrap();
        engine.flush().await.unwrap();
        assert_eq!(engine.replay_finalized_end(), Some(SegmentSeq::new(1)));
        assert_eq!(fs::read(dir).unwrap(), b"leave alone");
    }

    /// Scenario: The segments directory is replaced after WAL admission but before segment finalization.
    /// Guarantees: Neither directory receives a misdirected segment and restoring the original lets the admitted tail publish exactly once.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn replaced_segment_directory_fences_finalization() {
        let parent = tempdir().unwrap();
        let config = QuiverConfig::builder()
            .data_dir(parent.path().join("store"))
            .segment(SegmentConfig {
                max_open_duration: Duration::MAX,
                ..Default::default()
            })
            .build()
            .unwrap();
        let dir = segment_dir(&config);
        let original = parent.path().join("original");
        let engine = QuiverEngine::builder(config.clone())
            .create_replay_bookmark("owner", 77)
            .build()
            .await
            .unwrap();
        engine.ingest(&DummyBundle::with_rows(3)).await.unwrap();
        let accepted = engine.replay_wal_accepted_end().unwrap();
        fs::rename(&dir, &original).unwrap();
        fs::create_dir(&dir).unwrap();
        assert!(engine.flush().await.is_err());
        assert_eq!(engine.replay_finalized_end(), Some(SegmentSeq::new(0)));
        assert!(fs::read_dir(&dir).unwrap().next().is_none());
        assert!(fs::read_dir(&original).unwrap().next().is_none());
        drop(engine);
        fs::remove_dir(&dir).unwrap();
        fs::rename(original, dir).unwrap();
        let engine = QuiverEngine::builder(config)
            .resume_replay_bookmark("owner", 77)
            .build()
            .await
            .unwrap();
        assert_eq!(engine.replay_wal_accepted_end().unwrap(), accepted);
        engine.flush().await.unwrap();
        assert_eq!(
            engine
                .segment_store()
                .bundle_count(SegmentSeq::new(0))
                .unwrap(),
            1
        );
        assert_eq!(engine.replay_finalized_end(), Some(SegmentSeq::new(1)));
    }

    /// Scenario: On restart a required segment is a linked regular file or the speculative tail is a symlink.
    /// Guarantees: Both buffered and mmap recovery reject aliases before discarding the speculative file or repairing WAL bytes.
    #[cfg(unix)]
    #[tokio::test]
    async fn linked_segments_preserve_startup_evidence() {
        use std::{io::Write, os::unix::fs::symlink};
        for mode in [
            SegmentReadMode::Standard,
            #[cfg(feature = "mmap")]
            SegmentReadMode::Mmap,
        ] {
            for link_tail in [false, true] {
                let parent = tempdir().unwrap();
                let config = QuiverConfig::builder()
                    .data_dir(parent.path().join("store"))
                    .read_mode(mode)
                    .build()
                    .unwrap();
                let engine = QuiverEngine::builder(config.clone())
                    .create_replay_bookmark("owner", 17)
                    .build()
                    .await
                    .unwrap();
                engine.ingest(&DummyBundle::new()).await.unwrap();
                engine.flush().await.unwrap();
                let required = engine.segment_path(SegmentSeq::new(0));
                let tail = engine.segment_path(SegmentSeq::new(1));
                drop(engine);
                let outside = parent.path().join("other");
                if link_tail {
                    fs::write(&outside, b"partial").unwrap();
                    symlink(&outside, &tail).unwrap();
                } else {
                    fs::hard_link(&required, &outside).unwrap();
                    fs::write(&tail, b"partial").unwrap();
                }
                let wal = wal_path(&config);
                fs::OpenOptions::new()
                    .append(true)
                    .open(&wal)
                    .unwrap()
                    .write_all(b"speculative")
                    .unwrap();
                let previous = fs::read(&wal).unwrap();
                assert!(
                    QuiverEngine::builder(config)
                        .resume_replay_bookmark("owner", 17)
                        .build()
                        .await
                        .is_err()
                );
                assert_eq!(fs::read(wal).unwrap(), previous);
                assert_eq!(fs::read(tail).unwrap(), b"partial");
                assert!(required.is_file());
            }
        }
    }

    /// Scenario: All finalized input has been released and a crash leaves an unpublished partial segment at the next sequence.
    /// Guarantees: Reopen discards only the uncommitted tail and continues at the durable sequence, even with no subscribers.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn replay_bookmark_preserves_end_after_full_cleanup() {
        let parent = tempdir().expect("store parent");
        let config = QuiverConfig::builder()
            .data_dir(parent.path().join("store"))
            .durability(DurabilityMode::SegmentOnly)
            .build()
            .expect("config");
        let engine = QuiverEngine::builder(config.clone())
            .create_replay_bookmark("owner", 4)
            .build()
            .await
            .expect("create");
        engine
            .ingest(&DummyBundle::with_rows(4))
            .await
            .expect("ingest");
        engine.flush().await.expect("commit zero");
        engine
            .advance_replay_bookmark(SegmentSeq::new(1))
            .await
            .expect("release zero");
        assert_eq!(engine.cleanup_completed_segments().expect("cleanup"), 1);
        let unpublished = engine.segment_path(SegmentSeq::new(1));
        drop(engine);
        fs::write(&unpublished, b"partial segment").expect("inject interrupted finalize");
        let engine = QuiverEngine::builder(config)
            .resume_replay_bookmark("owner", 4)
            .build()
            .await
            .expect("recover empty suffix");
        assert!(!unpublished.exists());
        engine
            .ingest(&DummyBundle::with_rows(2))
            .await
            .expect("ingest");
        engine.flush().await.expect("commit one");
        assert_eq!(
            engine.segment_store().segment_sequences(),
            vec![SegmentSeq::new(1)]
        );
    }
    /// Scenario: The bookmark's temporary record cannot be written while releasing a finalized segment.
    /// Guarantees: Neither live cleanup nor reopening treats a failed advance as permission to delete the segment.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn failed_replay_advance_preserves_old_floor() {
        let parent = tempdir().expect("store parent");
        let root = parent.path().join("store");
        let config = QuiverConfig::builder()
            .data_dir(&root)
            .durability(DurabilityMode::SegmentOnly)
            .build()
            .expect("config");
        let engine = QuiverEngine::builder(config.clone())
            .create_replay_bookmark("owner", 1)
            .build()
            .await
            .expect("create");
        engine
            .ingest(&DummyBundle::with_rows(3))
            .await
            .expect("ingest");
        engine.flush().await.expect("commit segment");
        let temp = root.join("quiver.replay").join("bookmark.tmp");
        fs::create_dir(&temp).expect("prevent temporary file creation");
        assert!(
            engine
                .advance_replay_bookmark(SegmentSeq::new(1))
                .await
                .is_err()
        );
        assert_eq!(engine.cleanup_completed_segments().expect("cleanup"), 0);
        assert!(
            engine.ingest(&DummyBundle::new()).await.is_err(),
            "reopen required"
        );
        drop(engine);
        fs::remove_dir(temp).expect("repair fault");
        let engine = QuiverEngine::builder(config)
            .resume_replay_bookmark("owner", 1)
            .build()
            .await
            .expect("resume");
        assert_eq!(engine.replay_keep_from(), Some(SegmentSeq::new(0)));
        assert_eq!(
            engine.segment_store().segment_sequences(),
            vec![SegmentSeq::new(0)]
        );
    }

    /// Scenario: Recovery finds a covered rotation, an old unfinalized WAL bundle, and a complete segment whose publication failed.
    /// Guarantees: Only the admitted tail is rebuilt, independent of max_age, and a second restart delivers no extra copy.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn bookmarked_wal_recovers_only_unfinalized_admissions() {
        use crate::subscriber::BundleIndex;
        let parent = tempdir().expect("store parent");
        let root = parent.path().join("store");
        let config = QuiverConfig::builder()
            .data_dir(&root)
            .wal(WalConfig {
                rotation_target_bytes: NonZeroU64::MIN,
                ..Default::default()
            })
            .segment(SegmentConfig {
                max_open_duration: Duration::MAX,
                ..Default::default()
            })
            .retention(RetentionConfig {
                max_age: Some(Duration::from_secs(60)),
            })
            .build()
            .expect("config");
        let builder = || QuiverEngine::builder(config.clone());
        let engine = builder()
            .create_replay_bookmark("owner", 21)
            .build()
            .await
            .expect("create");
        engine
            .ingest(&DummyBundle::with_rows(3))
            .await
            .expect("admit first");
        let first_rotation = root.join("wal").join("quiver.wal.1");
        let covered_bytes = fs::read(&first_rotation).expect("retired WAL file");
        engine.flush().await.expect("publish first segment");
        engine
            .ingest(&TimestampedBundle::with_rows_and_time(7, UNIX_EPOCH))
            .await
            .expect("admit old input");
        let unfinished = engine.segment_path(SegmentSeq::new(1));
        let temp = root.join("quiver.replay").join("bookmark.tmp");
        fs::create_dir(&temp).expect("prevent segment coverage publication");
        assert!(
            engine.flush().await.is_err(),
            "segment alone cannot advance coverage"
        );
        assert!(unfinished.is_file());
        drop(engine);
        fs::remove_dir(temp).expect("remove publication fault");
        fs::write(first_rotation, covered_bytes).expect("simulate crash before purge");
        let engine = builder()
            .resume_replay_bookmark("owner", 21)
            .build()
            .await
            .expect("recover");
        assert_eq!(engine.open_segment.lock().bundle_count(), 1);
        assert!(!unfinished.exists());
        engine.flush().await.expect("publish recovered tail");
        drop(engine);
        let engine = builder()
            .resume_replay_bookmark("owner", 21)
            .build()
            .await
            .expect("second recovery");
        assert_eq!(engine.open_segment.lock().bundle_count(), 0);
        assert_eq!(
            engine.segment_store().segment_sequences(),
            [SegmentSeq::new(0), SegmentSeq::new(1)]
        );
        for (seq, rows) in [(0, 3), (1, 7)] {
            let bundle = engine
                .segment_store()
                .read_bundle(BundleRef::new(SegmentSeq::new(seq), BundleIndex::new(0)))
                .expect("read pinned bundle");
            assert_eq!(
                bundle.payload(SlotId::new(0)),
                Some(&DummyBundle::with_rows(rows).batch)
            );
        }
    }

    /// Scenario: A group synced both WAL frames but could not publish their single acceptance record.
    /// Guarantees: The live store refuses further writes; restart trims the entire speculative group while retaining preceding admissions.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn failed_wal_admission_never_leaks_into_replayed_segment() {
        use crate::subscriber::BundleIndex;
        let parent = tempdir().expect("store parent");
        let root = parent.path().join("store");
        let config = QuiverConfig::builder()
            .data_dir(&root)
            .segment(SegmentConfig {
                max_open_duration: Duration::MAX,
                ..Default::default()
            })
            .build()
            .expect("config");
        let builder = || QuiverEngine::builder(config.clone());
        let engine = builder()
            .create_replay_bookmark("owner", 22)
            .build()
            .await
            .expect("create");
        engine
            .ingest(&DummyBundle::with_rows(4))
            .await
            .expect("admit first");
        let path = wal_path(&config);
        let length = fs::metadata(&path).expect("WAL").len();
        let temp = root.join("quiver.replay").join("bookmark.tmp");
        fs::create_dir(&temp).expect("block metadata replacement");
        let speculative = [DummyBundle::with_rows(8), DummyBundle::with_rows(2)];
        assert!(engine.ingest_group(&speculative).await.is_err());
        assert!(
            fs::metadata(&path)
                .expect("WAL with speculative frame")
                .len()
                > length
        );
        assert!(
            engine.flush().await.is_err(),
            "cannot publish unaccepted bundle"
        );
        drop(engine);
        fs::remove_dir(temp).expect("remove fault");
        let segment_only = QuiverConfig {
            durability: DurabilityMode::SegmentOnly,
            ..config.clone()
        };
        assert!(
            QuiverEngine::builder(segment_only)
                .resume_replay_bookmark("owner", 22)
                .build()
                .await
                .is_err(),
            "a mode change cannot discard an accepted WAL tail"
        );
        let engine = builder()
            .resume_replay_bookmark("owner", 22)
            .build()
            .await
            .expect("recover");
        assert_eq!(fs::metadata(&path).expect("trimmed WAL").len(), length);
        engine.flush().await.expect("finalize recovered frame");
        let store = engine.segment_store();
        assert_eq!(
            store
                .bundle_count(SegmentSeq::new(0))
                .expect("bundle count"),
            1
        );
        let recovered = store
            .read_bundle(BundleRef::new(SegmentSeq::new(0), BundleIndex::new(0)))
            .expect("recovered frame");
        assert_eq!(
            recovered.payload(SlotId::new(0)),
            Some(&DummyBundle::with_rows(4).batch)
        );
    }

    /// Scenario: The caller drops an ingest_group future after handing both bundles to the WAL worker.
    /// Guarantees: A concurrent flush waits for the entire admission and recovery sees both bundles exactly once.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn cancelled_wait_does_not_cancel_wal_admission() {
        use std::future::{Future, poll_fn};
        use std::task::Poll;
        let parent = tempdir().expect("store parent");
        let config = QuiverConfig::default().with_data_dir(parent.path().join("store"));
        let builder = || QuiverEngine::builder(config.clone());
        let engine = builder()
            .create_replay_bookmark("owner", 23)
            .build()
            .await
            .expect("create");
        {
            let bundles = [DummyBundle::with_rows(3), DummyBundle::with_rows(5)];
            let mut ingest = std::pin::pin!(engine.ingest_group(&bundles));
            // On the current-thread runtime the first poll can enqueue the
            // admission worker, but cannot run it before yielding.
            poll_fn(|cx| {
                assert!(ingest.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            assert_eq!(engine.open_segment.lock().bundle_count(), 2);
        }
        engine
            .flush()
            .await
            .expect("publish after the in-flight admission");
        drop(engine);
        let engine = builder()
            .resume_replay_bookmark("owner", 23)
            .build()
            .await
            .expect("recover");
        assert_eq!(engine.open_segment.lock().bundle_count(), 0);
        assert_eq!(
            engine
                .segment_store()
                .bundle_count(SegmentSeq::new(0))
                .expect("finalized group"),
            2
        );
        assert_eq!(engine.segment_store().segment_count(), 1);
    }

    /// Scenario: A group contains conflicting schemas or a duplicate slot, and valid groups are admitted before restart.
    /// Guarantees: Validation leaves no partial group or receipt gap; the store stays writable and replays accepted bundles in order.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn group_receipts_cover_only_accepted_bundles() {
        use crate::subscriber::BundleIndex;
        let parent = tempdir().expect("store parent");
        let config = QuiverConfig::builder()
            .data_dir(parent.path().join("store"))
            .segment(SegmentConfig {
                max_open_duration: Duration::MAX,
                ..Default::default()
            })
            .build()
            .expect("config");
        let builder = || QuiverEngine::builder(config.clone());
        let engine = builder()
            .create_replay_bookmark("owner", 24)
            .build()
            .await
            .expect("create");
        let mut conflict = DummyBundle::new();
        conflict.batch = arrow_array::RecordBatch::new_empty(Arc::new(Schema::empty()));
        assert!(matches!(
            engine
                .ingest_group(&[DummyBundle::with_rows(4), conflict])
                .await,
            Err(QuiverError::Segment {
                source: SegmentError::InvalidFormat { .. }
            })
        ));
        let first = engine
            .ingest_group(&[DummyBundle::with_rows(3), DummyBundle::with_rows(7)])
            .await
            .expect("first group");
        let mut bad = DummyBundle::with_rows(8);
        bad.descriptor.slots.push(bad.descriptor.slots[0].clone());
        assert!(
            engine
                .ingest_group(&[DummyBundle::with_rows(4), bad])
                .await
                .is_err()
        );
        assert!(engine.ingest_group::<DummyBundle>(&[]).await.is_err());
        let second = engine
            .ingest_group(&[DummyBundle::with_rows(2), DummyBundle::with_rows(5)])
            .await
            .expect("second group");
        assert_eq!((first.start, first.end), (0, second.start));
        assert!(second.end > second.start);
        drop(engine);

        let engine = builder()
            .resume_replay_bookmark("owner", 24)
            .build()
            .await
            .expect("recover");
        engine.flush().await.expect("publish recovered groups");
        let store = engine.segment_store();
        let seq = SegmentSeq::new(0);
        assert_eq!(store.bundle_count(seq).expect("bundle count"), 4);
        for (i, n) in [3, 7, 2, 5].into_iter().enumerate() {
            let recovered = store
                .read_bundle(BundleRef::new(seq, BundleIndex::new(i as u32)))
                .expect("read bundle");
            assert_eq!(
                recovered.payload(SlotId::new(0)),
                Some(&DummyBundle::with_rows(n).batch)
            );
        }
        let next = engine
            .ingest_group(&[DummyBundle::with_rows(1)])
            .await
            .expect("continue after restart");
        assert_eq!(next.start, second.end);
    }

    /// Scenario: The shared budget has room for both frames in a group but not the new WAL header required by rotation.
    /// Guarantees: Rotation charges the actual growth; insufficient headroom backpressures the whole group until a gapless retry fits.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn group_budget_includes_rotation_header() {
        let parent = tempdir().expect("store parent");
        let config = QuiverConfig::builder()
            .data_dir(parent.path().join("store"))
            .wal(WalConfig {
                rotation_target_bytes: NonZeroU64::MIN,
                ..Default::default()
            })
            .segment(SegmentConfig {
                max_open_duration: Duration::MAX,
                ..Default::default()
            })
            .build()
            .expect("config");
        let path = wal_path(&config);
        let budget = Arc::new(
            DiskBudget::for_config(256 << 20, &config, RetentionPolicy::Backpressure)
                .expect("valid WAL and segment headroom"),
        );
        let engine = QuiverEngine::builder(config)
            .with_budget(Arc::clone(&budget))
            .create_replay_bookmark("owner", 25)
            .build()
            .await
            .expect("create");
        let group = [DummyBundle::with_rows(2), DummyBundle::with_rows(5)];
        let initial = budget.used();
        let first = engine.ingest_group(&group).await.expect("admit and rotate");
        let frames = first.end - first.start;
        let header = fs::metadata(path).expect("replacement WAL").len();
        assert_eq!(budget.used() - initial, frames + header);
        engine.flush().await.expect("cover first group");
        let other_usage = budget.soft_cap_headroom() - frames;
        budget.add(other_usage);
        assert!(
            engine
                .ingest_group(&group)
                .await
                .expect_err("needs header")
                .is_at_capacity()
        );
        budget.remove(other_usage);
        let retry = engine
            .ingest_group(&group)
            .await
            .expect("freed shared budget");
        assert_eq!(retry, first.end..first.end + frames);
    }

    /// Scenario: Only one small control frame fits below the disk watermark; an ordinary frame of the same size and an oversized control are submitted first.
    /// Guarantees: Only the bounded control is admitted, at the exact byte limit, without borrowing segment-finalization headroom or consuming offsets on rejection.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn only_bounded_controls_spend_the_reserved_bytes() {
        let parent = tempdir().unwrap();
        let config = QuiverConfig::builder()
            .data_dir(parent.path().join("store"))
            .segment(SegmentConfig {
                max_open_duration: Duration::MAX,
                ..Default::default()
            })
            .build()
            .unwrap();
        let budget = Arc::new(
            DiskBudget::for_config(256 << 20, &config, RetentionPolicy::Backpressure).unwrap(),
        );
        let engine = QuiverEngine::builder(config)
            .with_budget(Arc::clone(&budget))
            .with_control_reserve(NonZeroU64::new(4096).unwrap())
            .create_replay_bookmark("owner", 28)
            .build()
            .await
            .unwrap();
        let bundle = DummyBundle::with_rows(3);
        let first = engine
            .ingest_group(std::slice::from_ref(&bundle))
            .await
            .unwrap();
        engine.flush().await.unwrap();
        let frame = first.end - first.start;
        budget.add(budget.soft_cap_headroom() - frame);
        assert!(engine.ingest(&bundle).await.unwrap_err().is_at_capacity());
        assert!(
            engine
                .ingest_control(&DummyBundle::with_rows(2048))
                .await
                .is_err()
        );
        assert_eq!(engine.replay_wal_accepted_end().unwrap(), first.end);
        assert_eq!(
            engine.ingest_control(&bundle).await.unwrap(),
            first.end..first.end + frame
        );
        assert_eq!(budget.used(), budget.soft_cap());
        assert!(
            engine
                .ingest_control(&bundle)
                .await
                .unwrap_err()
                .is_at_capacity()
        );
    }

    // Schema strings occur once in each WAL stream but again in the IPC
    // file footer. Small Arrow buffers therefore understate these segments.
    fn metadata_heavy_bundle(seed: u8) -> DummyBundleWithFingerprint {
        let mut bundle = DummyBundleWithFingerprint::new([seed; 32], 2);
        let schema = bundle
            .batch
            .schema_ref()
            .as_ref()
            .clone()
            .with_metadata(HashMap::from([(
                "description".into(),
                format!("{seed:02x}").repeat(4096),
            )]));
        bundle.batch =
            arrow_array::RecordBatch::try_new(Arc::new(schema), bundle.batch.columns().to_vec())
                .unwrap();
        bundle
    }

    fn one_encoded_bundle_config(dir: &Path) -> QuiverConfig {
        let mut one = OpenSegment::new();
        let _ = one.append(&metadata_heavy_bundle(1)).unwrap();
        assert!(SegmentWriter::certify_size(&mut one, 1 << 20).unwrap());
        QuiverConfig::builder()
            .data_dir(dir.join("store"))
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(one.certified_bytes.unwrap()).unwrap(),
                max_open_duration: Duration::MAX,
                ..Default::default()
            })
            .build()
            .unwrap()
    }

    /// Scenario: Two schema-heavy frames fit the WAL group and Arrow buffer limits, but only one fits in the final segment.
    /// Guarantees: The pair is rejected before acceptance. Separate submissions roll, replay in order and fit the physical target.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn encoded_size_gates_the_whole_reserved_group() {
        let dir = tempdir().unwrap();
        let config = one_encoded_bundle_config(dir.path());
        let open = || {
            QuiverEngine::builder(config.clone())
                .with_control_reserve(NonZeroU64::new(4096).unwrap())
        };
        let engine = open()
            .create_replay_bookmark("owner", 29)
            .build()
            .await
            .unwrap();
        let pair = [metadata_heavy_bundle(1), metadata_heavy_bundle(2)];
        assert!(
            matches!(engine.ingest_group(&pair).await, Err(QuiverError::InvalidConfig { message }) if message.contains("encoded segment"))
        );
        assert_eq!(engine.replay_wal_accepted_end().unwrap(), 0);
        for bundle in &pair {
            engine.ingest(bundle).await.unwrap();
        }
        assert_eq!(engine.segment_store().segment_count(), 1);
        drop(engine);
        let engine = open()
            .resume_replay_bookmark("owner", 29)
            .build()
            .await
            .unwrap();
        engine.flush().await.unwrap();
        for (i, bundle) in pair.iter().enumerate() {
            let seq = SegmentSeq::new(i as u64);
            assert!(
                engine.segment_store().segment_file_size(seq).unwrap()
                    <= config.segment.target_size_bytes.get()
            );
            let row = engine
                .segment_store()
                .read_bundle(BundleRef::new(seq, crate::BundleIndex::new(0)))
                .unwrap();
            assert_eq!(row.payload(SlotId::new(0)), Some(&bundle.batch));
        }
    }

    /// Scenario: Enabling a reserve on an existing store finds an accepted WAL tail whose combined IPC files exceed one target.
    /// Guarantees: A tight budget stops recovery before publication and preserves the WAL; sufficient spare space recovers both frames as one segment.
    #[tokio::test]
    #[cfg_attr(not(unix), ignore = "requires directory locking and fsync")]
    async fn oversized_accepted_tail_requires_real_spare_capacity() {
        let dir = tempdir().unwrap();
        let mut config = one_encoded_bundle_config(dir.path());
        let engine = QuiverEngine::builder(config.clone())
            .create_replay_bookmark("owner", 30)
            .build()
            .await
            .unwrap();
        let pair = [metadata_heavy_bundle(1), metadata_heavy_bundle(2)];
        let receipt = engine.ingest_group(&pair).await.unwrap();
        drop(engine);
        let wal = wal_path(&config);
        let accepted_bytes = fs::read(&wal).unwrap();
        config.segment.max_stream_count = 1;
        let open = || {
            QuiverEngine::builder(config.clone())
                .with_control_reserve(NonZeroU64::new(4096).unwrap())
                .resume_replay_bookmark("owner", 30)
        };
        let tight = Arc::new(
            DiskBudget::for_config(256 << 20, &config, RetentionPolicy::Backpressure).unwrap(),
        );
        tight.add(tight.soft_cap() - accepted_bytes.len() as u64);
        assert!(
            matches!(open().with_budget(tight).build().await, Err(QuiverError::InvalidConfig { message }) if message.contains("accepted WAL tail"))
        );
        assert_eq!(fs::read(wal).unwrap(), accepted_bytes);
        let engine = open().build().await.unwrap();
        assert_eq!(engine.replay_wal_accepted_end().unwrap(), receipt.end);
        assert_eq!(engine.segment_store().segment_count(), 0);
        engine.flush().await.unwrap();
        assert_eq!(
            engine
                .segment_store()
                .bundle_count(SegmentSeq::new(0))
                .unwrap(),
            2
        );
    }

    /// Scenario: A numeric segment path cannot be read as a regular file during startup.
    /// Guarantees: Directory discovery errors stop open rather than admitting data with an incomplete inventory.
    #[tokio::test]
    async fn startup_rejects_unreadable_segment_inventory() {
        let dir = tempdir().expect("tempdir");
        let config = QuiverConfig::default().with_data_dir(dir.path());
        let path = segment_dir(&config).join("0000000000000042.qseg");
        fs::create_dir_all(&path).expect("directory in place of segment");
        let err = QuiverEngine::open(config, test_budget())
            .await
            .expect_err("incomplete inventory");
        assert!(err.to_string().contains("0000000000000042.qseg"), "{err}");
        assert!(path.is_dir());
    }

    /// Scenario: An expired finalized segment fails whole-file validation at startup.
    /// Guarantees: Startup warns, deletes the file, and reports only the trusted segment loss.
    #[tokio::test]
    async fn startup_deletes_expired_corrupt_segment_without_item_totals() {
        let dir = tempdir().expect("tempdir");
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(100).unwrap(),
            ..Default::default()
        };

        {
            let config = QuiverConfig::builder()
                .data_dir(dir.path())
                .segment(segment_config.clone())
                .read_mode(SegmentReadMode::Standard)
                .build()
                .expect("config");
            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine");
            engine
                .ingest(&DummyBundle::with_rows(50))
                .await
                .expect("ingest");
            engine.flush().await.expect("flush");
        }

        let segment_path = fs::read_dir(dir.path().join("segments"))
            .expect("read segments")
            .map(|entry| entry.expect("entry").path())
            .find(|path| path.extension().is_some_and(|ext| ext == "qseg"))
            .expect("segment file");
        let segment_metadata = fs::metadata(&segment_path).expect("metadata");
        let segment_bytes = segment_metadata.len();
        let original_permissions = segment_metadata.permissions();
        if original_permissions.readonly() {
            let mut writable = original_permissions.clone();
            #[allow(clippy::permissions_set_readonly_false)]
            writable.set_readonly(false);
            fs::set_permissions(&segment_path, writable).expect("make writable");
        }
        let mut bytes = fs::read(&segment_path).expect("read segment");
        bytes[0] ^= 0xFF;
        fs::write(&segment_path, bytes).expect("corrupt segment payload");
        if original_permissions.readonly() {
            fs::set_permissions(&segment_path, original_permissions).expect("restore permissions");
        }
        backdate_segment_files(dir.path(), Duration::from_secs(1));

        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(segment_config)
            .retention(RetentionConfig {
                max_age: Some(Duration::from_millis(10)),
            })
            .build()
            .expect("config");
        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine");

        assert!(
            !segment_path.exists(),
            "corrupt expired segment should be deleted"
        );
        assert_eq!(
            engine.retention_loss_snapshot().expired,
            RetentionLossCounts {
                segments: 1,
                bundles: 0,
                items: 0,
                bytes: 0,
                reclaimed_bytes: segment_bytes,
            }
        );
    }

    /// Test that startup scan deletes only expired segments, keeping fresh ones.
    ///
    /// This verifies `scan_existing_with_max_age()` correctly filters segments
    /// by age - deleting old ones while loading recent ones.
    #[tokio::test]
    async fn startup_preserves_fresh_segments_deletes_expired() {
        let dir = tempdir().expect("tempdir");

        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(100).unwrap(),
            ..Default::default()
        };

        // Phase 1: Create initial segments
        let old_segments_created;
        {
            let config = QuiverConfig::builder()
                .data_dir(dir.path())
                .segment(segment_config.clone())
                .build()
                .expect("config");

            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine");

            // Create some segments
            for _ in 0..3 {
                let bundle = DummyBundle::with_rows(50);
                engine.ingest(&bundle).await.expect("ingest");
            }
            engine.flush().await.expect("flush");

            old_segments_created = engine.segment_store().segment_count();
            assert!(
                old_segments_created >= 1,
                "should create at least one segment"
            );
        }

        // Backdate old segment files far into the past so they are unambiguously
        // older than `max_age` below, regardless of CI timing jitter
        // (may take >1s between phases, which previously caused fresh
        // segments to also appear expired and made this test flaky).
        backdate_segment_files(dir.path(), Duration::from_secs(3600));

        // Phase 2: Create fresh segments
        let total_segments;
        {
            let config = QuiverConfig::builder()
                .data_dir(dir.path())
                .segment(segment_config.clone())
                .build()
                .expect("config");

            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine");

            // Create more segments (these will be fresh)
            for _ in 0..2 {
                let bundle = DummyBundle::with_rows(50);
                engine.ingest(&bundle).await.expect("ingest");
            }
            engine.flush().await.expect("flush");

            total_segments = engine.segment_store().segment_count();
            assert!(
                total_segments > old_segments_created,
                "should have created additional segments"
            );
        }

        // Phase 3: Reopen with a max_age large enough that fresh segments
        // written in Phase 2 cannot appear expired due to CI timing jitter,
        // but small enough that the backdated old segments (1 hour old) do.
        let config_with_max_age = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(segment_config)
            .retention(RetentionConfig {
                max_age: Some(Duration::from_secs(60)),
            })
            .build()
            .expect("config");

        let engine3 = QuiverEngine::open(config_with_max_age, test_budget())
            .await
            .expect("engine");

        // Only the fresh segments should remain
        let remaining = engine3.segment_store().segment_count();
        assert!(
            remaining > 0,
            "some fresh segments should remain after startup"
        );
        assert!(
            remaining < total_segments,
            "some old segments should have been deleted: remaining={}, total={}",
            remaining,
            total_segments
        );
    }

    /// Scenario: Finalized segments exceed max_age retention while no DropOldest eviction occurs.
    /// Guarantees: Runtime expiry increments dedicated segment and bundle counters without affecting DropOldest counters.
    #[tokio::test]
    async fn expired_bundles_counter_is_separate() {
        let dir = tempdir().expect("tempdir");

        let retention = RetentionConfig {
            max_age: Some(Duration::from_secs(1)),
        };
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(100).unwrap(),
                ..Default::default()
            })
            .retention(retention)
            .build()
            .expect("config");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine");

        // Initially both counters should be zero
        assert_eq!(engine.force_dropped_bundles(), 0);
        assert_eq!(engine.expired_segments(), 0);
        assert_eq!(engine.expired_bundles(), 0);

        // Ingest data to create segments
        for _ in 0..3 {
            let bundle = DummyBundle::with_rows(50);
            engine.ingest(&bundle).await.expect("ingest");
        }
        engine.flush().await.expect("flush");

        let initial_segment_count = engine.segment_store().segment_count();
        assert!(
            initial_segment_count >= 1,
            "should have at least one segment"
        );

        // Backdate segments so they appear older than max_age
        engine
            .segment_store()
            .backdate_all_segments(Duration::from_secs(2));

        // Cleanup expired segments
        let expired_count = engine.cleanup_expired_segments().expect("cleanup");
        assert!(expired_count > 0, "should have expired some segments");

        // Expiry counters should be incremented, force_dropped_bundles should still be zero.
        assert_eq!(
            engine.force_dropped_bundles(),
            0,
            "force_dropped_bundles should not be affected by expired segments"
        );
        assert_eq!(
            engine.expired_segments(),
            expired_count as u64,
            "expired_segments should match the segments removed by expiry"
        );
        assert!(
            engine.expired_bundles() > 0,
            "expired_bundles should be incremented"
        );
    }

    /// Test that startup expiry restores subscriber progress before accounting.
    ///
    /// Resolved bundles must not be charged as logical loss, and restored
    /// subscribers must not retain references to deleted segments.
    #[tokio::test]
    async fn startup_expired_segments_force_completed_in_registry() {
        let dir = tempdir().expect("tempdir");

        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(100).unwrap(),
            ..Default::default()
        };

        // Phase 1: Create segments, register a subscriber, consume some bundles,
        // then flush progress to disk.
        let sub_id = SubscriberId::new("test-sub").expect("valid id");
        {
            let config = QuiverConfig::builder()
                .data_dir(dir.path())
                .segment(segment_config.clone())
                .build()
                .expect("config");

            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine");

            // Ingest data to create segments
            for _ in 0..5 {
                let bundle = DummyBundle::with_rows(50);
                engine.ingest(&bundle).await.expect("ingest");
            }
            engine.flush().await.expect("flush");

            let segment_count = engine.segment_store().segment_count();
            assert!(segment_count >= 1, "should have at least one segment");

            // Register and activate a subscriber
            engine
                .register_subscriber(sub_id.clone())
                .expect("register");
            engine.activate_subscriber(&sub_id).expect("activate");

            // Consume one bundle to advance subscriber progress
            let handle = engine
                .poll_next_bundle(&sub_id)
                .expect("poll")
                .expect("bundle available");
            handle.ack();

            // Flush progress to disk so it persists across restart
            let flushed = engine.flush_progress().await.expect("flush progress");
            assert!(flushed > 0, "should have flushed subscriber progress");

            // Engine dropped here (simulating shutdown)
        }

        // Backdate segment files so they appear older than our short max_age
        backdate_segment_files(dir.path(), Duration::from_secs(1));

        // Phase 2: Reopen with a very short max_age so all segments expire.
        // The subscriber's progress.json still references the deleted segments.
        // Without the fix, poll_next_bundle would fail with segment_not_found.
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(segment_config)
            .retention(RetentionConfig {
                max_age: Some(Duration::from_millis(10)),
            })
            .build()
            .expect("config");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine should open successfully");

        // All segments should have been expired and deleted during scan
        assert_eq!(
            engine.segment_store().segment_count(),
            0,
            "all segments should be deleted"
        );
        let expired = engine.retention_loss_snapshot().expired;
        assert_eq!(
            (expired.bundles, expired.items),
            (4, 200),
            "startup expiry must exclude the persisted ACKed bundle"
        );

        // Re-register the subscriber (loads from progress.json)
        engine
            .register_subscriber(sub_id.clone())
            .expect("re-register");
        engine.activate_subscriber(&sub_id).expect("activate");

        // This is the critical assertion: poll_next_bundle should return None
        // (no bundles available) rather than failing with segment_not_found.
        let result = engine
            .poll_next_bundle(&sub_id)
            .expect("poll should succeed, not error with segment_not_found");
        assert!(
            result.is_none(),
            "no bundles should be available after all segments expired"
        );
    }

    /// Scenario: An expired segment finalized after the subscriber's last progress flush.
    /// Guarantees: Startup recovery counts the unrecorded segment as logical loss while excluding the persisted ACKed segment.
    #[tokio::test]
    async fn startup_expiry_reconciles_segment_finalized_after_progress_flush() {
        let dir = tempdir().expect("tempdir");
        let sub_id = SubscriberId::new("test-sub").expect("valid id");
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(100).unwrap(),
            ..Default::default()
        };

        {
            let config = QuiverConfig::builder()
                .data_dir(dir.path())
                .segment(segment_config.clone())
                .build()
                .expect("config");
            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine");

            engine
                .register_subscriber(sub_id.clone())
                .expect("register");
            engine.activate_subscriber(&sub_id).expect("activate");

            engine
                .ingest(&DummyBundle::with_rows(25).with_byte_count(100))
                .await
                .expect("ingest persisted bundle");
            engine.flush().await.expect("flush persisted segment");

            let handle = engine
                .poll_next_bundle(&sub_id)
                .expect("poll")
                .expect("persisted bundle");
            handle.ack();
            assert_eq!(
                engine.flush_progress().await.expect("flush progress"),
                1,
                "ACKed progress should be persisted"
            );

            engine
                .ingest(&DummyBundle::with_rows(75).with_byte_count(300))
                .await
                .expect("ingest unrecorded bundle");
            engine.flush().await.expect("flush unrecorded segment");
        }

        backdate_segment_files(dir.path(), Duration::from_secs(1));

        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(segment_config)
            .retention(RetentionConfig {
                max_age: Some(Duration::from_millis(10)),
            })
            .build()
            .expect("config");
        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine");

        let expired = engine.retention_loss_snapshot().expired;
        assert_eq!(
            (expired.bundles, expired.items, expired.bytes),
            (1, 75, 300),
            "only the segment finalized after the progress snapshot should be lost"
        );
    }

    /// Test that next_segment_seq is monotonic even when all segments are deleted.
    ///
    /// If scan_existing_with_max_age deletes ALL segments, the sequence counter
    /// must still continue from the highest deleted sequence to prevent reuse.
    #[tokio::test]
    async fn startup_sequence_continues_after_all_segments_deleted() {
        let dir = tempdir().expect("tempdir");

        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(100).unwrap(),
            ..Default::default()
        };

        // Phase 1: Create segments
        let segments_created;
        {
            let config = QuiverConfig::builder()
                .data_dir(dir.path())
                .segment(segment_config.clone())
                .build()
                .expect("config");

            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine");

            for _ in 0..5 {
                let bundle = DummyBundle::with_rows(50);
                engine.ingest(&bundle).await.expect("ingest");
            }
            engine.flush().await.expect("flush");

            segments_created = engine.segment_store().segment_count();
            assert!(segments_created >= 1, "should have at least one segment");
        }

        // Backdate segment files so they appear older than our short max_age
        backdate_segment_files(dir.path(), Duration::from_secs(1));

        // Phase 2: Reopen with short max_age to delete all segments
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(segment_config)
            .retention(RetentionConfig {
                max_age: Some(Duration::from_millis(10)),
            })
            .build()
            .expect("config");

        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine");

        assert_eq!(engine.segment_store().segment_count(), 0);

        // Ingest new data -- new segments should have sequence numbers
        // that don't overlap with the deleted ones
        let bundle = DummyBundle::with_rows(50);
        engine.ingest(&bundle).await.expect("ingest");
        engine.flush().await.expect("flush");

        let new_segments = engine.segment_store().segment_sequences();
        assert!(!new_segments.is_empty(), "should have new segments");

        for seq in &new_segments {
            assert!(
                seq.raw() >= segments_created as u64,
                "new segment seq {} should be >= previous count {} to avoid reuse",
                seq.raw(),
                segments_created
            );
        }
    }

    /// Scenario: All acknowledged segments are cleaned up before a process restart.
    /// Guarantees: Surviving acknowledgements never suppress newly written telemetry in either durability mode.
    #[tokio::test]
    async fn cleanup_restart_delivers_new_data() {
        for mode in [DurabilityMode::SegmentOnly, DurabilityMode::Wal] {
            let dir = tempdir().unwrap();
            let id = SubscriberId::new("restart").unwrap();
            let config = QuiverConfig::builder()
                .data_dir(dir.path())
                .durability(mode)
                .build()
                .unwrap();
            let engine = QuiverEngine::open(config.clone(), test_budget())
                .await
                .unwrap();
            engine.register_subscriber(id.clone()).unwrap();
            engine.activate_subscriber(&id).unwrap();
            engine.ingest(&DummyBundle::with_rows(1)).await.unwrap();
            engine.flush().await.unwrap();
            let old = engine.poll_next_bundle(&id).unwrap().unwrap();
            let old_seq = old.bundle_ref().segment_seq;
            old.ack();
            assert_eq!(engine.flush_progress().await.unwrap(), 1);
            assert_eq!(engine.cleanup_completed_segments().unwrap(), 1);
            assert_eq!(engine.segment_store().segment_count(), 0);
            drop(engine);

            let engine = QuiverEngine::open(config, test_budget()).await.unwrap();
            engine.activate_subscriber(&id).unwrap();
            engine.ingest(&DummyBundle::with_rows(3)).await.unwrap();
            engine.flush().await.unwrap();
            let new = engine
                .poll_next_bundle(&id)
                .unwrap()
                .expect("new telemetry");
            assert!(new.bundle_ref().segment_seq > old_seq);
            assert_eq!(new.item_count(), 3);
            new.ack();
            assert!(engine.poll_next_bundle(&id).unwrap().is_none());
        }
    }

    /// Scenario: Persisted progress and a segment filename supply different allocation floors.
    /// Guarantees: Startup uses their maximum, including inactive subscribers.
    #[tokio::test]
    async fn startup_combines_progress_and_filename_floors() {
        for (disk, progress) in [(7, 20), (20, 7)] {
            let dir = tempdir().unwrap();
            let config = QuiverConfig::builder()
                .data_dir(dir.path())
                .build()
                .unwrap();
            let engine = QuiverEngine::open(config.clone(), test_budget())
                .await
                .unwrap();
            engine.next_segment_seq.store(disk, Ordering::Relaxed);
            engine.ingest(&DummyBundle::with_rows(1)).await.unwrap();
            engine.flush().await.unwrap();
            drop(engine);
            let id = SubscriberId::new("inactive").unwrap();
            crate::subscriber::write_progress_file(dir.path(), &id, SegmentSeq::new(progress), &[])
                .await
                .unwrap();
            let engine = QuiverEngine::open(config, test_budget()).await.unwrap();
            assert_eq!(engine.next_segment_seq.load(Ordering::Relaxed), 21);
            engine.ingest(&DummyBundle::with_rows(3)).await.unwrap();
            engine.flush().await.unwrap();
            assert!(
                engine
                    .segment_store()
                    .segment_sequences()
                    .contains(&SegmentSeq::new(21))
            );
        }
    }

    /// Scenario: A stale acknowledged checkpoint survives cleanup while new telemetry remains only in the WAL.
    /// Guarantees: Replay finalization during open allocates above that checkpoint and delivers the WAL tail.
    #[tokio::test]
    async fn restart_progress_floor_precedes_wal_replay() {
        let dir = tempdir().unwrap();
        let id = SubscriberId::new("wal-tail").unwrap();
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .build()
            .unwrap();
        let engine = QuiverEngine::open(config, test_budget()).await.unwrap();
        engine.register_subscriber(id.clone()).unwrap();
        engine.activate_subscriber(&id).unwrap();
        engine.ingest(&DummyBundle::with_rows(1)).await.unwrap();
        engine.flush().await.unwrap();
        let old = engine.poll_next_bundle(&id).unwrap().unwrap();
        let old_seq = old.bundle_ref().segment_seq;
        old.ack();
        assert_eq!(engine.maintain().await.unwrap().deleted, 1);
        engine.ingest(&DummyBundle::with_rows(3)).await.unwrap();
        assert_eq!(engine.open_segment.lock().bundle_count(), 1);
        // Make the WAL tail durable without finalizing it so reopen must replay
        // the entry and exercise the progress-derived sequence floor.
        flush_wal_for_replay(&engine).await;
        drop(engine);
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(1).unwrap(),
                ..Default::default()
            })
            .build()
            .unwrap();
        let engine = QuiverEngine::builder(config)
            .with_budget(test_budget())
            .with_wal_item_counter(Arc::new(|bundle| {
                bundle
                    .payload(SlotId::new(0))
                    .map(|payload| payload.batch.num_rows() as u64)
            }))
            .build()
            .await
            .unwrap();
        assert_eq!(engine.segment_store().segment_count(), 1);
        engine.activate_subscriber(&id).unwrap();
        let handle = engine
            .poll_next_bundle(&id)
            .unwrap()
            .expect("replayed telemetry");
        assert!(handle.bundle_ref().segment_seq > old_seq);
        assert_eq!(handle.item_count(), 3);
        handle.ack();
        assert!(engine.poll_next_bundle(&id).unwrap().is_none());
    }

    // -----------------------------------------------------------------------------
    // WAL Replay Tests
    // -----------------------------------------------------------------------------

    #[tokio::test]
    async fn wal_replay_recovers_bundles_not_finalized_to_segments() {
        let dir = tempdir().expect("tempdir");

        // Use a LARGE segment size so nothing gets finalized to segments
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(), // 100MB
                // Long open duration so slow/loaded CI runs never trigger
                // time-based finalization (the default is only 5 seconds).
                max_open_duration: Duration::from_secs(3600),
                ..Default::default()
            })
            .build()
            .expect("config");

        // First run: ingest some bundles (they go to WAL + open segment, but NOT finalized)
        let bundles_ingested = 5;
        {
            let engine = QuiverEngine::open(config.clone(), test_budget())
                .await
                .expect("engine");

            for _ in 0..bundles_ingested {
                let bundle = DummyBundle::with_rows(10);
                engine.ingest(&bundle).await.expect("ingest");
            }

            // Verify WAL has data
            let wal_bytes = engine.wal_bytes_written();
            assert!(wal_bytes > 0, "WAL should have data written");

            // Verify NO segments were finalized (data only in open segment)
            assert_eq!(
                engine.total_segments_written(),
                0,
                "no segments should be finalized yet"
            );

            // Check open segment has our bundles
            let open_segment_bundles = engine.open_segment.lock().bundle_count();
            assert_eq!(
                open_segment_bundles, bundles_ingested,
                "open segment should have {} bundles",
                bundles_ingested
            );

            // Keep the entries WAL-only while making the replay fixture durable.
            flush_wal_for_replay(&engine).await;
        }

        // Verify WAL file exists
        let wal_path = dir.path().join("wal").join("quiver.wal");
        assert!(wal_path.exists(), "WAL file should exist at {:?}", wal_path);

        // Verify NO segment files exist on disk
        let segments_dir = dir.path().join("segments");
        if segments_dir.exists() {
            let segment_files: Vec<_> = fs::read_dir(&segments_dir)
                .expect("read segments dir")
                .filter_map(|e| e.ok())
                .filter(|e| e.path().extension().is_some_and(|ext| ext == "seg"))
                .collect();
            assert!(
                segment_files.is_empty(),
                "no segment files should exist, but found: {:?}",
                segment_files
            );
        }

        // Second run: reopen engine and verify WAL replay
        {
            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine reopen");

            // Verify still no segments after recovery (data should be in open segment only)
            assert_eq!(
                engine.total_segments_written(),
                0,
                "no segments should exist after recovery"
            );

            // Check open segment has our replayed bundles
            let open_segment_bundles = engine.open_segment.lock().bundle_count();
            assert_eq!(
                open_segment_bundles, bundles_ingested,
                "open segment should have {} replayed bundles after recovery, got {}",
                bundles_ingested, open_segment_bundles
            );
        }
    }

    #[tokio::test]
    async fn wal_replay_skips_already_finalized_bundles() {
        let dir = tempdir().expect("tempdir");

        // Use a small segment size to force finalization after a few bundles
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                // Use a size that causes finalization every ~10 bundles
                // We'll ingest 15 bundles to get 1 segment finalized + 5 in open segment
                target_size_bytes: NonZeroU64::new(50_000).unwrap(), // 50KB
                ..Default::default()
            })
            .build()
            .expect("config");

        // Track how many bundles end up in the open segment (not finalized)
        let bundles_in_open_segment_before_shutdown;

        // First run: ingest bundles - some will be finalized, some will remain in open segment
        {
            let engine = QuiverEngine::open(config.clone(), test_budget())
                .await
                .expect("engine");

            // Ingest 15 bundles with 100 rows each (~5KB per bundle = ~75KB total)
            // With 50KB segment threshold, expect 1 segment finalized + some in open segment
            let total_bundles = 15;
            for _ in 0..total_bundles {
                let bundle = DummyBundle::with_rows(100);
                engine.ingest(&bundle).await.expect("ingest");
            }

            // Verify at least one segment was finalized
            let segments_written = engine.total_segments_written();
            assert!(
                segments_written > 0,
                "should have finalized at least one segment"
            );

            // Record the exact count in open segment before shutdown
            bundles_in_open_segment_before_shutdown = engine.open_segment.lock().bundle_count();
            assert!(
                bundles_in_open_segment_before_shutdown > 0,
                "open segment should have at least one bundle to replay; \
                 got 0 with {} segments finalized from {} bundles",
                segments_written,
                total_bundles
            );
            flush_wal_for_replay(&engine).await;
        }

        // Second run: reopen and verify we only replay the un-finalized bundles
        {
            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine reopen");

            // Open segment should have EXACTLY the same count as before shutdown
            // (only the un-finalized bundles are replayed)
            let open_segment_bundles = engine.open_segment.lock().bundle_count();

            assert_eq!(
                open_segment_bundles, bundles_in_open_segment_before_shutdown,
                "should replay exactly {} bundles (those not finalized to segments)",
                bundles_in_open_segment_before_shutdown
            );
        }
    }

    #[tokio::test]
    async fn wal_replay_handles_empty_wal() {
        let dir = tempdir().expect("tempdir");

        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .build()
            .expect("config");

        // First run: create engine but don't ingest anything
        {
            let _engine = QuiverEngine::open(config.clone(), test_budget())
                .await
                .expect("engine");
            // Engine dropped without any ingestion
        }

        // Second run: should open cleanly with empty WAL
        {
            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine reopen");

            let open_segment_bundles = engine.open_segment.lock().bundle_count();
            assert_eq!(
                open_segment_bundles, 0,
                "open segment should be empty after reopening with empty WAL"
            );
        }
    }

    #[tokio::test]
    async fn wal_replay_handles_missing_wal_file() {
        let dir = tempdir().expect("tempdir");

        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .build()
            .expect("config");

        // Don't create any engine first - just open directly
        // This simulates a fresh start with no WAL file
        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine should open even without existing WAL");

        let open_segment_bundles = engine.open_segment.lock().bundle_count();
        assert_eq!(
            open_segment_bundles, 0,
            "open segment should be empty on fresh start"
        );
    }

    /// Scenario: WAL replay exceeds the segment threshold, then those finalized segments expire.
    /// Guarantees: Replayed bundles retain exact item counts through later segment expiry.
    #[tokio::test]
    async fn wal_replay_finalized_segments_preserve_item_counts_for_expiry() {
        let dir = tempdir().expect("tempdir");

        // Segment threshold for replay: 5KB
        // We'll ingest 20 bundles of 50 rows each (~1-2KB per bundle = ~20-40KB total)
        // With 5KB threshold, expect 4-8 segments finalized during replay
        let replay_segment_threshold = 5 * 1024; // 5KB
        let bundles_to_ingest = 20;
        let rows_per_bundle = 50;

        // Use a small segment size that will be exceeded by WAL replay
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(replay_segment_threshold).unwrap(),
                ..Default::default()
            })
            .build()
            .expect("config");

        // First run: ingest bundles with a LARGE segment size so they stay in WAL
        // but don't get finalized to segments
        let large_segment_config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(), // 100MB
                // Long open duration so slow/loaded CI runs never trigger
                // time-based finalization (the default is only 5 seconds).
                max_open_duration: Duration::from_secs(3600),
                ..Default::default()
            })
            .build()
            .expect("config");

        let bundles_in_open_segment;
        {
            let engine = QuiverEngine::open(large_segment_config, test_budget())
                .await
                .expect("engine");

            // Ingest enough data that will exceed threshold when replayed
            for _ in 0..bundles_to_ingest {
                let bundle = DummyBundle::with_rows(rows_per_bundle);
                engine.ingest(&bundle).await.expect("ingest");
            }

            // Verify no segments were finalized (data only in WAL + open segment)
            assert_eq!(
                engine.total_segments_written(),
                0,
                "no segments should be finalized with large segment config"
            );

            bundles_in_open_segment = engine.open_segment.lock().bundle_count();
            assert_eq!(
                bundles_in_open_segment, bundles_to_ingest,
                "all bundles should be in open segment"
            );

            // Keep the bundles WAL-only, but establish the durability boundary
            // required for the next engine to replay every ingested bundle.
            flush_wal_for_replay(&engine).await;
        }

        let counter: WalItemCounter = Arc::new(|bundle| {
            bundle
                .payload(SlotId::new(0))
                .map(|payload| payload.batch.num_rows() as u64)
        });

        // Second run: reopen with SMALL segment size - replay should trigger finalization
        let finalized_segment_count;
        let finalized_segment_bytes;
        {
            let engine = QuiverEngine::builder(config)
                .with_budget(test_budget())
                .with_wal_item_counter(Arc::clone(&counter))
                .build()
                .await
                .expect("engine reopen");

            // Verify that segments were finalized during replay
            let segments_written = engine.total_segments_written();

            // With 20 bundles of ~1-2KB each and 5KB threshold, expect at least 2 segments
            // (conservative lower bound to account for varying bundle sizes)
            assert!(
                segments_written >= 2,
                "WAL replay should have finalized at least 2 segments with 5KB threshold, but got {}",
                segments_written
            );

            // Also verify the math: segments written + bundles remaining = total ingested
            let bundles_remaining = engine.open_segment.lock().bundle_count();
            // The total bundles across all segments plus open segment should equal what we ingested
            // Note: we can't easily count bundles in finalized segments, but we can verify
            // that the open segment has fewer bundles than before (some were finalized)
            assert!(
                bundles_remaining < bundles_in_open_segment,
                "open segment should have fewer bundles ({}) than before finalization ({})",
                bundles_remaining,
                bundles_in_open_segment
            );

            engine.flush().await.expect("finalize replay remainder");
            finalized_segment_count = engine.segment_store().segment_count();
            finalized_segment_bytes = engine
                .segment_store()
                .segment_sequences()
                .into_iter()
                .map(|seq| {
                    engine
                        .segment_store()
                        .segment_file_size(seq)
                        .expect("segment file size")
                })
                .sum::<u64>();
            assert!(
                finalized_segment_count >= segments_written as usize,
                "flush should retain replay-finalized segments"
            );
        }

        backdate_segment_files(dir.path(), Duration::from_secs(1));

        // Third run: expire the replay-finalized segments and verify their persisted counts.
        let expiry_config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(replay_segment_threshold).unwrap(),
                ..Default::default()
            })
            .retention(RetentionConfig {
                max_age: Some(Duration::from_millis(10)),
            })
            .build()
            .expect("expiry config");
        let engine = QuiverEngine::builder(expiry_config)
            .with_budget(test_budget())
            .with_wal_item_counter(counter)
            .build()
            .await
            .expect("expiry reopen");

        assert_eq!(engine.segment_store().segment_count(), 0);
        assert_eq!(
            (
                engine.retention_loss_snapshot().expired,
                engine.drain_expired_items_by_shape(),
            ),
            (
                RetentionLossCounts {
                    segments: finalized_segment_count as u64,
                    bundles: bundles_to_ingest as u64,
                    items: (bundles_to_ingest * rows_per_bundle) as u64,
                    bytes: 0,
                    reclaimed_bytes: finalized_segment_bytes,
                },
                vec![(
                    vec![SlotId::new(0)],
                    (bundles_to_ingest * rows_per_bundle) as u64,
                )],
            )
        );
    }

    /// Scenario: A fresh WAL entry is replayed without an item counter and later expires.
    /// Guarantees: Replay preserves the data while expiry reports bundles without inventing item totals.
    #[tokio::test]
    async fn wal_replay_without_item_counter_preserves_unknown_count() {
        let dir = tempdir().expect("tempdir");
        let wal_only_config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(),
                max_open_duration: Duration::from_secs(3600),
                ..Default::default()
            })
            .build()
            .expect("WAL-only config");

        {
            let engine = QuiverEngine::open(wal_only_config, test_budget())
                .await
                .expect("initial engine");
            engine
                .ingest(&DummyBundle::with_rows(10))
                .await
                .expect("ingest");
            assert_eq!(engine.total_segments_written(), 0);
            // Preserve the WAL-only restart state while ensuring the entry is
            // durable before the first engine is dropped.
            flush_wal_for_replay(&engine).await;
        }

        let replay_config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(1).unwrap(),
                ..Default::default()
            })
            .build()
            .expect("replay config");
        let finalized_segment_bytes;
        {
            let engine = QuiverEngine::open(replay_config, test_budget())
                .await
                .expect("replay engine");
            assert_eq!(engine.segment_store().segment_count(), 1);
            finalized_segment_bytes = engine
                .segment_store()
                .segment_sequences()
                .into_iter()
                .map(|seq| {
                    engine
                        .segment_store()
                        .segment_file_size(seq)
                        .expect("segment file size")
                })
                .sum::<u64>();
        }

        backdate_segment_files(dir.path(), Duration::from_secs(1));

        let expiry_config = QuiverConfig::builder()
            .data_dir(dir.path())
            .retention(RetentionConfig {
                max_age: Some(Duration::from_millis(10)),
            })
            .build()
            .expect("expiry config");
        let engine = QuiverEngine::open(expiry_config, test_budget())
            .await
            .expect("expiry engine");

        assert_eq!(engine.segment_store().segment_count(), 0);
        assert_eq!(
            engine.retention_loss_snapshot().expired,
            RetentionLossCounts {
                segments: 1,
                bundles: 1,
                items: 0,
                bytes: 0,
                reclaimed_bytes: finalized_segment_bytes,
            }
        );
        assert!(engine.drain_expired_items_by_shape().is_empty());
    }

    /// Scenario: A replayed segment with an unknown item count expires while the engine is running.
    /// Guarantees: Runtime retention reports the segment and bundle without inventing item or shape totals.
    #[tokio::test]
    async fn runtime_expiry_omits_unknown_replay_item_count() {
        let dir = tempdir().expect("tempdir");
        let wal_only_config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(),
                max_open_duration: Duration::from_secs(3600),
                ..Default::default()
            })
            .build()
            .expect("WAL-only config");

        {
            let engine = QuiverEngine::open(wal_only_config, test_budget())
                .await
                .expect("initial engine");
            engine
                .ingest(&DummyBundle::with_rows(10))
                .await
                .expect("ingest");
            assert_eq!(engine.total_segments_written(), 0);
            // Preserve the WAL-only restart state while ensuring the entry is
            // durable before the first engine is dropped.
            flush_wal_for_replay(&engine).await;
        }

        let replay_config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(1).unwrap(),
                ..Default::default()
            })
            .retention(RetentionConfig {
                max_age: Some(Duration::from_secs(3600)),
            })
            .build()
            .expect("replay config");
        let engine = QuiverEngine::open(replay_config, test_budget())
            .await
            .expect("replay engine");
        assert_eq!(engine.segment_store().segment_count(), 1);
        let finalized_segment_bytes = engine
            .segment_store()
            .segment_sequences()
            .into_iter()
            .map(|seq| {
                engine
                    .segment_store()
                    .segment_file_size(seq)
                    .expect("segment file size")
            })
            .sum::<u64>();

        engine
            .segment_store()
            .backdate_all_segments(Duration::from_secs(7200));
        assert_eq!(engine.cleanup_expired_segments().expect("cleanup"), 1);
        assert_eq!(
            engine.retention_loss_snapshot().expired,
            RetentionLossCounts {
                segments: 1,
                bundles: 1,
                items: 0,
                bytes: 0,
                reclaimed_bytes: finalized_segment_bytes,
            }
        );
        assert!(engine.drain_expired_items_by_shape().is_empty());
    }

    #[tokio::test]
    async fn wal_replay_reads_from_rotated_files() {
        // Test that WAL replay correctly reads entries from rotated WAL files
        // This simulates a crash that happens after WAL rotation but before
        // cursor advancement.
        let dir = tempdir().expect("tempdir");

        // Use a very small WAL rotation target to force rotation
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .wal(WalConfig {
                rotation_target_bytes: NonZeroU64::new(1024).unwrap(), // 1KB - will trigger rotation
                max_size_bytes: NonZeroU64::new(1024 * 1024).unwrap(), // 1MB total
                max_rotated_files: 10,
                ..Default::default()
            })
            .segment(SegmentConfig {
                // Large segment size so nothing gets finalized to segments
                target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(),
                // Long open duration so slow/loaded CI runs never trigger
                // time-based finalization (the default is only 5 seconds).
                max_open_duration: Duration::from_secs(3600),
                ..Default::default()
            })
            .build()
            .expect("config");

        let bundles_ingested = 20;
        {
            let engine = QuiverEngine::open(config.clone(), test_budget())
                .await
                .expect("engine");

            // Ingest enough bundles to trigger multiple WAL rotations
            for _ in 0..bundles_ingested {
                let bundle = DummyBundle::with_rows(50);
                engine.ingest(&bundle).await.expect("ingest");
            }

            // Verify WAL has data
            let wal_bytes = engine.wal_bytes_written();
            assert!(wal_bytes > 0, "WAL should have data written");

            // Verify NO segments were finalized
            assert_eq!(
                engine.total_segments_written(),
                0,
                "no segments should be finalized"
            );

            // Keep the active WAL tail durable alongside the rotated files.
            flush_wal_for_replay(&engine).await;
        }

        // Verify we have rotated WAL files
        let wal_dir = dir.path().join("wal");
        let rotated_files: Vec<_> = fs::read_dir(&wal_dir)
            .expect("read wal dir")
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.path()
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("quiver.wal."))
            })
            .collect();

        // With 20 bundles of 50 rows each (~1-2KB per bundle) and 1KB rotation target,
        // we should have at least 10 rotated files. Use a conservative minimum of 5
        // to account for varying bundle sizes.
        let rotated_count = rotated_files.len();
        assert!(
            rotated_count >= 5,
            "should have at least 5 rotated WAL files with 1KB rotation target, found {}: {:?}",
            rotated_count,
            fs::read_dir(&wal_dir)
                .unwrap()
                .filter_map(|e| e.ok())
                .map(|e| e.path())
                .collect::<Vec<_>>()
        );

        // Second run: reopen engine and verify WAL replay reads from ALL files
        {
            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine reopen");

            // Check open segment has all replayed bundles
            let open_segment_bundles = engine.open_segment.lock().bundle_count();
            assert_eq!(
                open_segment_bundles, bundles_ingested,
                "open segment should have all {} replayed bundles after recovery from rotated files, got {}",
                bundles_ingested, open_segment_bundles
            );
        }
    }

    #[tokio::test]
    async fn wal_replay_handles_truncated_entry() {
        // Test that WAL replay gracefully handles a truncated entry (simulating crash mid-write).
        // This is the expected case after a crash - the last write was incomplete.
        let dir = tempdir().expect("tempdir");

        // Use large segment size so nothing gets finalized
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(),
                ..Default::default()
            })
            .build()
            .expect("config");

        let bundles_before_crash = 5;
        {
            let engine = QuiverEngine::open(config.clone(), test_budget())
                .await
                .expect("engine");

            for _ in 0..bundles_before_crash {
                let bundle = DummyBundle::with_rows(10);
                engine.ingest(&bundle).await.expect("ingest");
            }

            // Ensure the WAL has 5 complete entries before truncating it.
            flush_wal_for_replay(&engine).await;
        }

        // Truncate the WAL file to simulate crash mid-write
        let wal_path = dir.path().join("wal").join("quiver.wal");
        let original_len = fs::metadata(&wal_path).expect("metadata").len();
        // Truncate 20 bytes off the end (partial entry)
        let truncated_len = original_len.saturating_sub(20);
        fs::OpenOptions::new()
            .write(true)
            .open(&wal_path)
            .expect("open wal")
            .set_len(truncated_len)
            .expect("truncate");

        // Reopen engine - should recover gracefully, replaying complete entries only
        {
            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine should open despite truncated WAL");

            // We should have recovered at least some bundles (the complete ones)
            let recovered = engine.open_segment.lock().bundle_count();
            assert!(
                recovered > 0 && recovered <= bundles_before_crash,
                "should recover some but not all bundles after truncation; got {}",
                recovered
            );
        }
    }

    #[tokio::test]
    async fn wal_replay_handles_corrupted_entry() {
        // Test that WAL replay gracefully handles a corrupted entry (CRC mismatch).
        // The engine should log the error but continue startup with partial recovery.
        let dir = tempdir().expect("tempdir");

        // Use large segment size so nothing gets finalized
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(),
                ..Default::default()
            })
            .build()
            .expect("config");

        let bundles_ingested = 5;
        {
            let engine = QuiverEngine::open(config.clone(), test_budget())
                .await
                .expect("engine");

            for _ in 0..bundles_ingested {
                let bundle = DummyBundle::with_rows(10);
                engine.ingest(&bundle).await.expect("ingest");
            }
            flush_wal_for_replay(&engine).await;
        }

        // Corrupt the WAL file by flipping some bytes in the middle
        let wal_path = dir.path().join("wal").join("quiver.wal");
        let mut wal_data = fs::read(&wal_path).expect("read wal");
        // Corrupt bytes in the middle of the file (after header, in entry data)
        let corrupt_offset = wal_data.len() / 2;
        for i in 0..8 {
            if corrupt_offset + i < wal_data.len() {
                wal_data[corrupt_offset + i] ^= 0xFF; // Flip all bits
            }
        }
        fs::write(&wal_path, &wal_data).expect("write corrupted wal");

        // Reopen engine - should recover gracefully with partial data
        {
            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine should open despite corrupted WAL");

            // We should have recovered some bundles (before the corruption)
            let recovered = engine.open_segment.lock().bundle_count();
            // Corruption in the middle means we'll get entries before the corrupt one
            assert!(
                recovered < bundles_ingested,
                "should recover fewer bundles due to corruption; got {} but ingested {}",
                recovered,
                bundles_ingested
            );
        }
    }

    #[tokio::test]
    async fn wal_replay_clamps_cursor_exceeding_wal_bounds() {
        // Test that WAL replay handles a cursor sidecar with a position beyond the WAL end.
        // This can happen if the WAL was truncated or the sidecar is stale.
        let dir = tempdir().expect("tempdir");

        // Use large segment size so nothing gets finalized
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(),
                ..Default::default()
            })
            .build()
            .expect("config");

        let bundles_ingested = 5;
        {
            let engine = QuiverEngine::open(config.clone(), test_budget())
                .await
                .expect("engine");

            for _ in 0..bundles_ingested {
                let bundle = DummyBundle::with_rows(10);
                engine.ingest(&bundle).await.expect("ingest");
            }
            flush_wal_for_replay(&engine).await;
        }

        // Write a cursor sidecar with a position way beyond the actual WAL size
        let wal_dir = dir.path().join("wal");
        let sidecar_path = wal_dir.join(CURSOR_SIDECAR_FILENAME);
        let bogus_cursor = CursorSidecar::new(999_999_999); // Way beyond WAL end
        CursorSidecar::write_to_sync(&sidecar_path, &bogus_cursor).expect("write sidecar");

        // Reopen engine - should clamp cursor to WAL end and replay nothing
        // (since the clamped position is at the end of the WAL)
        {
            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine should open despite bogus cursor");

            // Since cursor was clamped to WAL end, no entries should be replayed
            // The open segment should be empty
            let recovered = engine.open_segment.lock().bundle_count();
            assert_eq!(
                recovered, 0,
                "should replay zero bundles when cursor is clamped to WAL end; got {}",
                recovered
            );
        }
    }

    #[tokio::test]
    async fn wal_replay_handles_corrupted_cursor_sidecar() {
        // Test that WAL replay handles a corrupted cursor sidecar gracefully.
        // Should fall back to replaying from the beginning.
        let dir = tempdir().expect("tempdir");

        // Use large segment size so nothing gets finalized
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(),
                ..Default::default()
            })
            .build()
            .expect("config");

        let bundles_ingested = 5;
        {
            let engine = QuiverEngine::open(config.clone(), test_budget())
                .await
                .expect("engine");

            for _ in 0..bundles_ingested {
                let bundle = DummyBundle::with_rows(10);
                engine.ingest(&bundle).await.expect("ingest");
            }
            flush_wal_for_replay(&engine).await;
        }

        // Corrupt the cursor sidecar file
        let wal_dir = dir.path().join("wal");
        let sidecar_path = wal_dir.join(CURSOR_SIDECAR_FILENAME);
        // Write garbage data that won't decode as a valid sidecar
        fs::write(&sidecar_path, b"corrupted garbage data").expect("write corrupt sidecar");

        // Reopen engine - should fall back to position 0 and replay all entries
        {
            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine should open despite corrupted sidecar");

            // Since cursor decode failed, should replay from position 0 (all entries)
            let recovered = engine.open_segment.lock().bundle_count();
            assert_eq!(
                recovered, bundles_ingested,
                "should replay all {} bundles when cursor is corrupted; got {}",
                bundles_ingested, recovered
            );
        }
    }

    #[tokio::test]
    async fn wal_replay_handles_missing_cursor_sidecar() {
        // Test that WAL replay handles a missing cursor sidecar gracefully.
        // Should replay from the beginning (position 0).
        let dir = tempdir().expect("tempdir");

        // Use large segment size so nothing gets finalized
        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(SegmentConfig {
                target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(),
                ..Default::default()
            })
            .build()
            .expect("config");

        let bundles_ingested = 5;
        {
            let engine = QuiverEngine::open(config.clone(), test_budget())
                .await
                .expect("engine");

            for _ in 0..bundles_ingested {
                let bundle = DummyBundle::with_rows(10);
                engine.ingest(&bundle).await.expect("ingest");
            }
            flush_wal_for_replay(&engine).await;
        }

        // Delete the cursor sidecar file if it exists
        let wal_dir = dir.path().join("wal");
        let sidecar_path = wal_dir.join(CURSOR_SIDECAR_FILENAME);
        if sidecar_path.exists() {
            fs::remove_file(&sidecar_path).expect("remove sidecar");
        }

        // Reopen engine - should replay from position 0 (all entries)
        {
            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine should open without sidecar");

            // Since cursor sidecar is missing, should replay from position 0 (all entries)
            let recovered = engine.open_segment.lock().bundle_count();
            assert_eq!(
                recovered, bundles_ingested,
                "should replay all {} bundles when sidecar is missing; got {}",
                bundles_ingested, recovered
            );
        }
    }

    /// Scenario: WAL-only bundles expire while the engine is stopped.
    /// Guarantees: Replay skips expired bundles and reports their exact item and slot totals.
    #[tokio::test]
    async fn wal_replay_skips_expired_entries() {
        let dir = tempdir().expect("tempdir");

        let max_age = Duration::from_secs(60); // 1 minute

        // Phase 1: Ingest bundles WITHOUT max_age, using timestamps that
        // straddle the max_age boundary. Large segment size prevents
        // finalization so everything stays in the WAL.
        let old_bundles = 3;
        let fresh_bundles = 2;
        {
            let config = QuiverConfig::builder()
                .data_dir(dir.path())
                .segment(SegmentConfig {
                    target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(),
                    ..Default::default()
                })
                .build()
                .expect("config");

            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine");

            // Ingest bundles with a timestamp well beyond max_age (2 hours ago)
            let old_time = SystemTime::now() - Duration::from_secs(7200);
            for _ in 0..old_bundles {
                let bundle = TimestampedBundle::with_rows_and_time(10, old_time);
                engine.ingest(&bundle).await.expect("ingest old");
            }

            // Ingest bundles with a recent timestamp (well within max_age)
            let fresh_time = SystemTime::now();
            for _ in 0..fresh_bundles {
                let bundle = TimestampedBundle::with_rows_and_time(10, fresh_time);
                engine.ingest(&bundle).await.expect("ingest fresh");
            }

            // Verify all bundles are in the open segment
            let total = engine.open_segment.lock().bundle_count();
            assert_eq!(total, old_bundles + fresh_bundles);

            // Keep the entries WAL-only while making the replay fixture durable.
            flush_wal_for_replay(&engine).await;
        }

        // Phase 2: Reopen with max_age enabled. WAL replay should skip
        // the old entries and only replay the fresh ones.
        {
            let config = QuiverConfig::builder()
                .data_dir(dir.path())
                .segment(SegmentConfig {
                    target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(),
                    ..Default::default()
                })
                .retention(RetentionConfig {
                    max_age: Some(max_age),
                })
                .build()
                .expect("config");

            let counter: WalItemCounter = Arc::new(|bundle| {
                bundle
                    .payload(SlotId::new(0))
                    .map(|payload| payload.batch.num_rows() as u64)
            });
            let engine = QuiverEngine::builder(config)
                .with_budget(test_budget())
                .with_wal_item_counter(counter)
                .build()
                .await
                .expect("engine");

            // Only the fresh bundles should have been replayed
            let recovered = engine.open_segment.lock().bundle_count();
            assert_eq!(
                recovered, fresh_bundles,
                "expected {} fresh bundles after replay, got {} (old entries should be skipped)",
                fresh_bundles, recovered
            );

            // The expired loss snapshot should reflect the skipped entries.
            let loss = engine.retention_loss_snapshot();
            let expired_by_shape = engine.drain_expired_items_by_shape();
            assert_eq!(
                (loss.expired, expired_by_shape),
                (
                    RetentionLossCounts {
                        segments: 0,
                        bundles: old_bundles as u64,
                        items: (old_bundles * 10) as u64,
                        bytes: 0,
                        reclaimed_bytes: 0,
                    },
                    vec![(vec![SlotId::new(0)], (old_bundles * 10) as u64)],
                ),
                "WAL startup expiry should report the skipped logical data"
            );
        }
    }

    #[tokio::test]
    async fn wal_replay_skips_all_entries_when_all_expired() {
        // Edge case: every WAL entry is older than max_age.
        // The engine should start with an empty open segment, the
        // expired_bundles counter should reflect all entries, and the
        // cursor should be persisted so subsequent restarts skip them.
        let dir = tempdir().expect("tempdir");

        let max_age = Duration::from_secs(60);
        let total_bundles: usize = 5;

        // Phase 1: Ingest bundles WITHOUT max_age, all with timestamps
        // well beyond max_age.
        {
            let config = QuiverConfig::builder()
                .data_dir(dir.path())
                .segment(SegmentConfig {
                    target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(),
                    ..Default::default()
                })
                .build()
                .expect("config");

            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine");

            let old_time = SystemTime::now() - Duration::from_secs(7200);
            for _ in 0..total_bundles {
                let bundle = TimestampedBundle::with_rows_and_time(10, old_time);
                engine.ingest(&bundle).await.expect("ingest old");
            }

            assert_eq!(engine.open_segment.lock().bundle_count(), total_bundles);
            // Keep the entries WAL-only while making the replay fixture durable.
            flush_wal_for_replay(&engine).await;
        }

        // Phase 2: Reopen with max_age. All entries should be skipped.
        {
            let config = QuiverConfig::builder()
                .data_dir(dir.path())
                .segment(SegmentConfig {
                    target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(),
                    ..Default::default()
                })
                .retention(RetentionConfig {
                    max_age: Some(max_age),
                })
                .build()
                .expect("config");

            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine");

            // Open segment should be empty -- nothing was replayed
            assert_eq!(
                engine.open_segment.lock().bundle_count(),
                0,
                "open segment should be empty when all WAL entries are expired"
            );

            assert_eq!(
                engine.expired_bundles(),
                total_bundles as u64,
                "expired_bundles counter should reflect all skipped entries"
            );
        }

        // Phase 3: Reopen again to verify cursor was persisted -- the engine
        // should not re-process the expired entries (expired_bundles stays 0
        // on this open because everything was already consumed).
        {
            let config = QuiverConfig::builder()
                .data_dir(dir.path())
                .segment(SegmentConfig {
                    target_size_bytes: NonZeroU64::new(100 * 1024 * 1024).unwrap(),
                    ..Default::default()
                })
                .retention(RetentionConfig {
                    max_age: Some(max_age),
                })
                .build()
                .expect("config");

            let engine = QuiverEngine::open(config, test_budget())
                .await
                .expect("engine");

            assert_eq!(
                engine.open_segment.lock().bundle_count(),
                0,
                "open segment should still be empty on second reopen"
            );

            assert_eq!(
                engine.expired_bundles(),
                0,
                "expired_bundles should be 0 \u{2014} cursor was persisted, no re-processing"
            );
        }
    }

    #[test]
    fn probe_set_permissions_support_returns_true_on_normal_filesystem() {
        let dir = tempdir().unwrap();
        assert!(
            probe_set_permissions_support(dir.path()),
            "set_permissions should succeed on a normal tmpdir filesystem"
        );
        // Probe file should be cleaned up -- no leftover files with the probe prefix
        let leftover: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.file_name()
                    .to_str()
                    .is_some_and(|n| n.starts_with(PERMS_PROBE_PREFIX))
            })
            .collect();
        assert!(
            leftover.is_empty(),
            "probe file should be removed after probing, found: {leftover:?}"
        );
    }

    #[tokio::test]
    async fn engine_stores_chmod_supported_flag() {
        let dir = tempdir().unwrap();
        let config = QuiverConfig::default().with_data_dir(dir.path());
        let engine = QuiverEngine::open(config, test_budget())
            .await
            .expect("engine opens");
        // On a normal test filesystem, chmod should be supported
        assert!(
            engine.set_permissions_supported,
            "set_permissions_supported should be true on a normal filesystem"
        );
    }

    /// Regression test: WAL replay must not deadlock under Backpressure policy
    /// when the budget is tight.
    ///
    /// The watermark design guarantees `hard_cap >= wal_max + 2 * segment_size`
    /// at engine open time, and finalization always proceeds (just calls
    /// `budget.add()`). This test verifies that replay succeeds under a
    /// tight budget that exactly covers the on-disk state.
    #[tokio::test]
    async fn wal_replay_under_tight_backpressure_budget_succeeds() {
        let dir = tempdir().expect("tempdir");

        // Segment target large enough that a single bundle doesn't trigger
        // finalization, but several bundles together do.
        let segment_target: u64 = 4 * 1024; // 4 KB
        let segment_config = SegmentConfig {
            target_size_bytes: NonZeroU64::new(segment_target).expect("non-zero"),
            ..Default::default()
        };
        // Use a small WAL config so that tight budgets can pass validation
        // (hard_cap >= wal_max + 2 * segment_size).
        let wal_config = WalConfig {
            max_size_bytes: NonZeroU64::new(64 * 1024).expect("non-zero"), // 64 KB
            max_rotated_files: 2,
            rotation_target_bytes: NonZeroU64::new(32 * 1024).expect("non-zero"),
            ..Default::default()
        };

        let config = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(segment_config.clone())
            .wal(wal_config.clone())
            .build()
            .expect("config valid");

        // Phase 1: Ingest with a generous budget.
        // We want some segments finalized on disk AND some un-finalized WAL
        // entries that will trigger finalization during replay.
        //
        // Each bundle of 50 rows ~= 1-2 KB.  With target = 4 KB we need
        // ~3-4 bundles to trigger finalization. Ingesting 12 bundles should
        // produce ~2-3 segments and leave a tail of un-finalized entries.
        let generous_budget = Arc::new(DiskBudget::new(
            100 * 1024 * 1024, // 100 MB
            segment_target,
            RetentionPolicy::Backpressure,
        ));

        {
            let engine = QuiverEngine::open(config.clone(), generous_budget)
                .await
                .expect("engine");

            for _ in 0..12 {
                let bundle = DummyBundle::with_rows(50);
                engine.ingest(&bundle).await.expect("ingest");
            }

            // Intentionally do NOT call shutdown so any un-finalized bundles
            // remain only in the WAL and must be replayed.
            flush_wal_for_replay(&engine).await;
        }

        // Measure what's on disk (segments + WAL).
        let segment_dir = dir.path().join("segments");
        let mut disk_segment_bytes: u64 = 0;
        if segment_dir.exists() {
            for entry in fs::read_dir(&segment_dir).expect("read segment dir") {
                let entry = entry.expect("entry");
                disk_segment_bytes += entry.metadata().expect("metadata").len();
            }
        }

        let wal_dir = dir.path().join("wal");
        let mut disk_wal_bytes: u64 = 0;
        for entry in fs::read_dir(&wal_dir).expect("read wal dir") {
            let entry = entry.expect("entry");
            disk_wal_bytes += entry.metadata().expect("metadata").len();
        }

        // Sanity: we should have BOTH segments and WAL data.
        assert!(
            disk_segment_bytes > 0,
            "expected finalized segments on disk"
        );
        assert!(disk_wal_bytes > 0, "expected WAL data on disk");

        // Phase 2: Reopen with a tight Backpressure budget.
        //
        // Set hard_cap = exact disk usage (or the minimum required by validation).
        // At startup, both WAL bytes and segment bytes are recorded via
        // `budget.add()`. The watermark design ensures finalization always
        // proceeds -- budget.add() is called after writing, and the
        // `hard_cap >= wal_max + 2 * segment_size` validation ensures
        // there is structural room for at least one finalization.
        let disk_total = disk_segment_bytes + disk_wal_bytes;
        let wal_max: u64 = wal_config.max_size_bytes.get();
        let min_budget = wal_max + 2 * segment_target; // QuiverEngine::open requires hard_cap >= wal_max + 2 * segment_size
        let tight_cap = disk_total.max(min_budget);
        let tight_budget = Arc::new(DiskBudget::new(
            tight_cap,
            segment_target,
            RetentionPolicy::Backpressure,
        ));

        let config2 = QuiverConfig::builder()
            .data_dir(dir.path())
            .segment(segment_config)
            .wal(wal_config)
            .build()
            .expect("config valid");

        // This open() must succeed.  The watermark budget allows finalization
        // to always proceed, and WAL bytes are released after purge.
        let engine = QuiverEngine::open(config2, tight_budget.clone())
            .await
            .expect(
                "engine open with tight budget should succeed; \
                 watermark budget allows finalization to always proceed",
            );

        // The engine should have replayed and finalized at least one segment
        // that was not present before restart.
        assert!(
            engine.total_segments_written() > 0,
            "expected at least one segment from WAL replay"
        );

        engine.shutdown().await.expect("shutdown");
    }
}
