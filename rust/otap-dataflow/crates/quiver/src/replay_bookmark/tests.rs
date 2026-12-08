// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::record_bundle::SlotId;
use crate::segment::{
    OpenSegment,
    test_utils::{TestBundle, make_batch, slot_descriptors, test_fingerprint, test_schema},
};
use std::num::NonZeroU64;
use std::os::unix::fs::symlink;
use tempfile::tempdir;

fn open(root: &Path, create: bool, mode: DurabilityMode) -> Result<Arc<ReplayBookmark>> {
    let request = BookmarkOpen {
        directory: None,
        create,
        name: "counter".into(),
        incarnation: 42,
        max_rotated_files: 10,
    };
    Ok(ReplayBookmark::open(root, Some(request), mode)?.expect("explicit replay owner"))
}

fn segment(text: &str) -> OpenSegment {
    let batch = make_batch(&test_schema(), &[1], &[text]);
    let bundle =
        TestBundle::new(slot_descriptors()).with_payload(SlotId::new(0), test_fingerprint(), batch);
    let mut segment = OpenSegment::new();
    let _ = segment.append(&bundle).expect("append checkpoint fixture");
    segment
}

/// Scenario: A borrowed parent is not private, a child name escapes it, or a child directory is replaced while a writer is running.
/// Guarantees: Invalid names and parents fail before provisioning; live name substitution fences admission without writing to the replacement.
#[tokio::test]
async fn owner_directory_is_one_private_child() {
    use crate::{QuiverConfig, QuiverEngine};
    use std::os::{fd::AsFd, unix::fs::PermissionsExt};
    let parent = tempdir().unwrap();
    let fd = File::open(parent.path()).unwrap();
    let builder =
        || QuiverEngine::builder(QuiverConfig::default()).create_replay_bookmark("owner", 1);
    for bad in ["", ".", "..", "../store", "a/b", "/absolute"] {
        assert!(builder().with_owner_directory(fd.as_fd(), bad).is_err());
    }
    fd.set_permissions(fs::Permissions::from_mode(0o750))
        .unwrap();
    assert!(
        builder()
            .with_owner_directory(fd.as_fd(), "store")
            .unwrap()
            .build()
            .await
            .is_err()
    );
    let store = parent.path().join("store");
    assert!(!store.exists());
    fd.set_permissions(fs::Permissions::from_mode(0o700))
        .unwrap();
    let engine = builder()
        .with_owner_directory(fd.as_fd(), "store")
        .unwrap()
        .build()
        .await
        .unwrap();
    let moved = parent.path().join("moved");
    fs::rename(&store, &moved).unwrap();
    fs::create_dir(&store).unwrap();
    let files = fs::read(moved.join(DIRECTORY).join("bookmark")).unwrap();
    assert!(
        engine
            .create_replay_checkpoint("metrics", NonZeroU64::MAX)
            .is_err()
    );
    assert_eq!(
        fs::read(moved.join(DIRECTORY).join("bookmark")).unwrap(),
        files
    );
    assert!(fs::read_dir(store).unwrap().next().is_none());
}

/// Scenario: A covered WAL rotation is renamed away, then a different regular file occupies its name.
/// Guarantees: Purge retains the pin until it can unlink the original, and an independent recovery reader cannot redirect the live append cursor.
#[test]
fn wal_purge_requires_the_original_rotation() {
    use std::io::{Seek, SeekFrom, Write};
    let parent = tempdir().unwrap();
    let root = parent.path().join("store");
    let owner = open(&root, true, DurabilityMode::Wal).unwrap();
    let files = owner.wal_files().unwrap();
    let mut writer = files.active_writer(true).unwrap();
    writer.write_all(b"first").unwrap();
    let mut reader = files.reader(None).unwrap();
    let _ = reader.seek(SeekFrom::Start(2)).unwrap();
    writer.write_all(b" tail").unwrap();
    files.rotate(1, false).unwrap();
    let canonical = root.join("wal").join("quiver.wal.1");
    let saved = parent.path().join("saved");
    fs::rename(&canonical, &saved).unwrap();
    fs::write(&canonical, b"other").unwrap();
    assert!(files.purge(1).is_err());
    assert_eq!(files.rotations(), [1]);
    assert_eq!(fs::read(&canonical).unwrap(), b"other");
    assert_eq!(fs::read(&saved).unwrap(), b"first tail");
    fs::remove_file(&canonical).unwrap();
    fs::rename(saved, &canonical).unwrap();
    files.purge(1).unwrap();
    assert!(!canonical.exists());
    assert!(files.rotations().is_empty());
}

/// Scenario: The previously published owner head exactly fits its byte budget; the proposed successor exceeds it.
/// Guarantees: Both reads and staged writes enforce the cap on the actual file, leaving a recoverable old head and at most one budget of speculative bytes.
#[test]
fn owner_checkpoint_enforces_the_physical_limit() {
    let parent = tempdir().unwrap();
    let root = parent.path().join("store");
    let owner = open(&root, true, DurabilityMode::SegmentOnly).unwrap();
    let files = ReplayCheckpoint::open(owner.clone(), "metrics", NonZeroU64::MAX, true).unwrap();
    drop(
        files
            .publish(segment("old"), |_| Ok::<_, SegmentError>(()))
            .unwrap(),
    );
    let dir = root.join("metrics_checkpoints");
    let previous = fs::read(dir.join("head.qseg")).unwrap();
    let size = previous.len() as u64;
    let files = ReplayCheckpoint::open(
        owner.clone(),
        "metrics",
        NonZeroU64::new(size - 1).unwrap(),
        false,
    )
    .unwrap();
    assert!(matches!(
        files.read(),
        Err(SegmentError::InvalidFormat { .. })
    ));
    drop(files);
    let files =
        ReplayCheckpoint::open(owner, "metrics", NonZeroU64::new(size).unwrap(), false).unwrap();
    assert_eq!(files.read().unwrap().file_size() as u64, size);
    let files = files.finish_recovery().unwrap();
    let result = files.publish(
        segment(&"z".repeat(previous.len() * 2)),
        |_| -> std::result::Result<(), SegmentError> {
            panic!("over-budget bytes must not reach validation")
        },
    );
    assert!(result.is_err());
    assert_eq!(fs::read(dir.join("head.qseg")).unwrap(), previous);
    assert!(fs::metadata(dir.join("head.tmp")).unwrap().len() <= size);
}

/// Scenario: A checkpoint object's name is replaced with an identical regular file while the owner still holds the original inode.
/// Guarantees: Reads and retirement reject the substitution instead of serving or unlinking the replacement.
#[test]
fn checkpoint_object_retirement_requires_the_held_inode() {
    let parent = tempdir().unwrap();
    let root = parent.path().join("store");
    let owner = open(&root, true, DurabilityMode::SegmentOnly).unwrap();
    let mut files = ReplayCheckpoint::open(owner, "metrics", NonZeroU64::MAX, true)
        .unwrap()
        .with_object_slots(std::num::NonZeroU8::MIN, NonZeroU64::new(32 << 10).unwrap())
        .unwrap();
    let slot = files.write_object(segment("range")).unwrap();
    let path = root
        .join("metrics_checkpoints")
        .join(format!("object-{slot:02x}.qseg"));
    let saved = parent.path().join("original");
    fs::rename(&path, &saved).unwrap();
    let _ = fs::copy(&saved, &path).unwrap();
    assert!(files.read_object(slot).is_err());
    assert!(files.retain_objects(&[]).is_err());
    assert_eq!(fs::read(path).unwrap(), fs::read(saved).unwrap());
}

/// Scenario: A new companion segment exceeds its own byte limit while an earlier head remains published.
/// Guarantees: The speculative slot cannot exceed its budget or become a head; reopening the validated head allows the partial slot to be retired.
#[test]
fn interrupted_checkpoint_object_is_bounded_and_reclaimable() {
    let parent = tempdir().unwrap();
    let root = parent.path().join("store");
    let owner = open(&root, true, DurabilityMode::SegmentOnly).unwrap();
    let limit = NonZeroU64::new(8192).unwrap();
    let open_files = |create| {
        ReplayCheckpoint::open(owner.clone(), "metrics", NonZeroU64::MAX, create)
            .unwrap()
            .with_object_slots(std::num::NonZeroU8::MIN, limit)
            .unwrap()
    };
    let mut files = open_files(true)
        .publish(segment("old"), |_| Ok::<_, SegmentError>(()))
        .unwrap();
    let dir = root.join("metrics_checkpoints");
    let head = fs::read(dir.join("head.qseg")).unwrap();
    assert!(files.write_object(segment(&"x".repeat(16_384))).is_err());
    let object = dir.join("object-00.qseg");
    assert!(fs::metadata(&object).unwrap().len() <= limit.get());
    assert_eq!(fs::read(dir.join("head.qseg")).unwrap(), head);
    drop(files);
    let files = open_files(false);
    assert_eq!(files.read().unwrap().bundle_count(), 1);
    let mut files = files.finish_recovery().unwrap();
    files.retain_objects(&[]).unwrap();
    assert!(!object.exists());
}

/// Scenario: The staging name changes after the owner validates its segment, with the checkpoint handle as the only remaining lock holder.
/// Guarantees: The worker retains the raw writer lock during readback and cannot install an unverified replacement under the head name.
#[test]
fn owner_readback_cannot_publish_swapped_staging() {
    let parent = tempdir().unwrap();
    let root = parent.path().join("store");
    let owner = open(&root, true, DurabilityMode::SegmentOnly).unwrap();
    let files = ReplayCheckpoint::open(owner, "metrics", NonZeroU64::MAX, true).unwrap();
    let files = files
        .publish(segment("old"), |_| Ok::<_, SegmentError>(()))
        .unwrap();
    let dir = root.join("metrics_checkpoints");
    let previous = fs::read(dir.join("head.qseg")).unwrap();
    let result = files.publish(segment("next"), |staged| {
        assert_eq!(staged.bundle_count(), 1);
        assert!(open(&root, false, DurabilityMode::SegmentOnly).is_err());
        fs::rename(dir.join("head.tmp"), parent.path().join("validated"))?;
        fs::write(dir.join("head.tmp"), b"foreign temporary")?;
        Ok::<_, SegmentError>(())
    });
    assert!(result.is_err());
    assert_eq!(
        fs::read(dir.join("head.tmp")).unwrap(),
        b"foreign temporary"
    );
    assert_eq!(fs::read(dir.join("head.qseg")).unwrap(), previous);
}

async fn publish_first(owner: &Arc<ReplayBookmark>) -> Result<()> {
    let permit = owner.lock_update().await?;
    owner.publish(SegmentSeq::new(0), 0, &permit)
}

/// Scenario: While a writer holds its lock, the store, registry directory, or authoritative file is replaced at the original name.
/// Guarantees: Even a byte-identical replacement cannot receive a publication; both heads remain unchanged and the writer is fenced.
#[tokio::test]
async fn substituted_namespace_never_accepts_progress() {
    for changed in ["store", "registry", "head"] {
        let parent = tempdir().unwrap();
        let root = parent.path().join("store");
        let owner = open(&root, true, DurabilityMode::SegmentOnly).unwrap();
        let registry = root.join(DIRECTORY);
        let head = registry.join("bookmark");
        let old = parent.path().join("original");
        let bytes = fs::read(&head).unwrap();
        let held_head = match changed {
            "store" => {
                fs::rename(&root, &old).unwrap();
                fs::create_dir_all(&registry).unwrap();
                old.join(DIRECTORY).join("bookmark")
            }
            "registry" => {
                fs::rename(&registry, &old).unwrap();
                fs::create_dir(&registry).unwrap();
                old.join("bookmark")
            }
            _ => {
                fs::rename(&head, &old).unwrap();
                old
            }
        };
        fs::write(&head, &bytes).unwrap();
        assert!(publish_first(&owner).await.is_err(), "{changed}");
        assert!(owner.check_writable().is_err());
        assert_eq!(owner.end(), 0);
        assert_eq!(fs::read(&head).unwrap(), bytes);
        assert_eq!(fs::read(held_head).unwrap(), bytes);
    }
}

/// Scenario: An interrupted update leaves staging beside a damaged, then restored, WAL bookmark.
/// Guarantees: Recovery never promotes or truncates staging; a later confirmed admission replaces it with a new inode and survives reopen.
#[tokio::test]
async fn resumed_writer_replaces_only_known_staging() {
    let parent = tempdir().unwrap();
    let root = parent.path().join("store");
    let registry = root.join(DIRECTORY);
    let head = registry.join("bookmark");
    let stage = registry.join("bookmark.tmp");
    drop(open(&root, true, DurabilityMode::Wal).unwrap());
    let genesis = fs::read(&head).unwrap();
    fs::write(&stage, b"interrupted").unwrap();
    let mut previous_stage = File::open(&stage).unwrap();
    fs::write(&head, b"damaged").unwrap();
    assert!(open(&root, false, DurabilityMode::Wal).is_err());
    assert_eq!(fs::read(&stage).unwrap(), b"interrupted");
    fs::write(&head, genesis).unwrap();
    let owner = open(&root, false, DurabilityMode::Wal).unwrap();
    assert_eq!(owner.wal_coverage().unwrap().accepted, 0);
    assert!(stage.exists());
    let admission = owner.begin_admission(owner.lock_update().await.unwrap());
    admission.accept(0, 123).unwrap();
    admission.finish();
    drop(owner);
    let mut old = String::new();
    let _ = previous_stage.read_to_string(&mut old).unwrap();
    assert_eq!(old, "interrupted");
    assert!(!stage.exists());
    assert_eq!(
        open(&root, false, DurabilityMode::Wal)
            .unwrap()
            .wal_coverage()
            .unwrap()
            .accepted,
        123
    );
}

/// Scenario: The registry directory is a symbolic link, or its head or staging name aliases another file on reopen.
/// Guarantees: Explicit resume refuses the layout before touching either the linked file or any speculative bytes.
#[test]
fn refuses_linked_registry_artifacts() {
    for (name, hard) in [
        ("bookmark", false),
        ("bookmark", true),
        ("bookmark.tmp", false),
        ("bookmark.tmp", true),
    ] {
        let parent = tempdir().unwrap();
        let root = parent.path().join("store");
        drop(open(&root, true, DurabilityMode::SegmentOnly).unwrap());
        let registry = root.join(DIRECTORY);
        let head = registry.join("bookmark");
        let bytes = fs::read(&head).unwrap();
        let other = parent.path().join("other");
        fs::write(&other, &bytes).unwrap();
        if name == "bookmark" {
            fs::remove_file(&head).unwrap();
        }

        let entry = registry.join(name);
        if hard {
            fs::hard_link(&other, &entry).unwrap();
        } else {
            symlink(&other, &entry).unwrap();
        }
        assert!(open(&root, false, DurabilityMode::SegmentOnly).is_err());
        assert_eq!(fs::read(&other).unwrap(), bytes);
    }
    let parent = tempdir().unwrap();
    let root = parent.path().join("store");
    drop(open(&root, true, DurabilityMode::SegmentOnly).unwrap());
    let moved = parent.path().join("moved");
    fs::rename(root.join(DIRECTORY), &moved).unwrap();
    symlink(&moved, root.join(DIRECTORY)).unwrap();
    assert!(open(&root, false, DurabilityMode::SegmentOnly).is_err());
}

/// Scenario: A regular staging file either appears after open or replaces the interrupted temporary inspected during resume.
/// Guarantees: Publication rejects the foreign entry without overwriting or unlinking it, and leaves the previous bookmark authoritative.
#[tokio::test]
async fn refuses_unexpected_staging_at_publication() {
    for interrupted in [false, true] {
        let parent = tempdir().unwrap();
        let root = parent.path().join("store");
        let registry = root.join(DIRECTORY);
        let head = registry.join("bookmark");
        let stage = registry.join("bookmark.tmp");
        let mut owner = open(&root, true, DurabilityMode::SegmentOnly).unwrap();
        let previous = fs::read(&head).unwrap();
        if interrupted {
            drop(owner);
            fs::write(&stage, b"partial").unwrap();
            owner = open(&root, false, DurabilityMode::SegmentOnly).unwrap();
            fs::rename(&stage, parent.path().join("old-temp")).unwrap();
        }
        fs::write(&stage, b"unexpected").unwrap();
        assert!(publish_first(&owner).await.is_err());
        assert!(owner.check_writable().is_err());
        assert_eq!(fs::read(&stage).unwrap(), b"unexpected");
        assert_eq!(fs::read(&head).unwrap(), previous);
    }
}
