// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::os::unix::fs::symlink;
use tempfile::tempdir;

fn open(root: &Path, create: bool, mode: DurabilityMode) -> Result<Arc<ReplayBookmark>> {
    let request = BookmarkOpen {
        create,
        name: "counter".into(),
        incarnation: 42,
    };
    Ok(ReplayBookmark::open(root, Some(request), mode)?.expect("explicit replay owner"))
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
