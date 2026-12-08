// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{MAX_OVERLAYS, Reads, Result, SLOT};
use arrow::array::RecordBatch;
use otel_arrow_dfe_quiver::segment::SegmentReader;
use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    path::{Path, PathBuf},
};

pub(in super::super) const MAX_PACK_WIDTH: usize = 32;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub(super) enum Layer {
    Separate(u64),
    Packed {
        generation: u64,
        first_slot: usize,
        bundle: usize,
    },
}

impl Layer {
    pub(super) fn generation(self) -> u64 {
        match self {
            Self::Separate(g) | Self::Packed { generation: g, .. } => g,
        }
    }

    pub(super) fn filename(self, slot: usize) -> String {
        match self {
            Self::Separate(g) => format!("{g}-{slot}.qseg"),
            Self::Packed {
                generation,
                first_slot,
                ..
            } => format!("pack-{generation}-{first_slot}.qseg"),
        }
    }
}

// Per scan or writer transaction, never shared across cuts or clients. Only
// packs benefit from reuse: a standalone file belongs to exactly one range.
#[derive(Default)]
pub(super) struct Files {
    packs: VecDeque<((u64, usize), SegmentReader)>,
    pub(super) reads: Reads,
}

impl Files {
    fn open(&mut self, path: PathBuf) -> Result<SegmentReader> {
        let reader = SegmentReader::open_mmap(path)?;
        let size = reader.file_size();
        self.reads.files += 1;
        self.reads.bytes += size;
        self.reads.largest = self.reads.largest.max(size);
        Ok(reader)
    }

    pub(super) fn batch(&mut self, root: &Path, slot: usize, layer: Layer) -> Result<RecordBatch> {
        let single;
        let (reader, index) = match layer {
            Layer::Separate(_) => {
                single = self.open(root.join(layer.filename(slot)))?;
                if single.manifest().len() != 1 {
                    return Err("expected a single-bundle segment".into());
                }
                (&single, 0)
            }
            Layer::Packed {
                generation,
                first_slot,
                bundle,
            } => {
                let key = (generation, first_slot);
                let pos = if let Some(i) = self.packs.iter().position(|(id, _)| *id == key) {
                    i
                } else {
                    if self.packs.len() == MAX_OVERLAYS {
                        let _ = self.packs.pop_front();
                    }
                    let reader = self.open(root.join(layer.filename(slot)))?;
                    if reader.manifest().len() > MAX_PACK_WIDTH {
                        return Err("oversized patch pack".into());
                    }
                    self.packs.push_back((key, reader));
                    let held = self.packs.iter().map(|(_, r)| r.file_size()).sum();
                    self.reads.peak_pack_cache = self.reads.peak_pack_cache.max(held);
                    self.packs.len() - 1
                };
                (&self.packs[pos].1, bundle)
            }
        };
        let entry = reader.manifest().get(index).ok_or("missing range bundle")?;
        reader
            .read_bundle(entry)?
            .into_payloads()
            .remove(&SLOT)
            .ok_or_else(|| "missing requests table".into())
    }
}
