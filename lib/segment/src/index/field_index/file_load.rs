//! How an on-disk field index reads its files when it opens.
//!
//! Callers pass the user-facing [`Memory`](crate::types::Memory) placement. Each index decides
//! per file what that placement means: some files are read up front even when the index is
//! cold, others are left on disk even when it is pinned, because the in-RAM load never reads
//! them.

use common::universal_io::Populate;

/// Step of opening an index that a populate mode is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenStage {
    /// The open itself: files read up front are populated before it returns.
    Open,
    /// The background prefetch scheduled before the open (`preopen`).
    Preopen,
}

/// Whether an index reads one of its files up front when it opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileLoad {
    /// Read the whole file into the page cache on open.
    Populate,
    /// Leave the file on disk; pages are read when accessed.
    Lazy,
}

impl FileLoad {
    pub fn populate(self, stage: OpenStage) -> Populate {
        match (self, stage) {
            (Self::Lazy, OpenStage::Open | OpenStage::Preopen) => Populate::No,
            (Self::Populate, OpenStage::Open) => Populate::Blocking,
            (Self::Populate, OpenStage::Preopen) => Populate::PreferBackground,
        }
    }
}
