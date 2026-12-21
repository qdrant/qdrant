pub mod bitmask;
pub(super) mod pages;
mod reader;
mod view;

use std::borrow::Cow;
use std::cmp;
use std::path::PathBuf;
use std::sync::Arc;

use common::ambient::hw::HwMetric;
use common::generic_consts::{AccessPattern, Sequential};
use common::is_alive_lock::IsAliveLock;
use common::universal_io::{Populate, UniversalWrite, UniversalWriteFs, UserData};
use itertools::Itertools;
use parking_lot::RwLock;
pub(super) use reader::GridstoreReader;
pub(super) use view::GridstoreView;

use self::bitmask::Bitmask;
use self::pages::{Pages, page_path};
use super::reader::CONFIG_FILENAME;
use super::{Flusher, ITER_BATCH_SIZE, iter_batch_in_order};
use crate::Result;
use crate::blob::Blob;
use crate::config::{GridstoreConfig, StorageConfig};
use crate::error::BlobstoreError;
use crate::tracker::{BlockOffset, PageId, PendingCapture, PointOffset, Tracker, ValuePointer};

/// Read-write storage for values of type `V`, operating in mutable mode.
///
/// Values can be updated and deleted. Freed blocks are tracked with a bitmask, gaps and
/// regions, so that the space can be reused.
///
/// Uses `Arc<RwLock<...>>` for pages and tracker to support concurrent flushing.
/// Assumes sequential IDs to the values (0, 1, 2, 3, ...)
#[derive(Debug)]
pub struct Gridstore<V, S>
where
    S: UniversalWrite + 'static,
{
    pub(super) config: GridstoreConfig,
    pub(super) tracker: Arc<RwLock<Tracker<S>>>,
    pub(super) pages: Arc<RwLock<Pages<S>>>,
    /// MmapBitmask to represent which "blocks" of data in the pages are used and which are free.
    ///
    /// 0 is free, 1 is used.
    pub(super) bitmask: Arc<RwLock<Bitmask<S>>>,
    pub(super) base_path: PathBuf,
    pub(super) _value_type: std::marker::PhantomData<V>,
    /// Lock to prevent concurrent flushes and used for waiting for ongoing flushes to finish.
    is_alive_flush_lock: IsAliveLock,
    /// Whether the region gaps have been rebuilt from the bitmask since startup
    ///
    /// An unclean shutdown can leave persisted gaps inconsistent with the bitmask. If we detect
    /// this case at runtime, rebuild the gaps from the bitmask, at most once.
    pub(super) gaps_rebuilt: bool,
}

impl<V, S> Gridstore<V, S>
where
    V: Blob,
    S: UniversalWrite + 'static,
{
    /// Create a [`GridstoreView`] by locking pages and tracker, then call `f` with the view.
    pub(super) fn with_view<R>(
        &self,
        f: impl FnOnce(GridstoreView<'_, V, S, Tracker<S>>) -> R,
    ) -> R {
        let pages = self.pages.read();
        let tracker = self.tracker.read();
        f(GridstoreView::new(&self.config, &tracker, &pages))
    }

    /// List all files belonging to this storage (tracker, pages, bitmask, config).
    pub(super) fn files(&self) -> Vec<PathBuf> {
        let tracker = self.tracker.read();
        let pages = self.pages.read();
        let num_pages = pages.num_pages();

        let mut paths = Vec::with_capacity(num_pages + 2);
        for tracker_file in tracker.files() {
            paths.push(tracker_file);
        }
        for page_id in 0..num_pages as PageId {
            paths.push(pages.page_path(page_id));
        }
        paths.push(self.base_path.join(CONFIG_FILENAME));
        for bitmask_file in self.bitmask.read().files() {
            paths.push(bitmask_file);
        }
        paths
    }

    pub(super) fn immutable_files(&self) -> Vec<PathBuf> {
        vec![self.base_path.join(CONFIG_FILENAME)]
    }

    /// Initializes a new storage with a single empty page.
    ///
    /// `base_path` is the directory where the storage files will be stored.
    /// It should exist already.
    pub(super) fn new(fs: &S::Fs, base_path: PathBuf, config: GridstoreConfig) -> Result<Self> {
        let config_path = base_path.join(CONFIG_FILENAME);

        let bitmask = Bitmask::create(fs, &base_path, config.clone())?;

        let storage = Self {
            tracker: Arc::new(RwLock::new(Tracker::new(fs, &base_path, None)?)),
            pages: Arc::new(RwLock::new(Pages::new(base_path.clone(), true))),
            base_path,
            config,
            _value_type: std::marker::PhantomData,
            bitmask: Arc::new(RwLock::new(bitmask)),
            is_alive_flush_lock: IsAliveLock::new(),
            gaps_rebuilt: false,
        };

        let new_page_id = storage.next_page_id();
        let path = page_path(&storage.base_path, new_page_id);
        storage.create_page_file(fs, &path)?;
        storage.pages.write().attach_page(fs, &path, Populate::No)?;

        let config_bytes = serde_json::to_vec(&StorageConfig::Mutable(storage.config.clone()))?;
        fs.atomic_save(&config_path, &config_bytes)?;

        Ok(storage)
    }

    /// Open an existing storage at the given path, with the already read config.
    ///
    /// Uses the bitmask to infer page count for consistency with the write path.
    pub(super) fn open(
        fs: &S::Fs,
        base_path: PathBuf,
        config: GridstoreConfig,
        populate: Populate,
    ) -> Result<Self> {
        // Writable store: open pages and tracker writable so it can append.
        let mut tracker = Tracker::open(fs, &base_path, populate, true)?;
        tracker.replay_journal(fs)?;
        let mut bitmask = Bitmask::open(fs, &base_path, config.clone())?;
        let num_pages = bitmask.infer_num_pages();

        let pages = Pages::open(fs, &base_path, true, populate)?;
        let loaded_pages = pages.num_pages();

        if loaded_pages != num_pages {
            return Err(BlobstoreError::service_error(format!(
                "Inconsistent number of gridstore pages at {base_path:?}: expected {num_pages}, but found {loaded_pages}",
            )));
        }

        // The region gaps are persisted separately from the bitmask without ordering guarantees,
        // so an unclean shutdown can leave them covering a different number of regions (e.g.
        // phantom entries from a lost `extend` writeback). Such entries would make page creation
        // panic, so repair a length divergence up front — the check is a cheap length
        // comparison. Content-level staleness is still repaired lazily, see
        // `find_or_create_available_blocks`.
        let mut gaps_rebuilt = false;
        if bitmask.gaps_length_mismatch()?.is_some() {
            log::warn!(
                "Detected region gaps length mismatch for Gridstore bitmask at {base_path:?}, rebuilding gaps from the bitmask",
            );
            // Replaces the gaps file, which must happen before anything else can map it.
            bitmask = bitmask.into_rebuilt_gaps(fs)?;
            gaps_rebuilt = true;
        }

        Ok(Self {
            config,
            tracker: Arc::new(RwLock::new(tracker)),
            pages: Arc::new(RwLock::new(pages)),
            bitmask: Arc::new(RwLock::new(bitmask)),
            base_path,
            _value_type: std::marker::PhantomData,
            is_alive_flush_lock: IsAliveLock::new(),
            gaps_rebuilt,
        })
    }

    /// Don't journal pointer writes on flush, see [`Blobstore::disable_journal`].
    ///
    /// [`Blobstore::disable_journal`]: super::Blobstore::disable_journal
    #[allow(clippy::needless_pass_by_ref_mut)]
    pub(super) fn disable_journal(&mut self) {
        self.tracker.write().disable_journal();
    }

    /// Create a new page and return its id.
    #[allow(clippy::needless_pass_by_ref_mut)]
    pub(super) fn create_new_page(&mut self, fs: &S::Fs) -> Result<u32> {
        let new_page_id = self.next_page_id();
        let path = page_path(&self.base_path, new_page_id);
        self.create_page_file(fs, &path)?;
        self.pages.write().attach_page(fs, &path, Populate::No)?;

        self.bitmask.write().cover_new_page(fs)?;

        Ok(new_page_id)
    }

    fn create_page_file(&self, fs: &S::Fs, path: &std::path::Path) -> Result<()> {
        fs.create(path, self.config.page_size_bytes)?;
        Ok(())
    }

    fn find_or_create_available_blocks(
        &mut self,
        fs: &S::Fs,
        num_blocks: u32,
    ) -> Result<(PageId, BlockOffset)> {
        debug_assert!(num_blocks > 0, "num_blocks must be greater than 0");

        if let Some(available) = self.try_find_or_create_available_blocks(fs, num_blocks)? {
            return Ok(available);
        }

        // No fitting gap was found even though enough pages should be covered by now. This signals
        // the gaps are inconsistent with the bitmask. Stale gaps can occur after an unclean
        // shutdown. Rebuild the gaps at most once from the bitmask and try again.
        if self.gaps_rebuilt {
            panic!(
                "No available blocks in gridstore at {:?} after creating a new page, \
                 even though the region gaps have already been rebuilt",
                self.base_path,
            );
        }
        self.gaps_rebuilt = true;

        log::warn!(
            "Detected inconsistent region gaps for Gridstore bitmask at {:?}, rebuilding gaps from the bitmask",
            self.base_path,
        );
        self.bitmask.write().rebuild_gaps()?;

        Ok(self
            .try_find_or_create_available_blocks(fs, num_blocks)?
            .expect("New page has just been created and gaps have just been rebuilt"))
    }

    /// Find a spot for `num_blocks` contiguous blocks, creating new pages as needed.
    ///
    /// Returns `None` if no spot was found even after page creation, which only happens when the
    /// region gaps are inconsistent with the bitmask.
    fn try_find_or_create_available_blocks(
        &mut self,
        fs: &S::Fs,
        num_blocks: u32,
    ) -> Result<Option<(PageId, BlockOffset)>> {
        let bitmask_guard = self.bitmask.read();
        if let Some((page_id, block_offset)) = bitmask_guard.find_available_blocks(num_blocks)? {
            return Ok(Some((page_id, block_offset)));
        }
        let trailing_free_blocks = bitmask_guard.trailing_free_blocks()?;

        drop(bitmask_guard);

        let missing_blocks = num_blocks.saturating_sub(trailing_free_blocks) as usize;

        let num_pages =
            (missing_blocks * self.config.block_size_bytes).div_ceil(self.config.page_size_bytes);
        for _ in 0..num_pages {
            self.create_new_page(fs)?;
        }

        self.bitmask.read().find_available_blocks(num_blocks)
    }

    /// Write value into a new cell, considering that it can span more than one page.
    #[allow(clippy::needless_pass_by_ref_mut)]
    fn write_into_pages(
        &mut self,
        value: &[u8],
        start_page_id: PageId,
        block_offset: BlockOffset,
    ) -> Result<()> {
        let pointer = ValuePointer::new(start_page_id, block_offset, value.len() as u32);
        self.pages
            .write()
            .write_to_pages(pointer, value, &self.config)
    }

    /// Put a value in the storage.
    ///
    /// Returns true if the value existed previously and was updated, false if it was newly inserted.
    pub(super) fn put_value(
        &mut self,
        fs: &S::Fs,
        point_offset: PointOffset,
        value: &V,
        hw_metric: HwMetric,
    ) -> Result<bool> {
        self.put_value_bytes(fs, point_offset, value.to_bytes(), hw_metric)
    }

    /// Put an already serialized value in the storage.
    ///
    /// `value_bytes` must be the value in its [`Blob`] encoding, uncompressed. Compression is
    /// applied here with the local storage config.
    ///
    /// Returns true if the value existed previously and was updated, false if it was newly inserted.
    pub(super) fn put_value_bytes(
        &mut self,
        fs: &S::Fs,
        point_offset: PointOffset,
        value_bytes: Vec<u8>,
        hw_metric: HwMetric,
    ) -> Result<bool> {
        // This function needs to NOT corrupt data in case of a crash.
        //
        // Since we cannot know deterministically when a write is persisted without flushing explicitly,
        // and we don't want to flush on every write, we decided to follow this approach:
        // ┌─────────┐           ┌───────┐┌────┐┌────┐   ┌───────┐                            ┌─────┐
        // │put_value│           │Tracker││Page││Gaps│   │Bitmask│                            │flush│
        // └────┬────┘           └───┬───┘└─┬──┘└─┬──┘   └───┬───┘                            └──┬──┘
        //      │                    │      │     │          │                                   │
        //      │            Find a spot to write │          │                                   │
        //      │───────────────────────────────────────────>│                                   │
        //      │                    │      │     │          │                                   │
        //      │              Page id + offset   │          │                                   │
        //      │<───────────────────────────────────────────│                                   │
        //      │                    │      │     │          │                                   │
        //      │    Write data to page     │     │          │                                   │
        //      │──────────────────────────>│     │          │                                   │
        //      │                    │      │     │          │                                   │
        //      │                Mark as used     │          │                                   │
        //      │───────────────────────────────────────────>│                                   │
        //      │                    │      │     │          │                                   │
        //      │                    │      │     │Update gap│                                   │
        //      │                    │      │     │<─────────│                                   │
        //      │                    │      │     │          │                                   │
        //      │Set pointer (in-ram)│      │     │          │                                   │
        //      │───────────────────>│      │     │          │                                   │
        //      │                    │      │     │          │                                   │
        //      │                    │      │     │          │               flush               │
        //      │                    │      │     │          │<──────────────────────────────────│
        //      │                    │      │     │          │                                   │
        //      │                    │      │     │  flush   │                                   │
        //      │                    │      │     │<─────────│                                   │
        //      │                    │      │     │          │                                   │
        //      │                    │      │     │          │      flush                        │
        //      │                    │      │<───────────────────────────────────────────────────│
        //      │                    │      │     │          │                                   │
        //      │                    │      │     │   Write from memory AND flush                │
        //      │                    │<──────────────────────────────────────────────────────────│
        //      │                    │      │     │          │                                   │
        //      │                    │      │     │          │Mark all old as available and flush│
        //      │                    │      │     │          │<──────────────────────────────────│
        // ┌────┴────┐           ┌───┴───┐┌─┴──┐┌─┴──┐   ┌───┴───┐                            ┌──┴──┐
        // │put_value│           │Tracker││Page││Gaps│   │Bitmask│                            │flush│
        // └─────────┘           └───────┘└────┘└────┘   └───────┘                            └─────┘
        //
        // In case of crashing somewhere in the middle of this operation, the worst
        // that should happen is that we mark more cells as used than they actually are,
        // so will never reuse such space, but data will not be corrupted.

        let comp_value = self.with_view(|view| view.compress(value_bytes));
        let value_size = comp_value.len();

        hw_metric.bump(value_size);

        let required_blocks = Self::blocks_for_value(value_size, self.config.block_size_bytes);
        let (start_page_id, block_offset) =
            self.find_or_create_available_blocks(fs, required_blocks)?;

        self.write_into_pages(&comp_value, start_page_id, block_offset)?;

        self.bitmask
            .write()
            .mark_blocks(start_page_id, block_offset, required_blocks, true)?;

        let mut tracker_guard = self.tracker.write();
        let is_update = tracker_guard.has_pointer(point_offset)?;
        tracker_guard.set(
            point_offset,
            ValuePointer::new(start_page_id, block_offset, value_size as u32),
        );

        Ok(is_update)
    }

    /// Delete a value from the storage.
    ///
    /// Returns whether there was a value.
    #[allow(clippy::needless_pass_by_ref_mut)]
    pub(super) fn delete_value(&mut self, point_offset: PointOffset) -> Result<bool> {
        Ok(self.tracker.write().unset(point_offset)?.is_some())
    }

    /// Clear the storage, going back to the initial state.
    ///
    /// Completely wipes the storage, and recreates it with a single empty page.
    pub(super) fn clear(&mut self, fs: &S::Fs) -> Result<()> {
        self.is_alive_flush_lock.blocking_mark_dead();
        self.pages.write().clear();

        fs.remove_dir(&self.base_path)?;
        fs.create_dir(&self.base_path)?;

        *self = Self::new(fs, self.base_path.clone(), self.config.clone())?;

        Ok(())
    }

    /// Wipe the storage, drop all pages and delete the base directory.
    ///
    /// Takes ownership because this function leaves Gridstore in an inconsistent state which does
    /// not allow further usage. Use [`clear`](Self::clear) instead to clear and reuse the storage.
    pub(super) fn wipe(self, fs: &S::Fs) -> Result<()> {
        let Self {
            tracker,
            pages,
            bitmask,
            base_path,
            config: _,
            _value_type,
            is_alive_flush_lock,
            gaps_rebuilt: _,
        } = self;

        is_alive_flush_lock.blocking_mark_dead();
        drop((tracker, pages, bitmask));

        fs.remove_dir(&base_path)?;
        Ok(())
    }

    /// Return the storage size in bytes (precise, based on bitmask occupancy).
    pub(super) fn get_storage_size_bytes(&self) -> Result<usize> {
        self.bitmask.read().get_storage_size_bytes()
    }

    pub(super) fn get_value<P: AccessPattern>(
        &self,
        point_offset: PointOffset,
        hw_metric: HwMetric,
    ) -> Result<Option<V>> {
        self.with_view(|view| view.get_value::<P>(point_offset, hw_metric))
    }

    /// Get the serialized value for a given point offset.
    ///
    /// The returned bytes are the value in its [`Blob`] encoding, always decompressed.
    pub(super) fn get_value_bytes<P: AccessPattern>(
        &self,
        point_offset: PointOffset,
        hw_metric: HwMetric,
    ) -> Result<Option<Vec<u8>>> {
        self.with_view(|view| {
            let bytes = view.get_value_bytes::<P>(point_offset, hw_metric)?;
            Ok(bytes.map(Cow::into_owned))
        })
    }

    /// Iterate over all given values and execute callback for each one.
    ///
    /// Return `false` from the callback to stop iteration early.
    pub(super) fn read_values<P, U, E>(
        &self,
        point_offsets: impl Iterator<Item = (U, PointOffset)>,
        mut callback: impl FnMut(U, PointOffset, Option<V>) -> Result<(), E>,
        hw_metric: Option<HwMetric>,
    ) -> Result<(), E>
    where
        P: AccessPattern,
        U: UserData,
        E: From<BlobstoreError>,
    {
        self.with_view(|view| {
            view.read_values::<P, _, _>(
                point_offsets,
                move |user_data, point_offset, value| -> Result<_, E> {
                    callback(user_data, point_offset, value)?;
                    Ok(true)
                },
                hw_metric,
            )
        })?;

        Ok(())
    }

    /// Byte-blob analogue of [`Self::read_values`].
    pub(super) fn read_values_bytes<P, U, E>(
        &self,
        point_offsets: impl Iterator<Item = (U, PointOffset)>,
        mut callback: impl FnMut(U, PointOffset, Option<&[u8]>) -> Result<(), E>,
        hw_metric: Option<HwMetric>,
    ) -> Result<(), E>
    where
        P: AccessPattern,
        U: UserData,
        E: From<BlobstoreError>,
    {
        self.with_view(|view| {
            view.read_values_bytes::<P, _, _>(
                point_offsets,
                move |user_data, point_offset, bytes| -> Result<_, E> {
                    callback(user_data, point_offset, bytes)?;
                    Ok(true)
                },
                hw_metric,
            )
        })?;

        Ok(())
    }

    #[cfg(test)]
    pub(super) fn get_pointer(&self, point_offset: PointOffset) -> Option<ValuePointer> {
        use crate::tracker::TrackerRead as _;
        self.tracker
            .read()
            .get::<common::generic_consts::Random>(point_offset)
            .ok()
            .flatten()
    }

    pub(super) fn max_point_offset(&self) -> PointOffset {
        self.tracker.read().pointer_count()
    }

    /// Iterate over all values in ascending order of point offsets and execute callback for each
    /// one. Missing values are skipped.
    ///
    /// Return `false` from the callback to stop iteration early.
    pub(super) fn iter<F, E>(&self, mut callback: F, hw_metric: HwMetric) -> Result<(), E>
    where
        F: FnMut(PointOffset, V) -> Result<bool, E>,
        E: From<BlobstoreError>,
    {
        let mut current_offset = 0;
        let mut max_offset = PointOffset::MAX;

        let mut should_continue = true;
        let mut batch = Vec::new();

        while current_offset < max_offset && should_continue {
            // Iterate in batches to allow releasing read locks
            //
            // See:
            // - https://github.com/qdrant/qdrant/pull/7983
            // - https://github.com/qdrant/qdrant/pull/8248
            self.with_view(|view| -> Result<_, E> {
                max_offset = view.max_point_offset()?;

                if current_offset >= max_offset {
                    return Ok(());
                }

                let end_offset = current_offset.saturating_add(ITER_BATCH_SIZE);
                let end_offset = cmp::min(end_offset, max_offset);

                let point_offsets =
                    (current_offset..end_offset).map(|point_offset| ((), point_offset));

                should_continue = iter_batch_in_order(
                    &mut batch,
                    |batch| {
                        view.read_values::<Sequential, _, _>(
                            point_offsets,
                            |_, point_offset, value| -> Result<_, E> {
                                batch.extend(value.map(|value| (point_offset, value)));
                                Ok(true)
                            },
                            Some(hw_metric),
                        )?;
                        Ok(())
                    },
                    &mut callback,
                )?;

                if should_continue {
                    current_offset = end_offset;
                }

                Ok(())
            })?;
        }

        Ok(())
    }
}

impl<V, S: UniversalWrite + 'static> Gridstore<V, S> {
    fn next_page_id(&self) -> PageId {
        self.pages.read().num_pages() as PageId
    }

    #[inline]
    fn blocks_for_value(value_size: usize, block_size: usize) -> u32 {
        value_size.div_ceil(block_size).try_into().unwrap()
    }

    /// Create flusher that durably persists all pending changes when invoked.
    pub(super) fn flusher(&self, fs: &S::Fs) -> Flusher {
        let pending = match self.tracker.read().capture_pending() {
            Ok(pending) => pending,
            // Flushes are serialized, so this is a bug. Fail the flush, see `PendingCapture`
            Err(err) => {
                debug_assert!(false, "overlapping Gridstore flushers");
                log::error!("Overlapping Gridstore flushers, this flusher will fail");
                return Box::new(move || Err(err));
            }
        };

        let pages = Arc::downgrade(&self.pages);
        let tracker = Arc::downgrade(&self.tracker);
        let bitmask = Arc::downgrade(&self.bitmask);
        let config = self.config.clone();

        let is_alive_flush_lock = self.is_alive_flush_lock.handle();

        let fs = fs.clone();
        Box::new(move || {
            let (Some(is_alive_flush_guard), Some(pages), Some(tracker), Some(bitmask)) = (
                is_alive_flush_lock.lock_if_alive(),
                pages.upgrade(),
                tracker.upgrade(),
                bitmask.upgrade(),
            ) else {
                log::trace!("Gridstore was cleared, cancelling flush");
                return Err(BlobstoreError::FlushCancelled);
            };

            let bitmask_flusher = bitmask.read().flusher();
            bitmask_flusher()?;

            let pages_flusher = pages.read().flusher();
            pages_flusher()?;

            let old_pointers = Self::flush_tracker(&fs, &tracker, &pending)?;

            if old_pointers.is_empty() {
                return Ok(());
            }

            Self::flush_free_blocks(&pages, &bitmask, old_pointers, &config)?;

            // Keep the capture alive until the old pointers are freed, so the next flusher can't
            // overlap with this one
            drop(pending);
            drop(is_alive_flush_guard);

            Ok(())
        })
    }

    /// Write pending updates to the tracker and flush it.
    fn flush_tracker(
        fs: &S::Fs,
        tracker: &Arc<RwLock<Tracker<S>>>,
        pending: &PendingCapture,
    ) -> crate::Result<Vec<ValuePointer>> {
        // Journal the pointer writes first, so opening can repair a torn write to the tracker.
        // Not holding the tracker lock during the sync
        let journal = tracker.read().journal();
        if let Some(journal) = &journal {
            journal.append(pending.updates())?;
        }

        let (old_pointers, tracker_flusher) = {
            let mut guard = tracker.write();
            let old_pointers = guard.write_pending(fs, pending)?;
            let flusher = guard.flusher();
            (old_pointers, flusher)
        };
        tracker_flusher()?;

        // The tracker is durable, so the journal isn't needed anymore. Remove it once it grew large
        if let Some(journal) = &journal
            && let Err(err) = journal.remove_if_large()
        {
            log::warn!("Failed to remove Gridstore tracker journal: {err}");
        }

        Ok(old_pointers)
    }

    /// Update all free blocks in the bitmask for old pointers and flush it.
    fn flush_free_blocks(
        pages: &RwLock<Pages<S>>,
        bitmask: &Arc<RwLock<Bitmask<S>>>,
        old_pointers: Vec<ValuePointer>,
        config: &GridstoreConfig,
    ) -> crate::Result<()> {
        // Old pointers come from the tracker, which may be corrupt, for example from a damaged
        // snapshot. Freeing blocks beyond a pointer's page would free those of other values.
        let old_pointers = {
            let pages = pages.read();
            old_pointers
                .into_iter()
                .filter(|&pointer| match pages.check_pages_exist(pointer, config) {
                    Ok(()) => true,
                    Err(err) => {
                        log::warn!("Not freeing blocks of invalid Gridstore value pointer: {err}");
                        false
                    }
                })
                .collect_vec()
        };

        let bitmask_flusher = {
            let mut guard = bitmask.write();
            for (page_id, pointer_group) in
                &old_pointers.into_iter().chunk_by(|pointer| pointer.page_id)
            {
                let local_ranges = pointer_group.map(|pointer| {
                    let start = pointer.block_offset;
                    let end = pointer.block_offset
                        + Self::blocks_for_value(pointer.length as usize, config.block_size_bytes);
                    start as usize..end as usize
                });
                guard.mark_blocks_batch(page_id, local_ranges, false)?;
            }
            guard.flusher()
        };
        bitmask_flusher()?;
        Ok(())
    }

    /// Populate all pages, tracker, and bitmask in the mmap.
    pub(super) fn populate(&self) -> Result<()> {
        self.pages.read().populate()?;
        self.tracker.read().populate()?;
        self.bitmask.read().populate()?;
        Ok(())
    }

    /// Drop disk cache.
    pub(super) fn clear_cache(&self) -> crate::Result<()> {
        let Self {
            config: _,
            tracker: _,
            pages,
            bitmask,
            base_path: _,
            _value_type,
            is_alive_flush_lock: _,
            gaps_rebuilt: _,
        } = self;
        pages.read().clear_cache()?;
        bitmask.read().clear_cache()?;
        Ok(())
    }
}
