//! Lazy first-use initialization of a [`DiskCache`]'s [`State`].

use std::ops::Range;
use std::sync::atomic::Ordering;

use super::{DiskCache, State};
use crate::universal_io::simple_disk_cache::DiskCacheRemote;
use crate::universal_io::simple_disk_cache::local_state::LocalState;
use crate::universal_io::{OwnedPipeline, UioResult};

/// A borrowed view of a materialized [`State::Ready`]: the live `remote` handle
/// paired with its local mmap mirror.
///
/// Both references are valid for as long as the borrow of the `DiskCache` that
/// produced them — see [`DiskCache::state`] for why that holds even though the
/// backing enum lives behind a lock.
pub(crate) struct ReadyRef<'a, R> {
    pub remote: &'a R,
    pub local: &'a LocalState,
}

impl<R> DiskCache<R>
where
    R: DiskCacheRemote,
{
    /// Return the materialized [`State::Ready`], initializing it on first call.
    pub(crate) fn state(&self) -> UioResult<ReadyRef<'_, R>> {
        if !self.is_ready() {
            self.init_state()?;
        }

        // SAFETY: is_ready is true
        Ok(unsafe { self.unchecked_ready_state() })
    }

    /// Return [`State::Ready`] or None if not yet materialized.
    pub(crate) fn maybe_ready(&self) -> Option<ReadyRef<'_, R>> {
        if !self.is_ready() {
            return None;
        }
        // SAFETY: is_ready is true
        Some(unsafe { self.unchecked_ready_state() })
    }

    /// # Safety
    ///
    /// Should only be called when [`Self::is_ready`] is true: `self.ready` tracks
    /// whether `self.state` is [`State::Ready`], to make reads "lock-free".
    unsafe fn unchecked_ready_state(&self) -> ReadyRef<'_, R> {
        let State::Ready {
            remote,
            local,
            scheduled_reopen: _, // only ever touched under `&mut self`
        } = (unsafe { &*self.state.data_ptr() })
        else {
            unreachable!("the `ready` flag guarantees the `Ready` variant")
        };
        ReadyRef { remote, local }
    }

    /// Whether the local mirror has been materialized. Cheap, lock-free; lets
    /// callers act on an already-live mirror without forcing initialization.
    pub(crate) fn is_ready(&self) -> bool {
        self.is_ready.load(Ordering::Acquire)
    }

    /// Drive `state` to [`State::Ready`] under the lock, consuming whichever
    /// pre-init variant is staged. Idempotent: a no-op once `ready` is set.
    pub(super) fn init_state(&self) -> UioResult<()> {
        let mut state = self.state.lock();

        // Another thread may have materialized while we waited for the lock.
        // Prevent using `mem::replace` if it is already initialized.
        if self.is_ready() {
            return Ok(());
        }

        let (remote, local) = match std::mem::replace(&mut *state, State::Uninit) {
            State::Uninit => self.init_from_scratch(self.open_remote()?)?,
            State::OpenPrefill { pipeline } => self.init_from_open_prefill(pipeline)?,
            State::PartialPrefill {
                pipeline,
                len,
                local,
            } => self.init_from_partial_prefill(pipeline, len, local)?,
            State::Ready { .. } => {
                unreachable!("We just observed `!ready` while holding the mutex lock")
            }
        };

        *state = State::ready(remote, local);
        self.is_ready.store(true, Ordering::Release);

        Ok(())
    }

    /// Build an empty local mmap sized from the remote length; reads fault blocks
    /// in on demand. The lazy cold-start path ([`State::Uninit`]).
    fn init_from_scratch(&self, remote: R) -> UioResult<(R, LocalState)> {
        let len = remote.len::<u8>()?;
        let local = LocalState::new(&self.local_path, len, self.open_options, self.block_size)?;
        Ok((remote, local))
    }

    /// Resolve an [`State::OpenPrefill`] whole-object read into a fully-written
    /// local mirror. Falls back to a cold start if no bytes were scheduled.
    pub(super) fn init_from_open_prefill(
        &self,
        mut pipeline: OwnedPipeline<R, ()>,
    ) -> UioResult<(R, LocalState)> {
        match pipeline.wait()? {
            Some((_, bytes)) => {
                // `bytes` covers the whole file, so its length is the remote length.
                let local = LocalState::new(
                    &self.local_path,
                    bytes.len() as u64,
                    self.open_options,
                    self.block_size,
                )?;
                let blocks_range = self.block_size.to_block_range(0..bytes.len() as u64);
                // SAFETY: `bytes` covers `blocks_range` exactly, and the remote
                // is immutable, so the mmap is filled once with correct data.
                unsafe { local.write_mmap_bytes(&bytes, blocks_range) };
                Ok((pipeline.into_inner(), local))
            }
            // `None` means the whole-object read scheduled nothing — the remote
            // is empty (`schedule_whole` from offset 0 against EOF 0). Fall back
            // to a from-scratch, zero-length mirror.
            None => self.init_from_scratch(pipeline.into_inner()),
        }
    }

    /// Resolve a [`State::PartialPrefill`] read: size the mirror from `len` and
    /// write only the fetched (block-aligned) range; the remainder faults in
    /// lazily on later reads. See [`Populate::Partial`].
    ///
    /// [`Populate::Partial`]: crate::universal_io::Populate::Partial
    pub(super) fn init_from_partial_prefill(
        &self,
        mut pipeline: OwnedPipeline<R, Range<u32>>,
        len: u64,
        local: Option<LocalState>,
    ) -> UioResult<(R, LocalState)> {
        let local = match local {
            Some(local) => local,
            None => LocalState::new(&self.local_path, len, self.open_options, self.block_size)?,
        };

        match pipeline.wait()? {
            Some((blocks_range, bytes)) if !bytes.is_empty() => {
                // SAFETY: `start` is block-aligned and `bytes` covers
                // `blocks_range` exactly (up to EOF), and the remote is
                // immutable, so the mmap range is filled once with correct data.
                unsafe { local.write_mmap_bytes(&bytes, blocks_range) };
            }
            // Nothing was scheduled (empty range) or the read came back empty:
            // leave the mirror empty and fault blocks in lazily.
            Some(_) | None => {}
        }

        Ok((pipeline.into_inner(), local))
    }

    /// Populate the whole mirror when the cache is still cold ([`State::Uninit`]),
    /// streaming one whole-object read into it, so that a subsequent [`read_whole`]
    /// neither makes a separate `len` call nor faults blocks lazily.
    ///
    /// [`read_whole`]: crate::universal_io::UniversalRead::read_whole
    pub(super) fn populate_if_uninit(&self) -> UioResult<()> {
        if self.is_ready() {
            return Ok(());
        }

        let mut state = self.state.lock();
        if state.is_uninit() {
            let remote = self.open_remote()?;
            let (local_path, options) = (self.local_path.clone(), self.open_options);
            let block_size = self.block_size;
            let local = remote.read_whole_into(
                move |len| LocalState::new(&local_path, len, options, block_size),
                |local, offset, bytes| local.write_at(offset, bytes),
            )?;
            local.mark_fully_fetched();
            *state = State::ready(remote, local);
            self.is_ready.store(true, Ordering::Release);
        }

        Ok(())
    }
}
