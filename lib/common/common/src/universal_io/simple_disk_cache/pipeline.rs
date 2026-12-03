use std::cell::OnceCell;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use slab::Slab;

use super::placeholder::{Placeholder, PlaceholderGuard, PlaceholderResult, WaitResult};
use crate::ambient::hw::HwMetric;
use crate::ext::aligned_vec::ACow;
use crate::generic_consts::{AccessPattern, Random, Sequential};
use crate::universal_io::simple_disk_cache::local_state::LocalState;
use crate::universal_io::simple_disk_cache::{
    BLOCK_SIZE, DiskCache, DiskCacheRemote, block_aligned_fetch, to_block_range,
};
use crate::universal_io::{ReadPipeline, UioResult, UniversalIoError, UniversalRead, UserData};

#[cfg(target_os = "linux")]
/// Required alignment when using io_uring with `O_DIRECT` on Linux
pub(super) const REMOTE_READ_ALIGNMENT: usize = crate::universal_io::io_uring::KERNEL_PAGE_SIZE;

#[cfg(not(target_os = "linux"))]
/// Default alignment on non-Linux platforms
pub(super) const REMOTE_READ_ALIGNMENT: usize = 1;

/// Most bytes one merged fetch may span, so many adjacent misses are still read in parallel.
const MAX_MERGED_FETCH_BYTES: u64 = 1024 * 1024;

/// Widest gap, in blocks, between an unsent fetch and a miss that still merges into it:
/// a trimmed miss starts past its cached first block.
/// The gap is fetched again.
const MAX_MERGE_GAP_BLOCKS: u32 = 1;

/// One remote read for one or more adjacent misses of this pipeline.
///
/// Held in [`DiskCachePipeline::unsent`] while later misses can still extend
/// it, then in [`DiskCachePipeline::in_flight`] until done.
struct RemoteFetch<'file, R>
where
    R: UniversalRead + 'static,
{
    file: &'file DiskCache<R>,
    guards: Vec<PlaceholderGuard>,
    blocks_range: Range<u32>,
    blocks_byte_range: Range<u64>,
    is_sequential: bool,
}

impl<'file, R: UniversalRead> RemoteFetch<'file, R> {
    #[inline]
    fn covers(&self, file: &DiskCache<R>, range: &Range<u32>) -> bool {
        std::ptr::eq(self.file, file)
            && self.blocks_range.start <= range.start
            && range.end <= self.blocks_range.end
    }

    /// Take `guard` if it overlaps or closely follows this unsent fetch, else give it back.
    fn try_extend(
        &mut self,
        file: &DiskCache<R>,
        guard: PlaceholderGuard,
        is_sequential: bool,
    ) -> Result<(), PlaceholderGuard> {
        let placeholder = guard.placeholder();
        let blocks_range = &placeholder.blocks_range;
        let byte_range = &placeholder.blocks_byte_range;
        let extends = std::ptr::eq(self.file, file)
            && self.is_sequential == is_sequential
            && (self.blocks_range.start..=self.blocks_range.end + MAX_MERGE_GAP_BLOCKS)
                .contains(&blocks_range.start)
            && byte_range.end.max(self.blocks_byte_range.end) - self.blocks_byte_range.start
                <= MAX_MERGED_FETCH_BYTES;
        if !extends {
            return Err(guard);
        }
        if blocks_range.end > self.blocks_range.end {
            self.blocks_range.end = blocks_range.end;
            self.blocks_byte_range.end = byte_range.end;
        }
        self.guards.push(guard);
        Ok(())
    }
}

/// A read scheduled on this pipeline waiting for blocks to be fetched into local mirror.
struct ScheduledRead<'file, R, U>
where
    R: UniversalRead + 'static,
{
    user_data: U,
    file: &'file DiskCache<R>,
    range: Range<u64>,
    is_sequential: bool,
    placeholder: Arc<Placeholder>,
    /// Shares a fetch this pipeline has in flight, so its leader's round.
    follower: bool,
}

/// Outcome of [`pick_source`]: either the requested range is already available
/// locally (or is empty) and needs no remote work, or a remote read must be
/// scheduled for `blocks_byte_range` covering `blocks_range`.
pub(super) enum Source {
    Local {
        range: Range<u64>,
        is_sequential: bool,
    },
    Remote {
        blocks_range: Range<u32>,
        blocks_byte_range: Range<u64>,
    },
}

/// Decide whether `range` can be answered from local mmap or needs a remote fetch.
///
/// Avoids materializing the local file for empty reads.
pub(super) fn pick_source<P>(local: &LocalState, range: Range<u64>) -> UioResult<Source>
where
    P: AccessPattern,
{
    if range.is_empty() {
        return Ok(Source::Local {
            range,
            is_sequential: P::IS_SEQUENTIAL,
        });
    }

    if range.end > local.mmap().len::<u8>()? {
        // If remote file has grown, and `reopen` hasn't been called, it is OOB
        return Err(UniversalIoError::OutOfBounds {
            start: range.start,
            end: range.end,
            elements: (range.end - range.start) as usize,
        });
    }

    let blocks_range = to_block_range(range.clone());

    // Fast path skips the bitmap mutex once the file is fully populated.
    if local.contains(blocks_range.clone()) {
        return Ok(Source::Local {
            range,
            is_sequential: P::IS_SEQUENTIAL,
        });
    }

    // Only from the first to the last missing block:
    // a read reaching into a cached neighbor block doesn't fetch it again.
    let Some(missing) = local.missing_span(blocks_range) else {
        return Ok(Source::Local {
            range,
            is_sequential: P::IS_SEQUENTIAL,
        });
    };
    let block_bytes = |block: u32| u64::from(block) * BLOCK_SIZE as u64;
    let range =
        range.start.max(block_bytes(missing.start))..range.end.min(block_bytes(missing.end));

    // BLOCK_SIZE aligned, clamped to EOF. `range` is non-empty here, so the
    // block range is non-empty and `block_aligned_fetch` yields `Some`.
    let (blocks_range, blocks_byte_range) = block_aligned_fetch(range, local.mmap().len::<u8>()?)
        .expect("non-empty range has a non-empty block range");

    Ok(Source::Remote {
        blocks_range,
        blocks_byte_range,
    })
}

/// Read a locally-cached `byte_range` from `file`. Returns an empty slice without
/// touching the local mmap when `byte_range` is empty.
///
/// # Safety
/// `byte_range` must correspond to blocks already known to be local (typically
/// because [`pick_source`] returned [`Source::Local`] for it, or
/// [`commit_and_complete`] just fetched them).
pub(super) unsafe fn read_local<R>(
    file: &DiskCache<R>,
    range: Range<u64>,
    is_sequential: bool,
) -> UioResult<&[u8]>
where
    R: DiskCacheRemote,
{
    if range.is_empty() {
        return Ok(&[]);
    }
    let local = file.state()?.local;
    if is_sequential {
        unsafe { local.read_mmap_bytes::<Sequential>(range) }
    } else {
        unsafe { local.read_mmap_bytes::<Random>(range) }
    }
}

/// Commit remote-fetched `bytes` into local mmap and unblock all waiting reads.
///
/// # Safety
/// `bytes` must be the remote content of `fetch.blocks_range` (clamped to EOF).
unsafe fn commit_and_complete<'file, R>(fetch: RemoteFetch<'file, R>, bytes: &[u8]) -> UioResult<()>
where
    R: DiskCacheRemote,
{
    let RemoteFetch {
        file,
        guards,
        blocks_range,
        blocks_byte_range: _,
        is_sequential: _,
    } = fetch;

    let local = file.state()?.local;

    unsafe {
        local.write_mmap_bytes(bytes, blocks_range);
    }

    guards.into_iter().for_each(PlaceholderGuard::complete);
    Ok(())
}

type RemotePipeline<'file, R> = <R as UniversalRead>::ReadPipeline<'file, u64>;

pub struct DiskCachePipeline<'file, R, U>
where
    R: UniversalRead + 'static,
    U: UserData,
{
    /// Pipeline for queuing remote reads. Each read's user data is its
    /// `in_flight` slot key.
    remote_pipeline: OnceCell<RemotePipeline<'file, R>>,
    /// One entry per remote read scheduled and not yet completed, keyed by
    /// the id passed to the remote pipeline as user data.
    in_flight: Slab<RemoteFetch<'file, R>>,
    /// Fetch not sent yet, so that the next miss can extend it.
    unsent: Option<RemoteFetch<'file, R>>,
    /// Reads waiting on an in-flight fetch (their own or piggybacked).
    pending: VecDeque<ScheduledRead<'file, R, U>>,
    /// Resolved reads, ready to be returned by `wait`.
    results: VecDeque<(U, &'file [u8])>,
    /// [`HwMetric::RemoteIoRounds`]: misses of the current round not yet returned.
    in_round: usize,
    /// Misses scheduled since the current round started.
    next_round: usize,
}

impl<'file, R, U> DiskCachePipeline<'file, R, U>
where
    R: UniversalRead + 'file,
    U: UserData,
{
    /// Takes the field instead of `&mut self` so callers can keep disjoint
    /// borrows of other fields (see the `vacant_entry` in `schedule`).
    fn get_or_init_remote_pipeline<'a>(
        remote_pipeline: &'a mut OnceCell<RemotePipeline<'file, R>>,
    ) -> UioResult<&'a mut RemotePipeline<'file, R>> {
        if remote_pipeline.get().is_none() {
            let remote = R::ReadPipeline::new()?;
            // We just observed the cell as empty and hold `&mut`, so set cannot fail.
            let _ = remote_pipeline.set(remote);
        }
        Ok(remote_pipeline.get_mut().expect("just initialized"))
    }

    fn remote_has_room(&mut self) -> bool {
        self.remote_pipeline
            .get_mut()
            .is_none_or(|remote| remote.can_schedule())
    }

    /// Return a miss; the first return after a round is used up starts the
    /// next one.
    ///
    /// # Safety
    /// As [`read_local`].
    unsafe fn finish(&mut self, read: ScheduledRead<'file, R, U>) -> UioResult<(U, ACow<'file>)>
    where
        R: DiskCacheRemote,
    {
        if !read.follower {
            if self.in_round == 0 {
                HwMetric::RemoteIoRounds.bump(1);
                self.in_round = std::mem::take(&mut self.next_round);
            }
            self.in_round -= 1;
        }
        let slice = unsafe { read_local::<R>(read.file, read.range, read.is_sequential)? };
        Ok((read.user_data, ACow::Borrowed(slice)))
    }

    /// Number of remote fetches in flight, plus [`Self::unsent`] if any.
    #[cfg(test)]
    pub(super) fn unfinished_fetches(&self) -> usize {
        self.in_flight.len() + usize::from(self.unsent.is_some())
    }

    fn schedule_remote_fetch(
        &mut self,
        file: &'file DiskCache<R>,
        guard: PlaceholderGuard,
        is_sequential: bool,
    ) -> UioResult<Arc<Placeholder>>
    where
        R: DiskCacheRemote,
    {
        let placeholder = guard.placeholder().clone();
        let guard = match &mut self.unsent {
            Some(unsent) => match unsent.try_extend(file, guard, is_sequential) {
                Ok(()) => return Ok(placeholder),
                Err(guard) => {
                    // The slot `can_schedule` promised goes to the previous fetch;
                    // this miss waits in `unsent`.
                    self.send_unsent()?;
                    guard
                }
            },
            None => guard,
        };
        self.unsent = Some(RemoteFetch {
            file,
            blocks_range: placeholder.blocks_range.clone(),
            blocks_byte_range: placeholder.blocks_byte_range.clone(),
            guards: vec![guard],
            is_sequential,
        });
        Ok(placeholder)
    }

    fn send_unsent(&mut self) -> UioResult<()>
    where
        R: DiskCacheRemote,
    {
        let Some(fetch) = &self.unsent else {
            return Ok(());
        };
        let remote_pipeline = Self::get_or_init_remote_pipeline(&mut self.remote_pipeline)?;
        let entry = self.in_flight.vacant_entry();
        let remote = fetch.file.state()?.remote;
        let range = fetch.blocks_byte_range.clone();

        if fetch.is_sequential {
            remote_pipeline.schedule::<Sequential>(
                entry.key() as u64,
                remote,
                range,
                REMOTE_READ_ALIGNMENT,
            )?;
        } else {
            remote_pipeline.schedule::<Random>(
                entry.key() as u64,
                remote,
                range,
                REMOTE_READ_ALIGNMENT,
            )?;
        }

        entry.insert(self.unsent.take().expect("checked above"));
        Ok(())
    }

    /// Assume there are in-flight fetches in this pipeline's remote, await them.
    fn drive_in_flight(&mut self) -> UioResult<()>
    where
        R: DiskCacheRemote,
    {
        let remote_pipeline = self
            .remote_pipeline
            .get_mut()
            .expect("in_flight is not empty, remote pipeline must exist");
        let (fetch_id, bytes) = match remote_pipeline.wait() {
            Ok(completion) => completion.expect("in_flight is not empty, completion must exist"),
            Err(err) => {
                self.in_flight.clear();
                self.unsent = None;
                self.pending.clear();
                self.remote_pipeline.take();
                self.in_round = 0;
                self.next_round = 0;
                return Err(err);
            }
        };

        let fetch = self
            .in_flight
            .try_remove(fetch_id as usize)
            .expect("completed fetch has an in-flight entry");

        // SAFETY: `bytes` is the content of `fetch.blocks_range` as scheduled.
        unsafe { commit_and_complete(fetch, &bytes) }
    }

    fn handle_timed_out_wait(
        &mut self,
        read: ScheduledRead<'file, R, U>,
    ) -> UioResult<Option<(U, ACow<'file>)>>
    where
        R: DiskCacheRemote,
    {
        // avoid more piggybacking on a stalled leader.
        let state = read.file.state()?;
        state.local.placeholders.remove(&read.placeholder);

        // confirm it isn't available locally
        let blocks_range = to_block_range(read.range.clone());
        if state.local.contains(blocks_range) {
            return unsafe { self.finish(read) }.map(Some);
        }

        // fetch independently on this pipeline
        let (blocks_range, blocks_byte_range) =
            block_aligned_fetch(read.range.clone(), state.local.mmap().len::<u8>()?)
                .expect("non-empty range has non-empty block range");
        let guard = Placeholder::new_unshared(blocks_range, blocks_byte_range);
        let placeholder = self.schedule_remote_fetch(read.file, guard, read.is_sequential)?;
        self.pending.push_front(ScheduledRead {
            placeholder,
            ..read
        });
        Ok(None)
    }
}

impl<'file, R, U> ReadPipeline<'file, U> for DiskCachePipeline<'file, R, U>
where
    R: DiskCacheRemote + 'file,
    U: UserData,
{
    type File = DiskCache<R>;

    fn new() -> UioResult<Self> {
        Ok(Self {
            remote_pipeline: OnceCell::new(),
            in_flight: Slab::new(),
            unsent: None,
            pending: VecDeque::new(),
            results: VecDeque::new(),
            in_round: 0,
            next_round: 0,
        })
    }

    fn can_schedule(&mut self) -> bool {
        self.results.is_empty() && self.remote_has_room()
    }

    fn schedule<P: AccessPattern>(
        &mut self,
        user_data: U,
        file: &'file DiskCache<R>,
        range: Range<u64>,
        _align: usize,
    ) -> UioResult<()> {
        let state = file.state()?;
        match pick_source::<P>(state.local, range.clone())? {
            Source::Local {
                range,
                is_sequential,
            } => {
                let bytes = unsafe { read_local::<R>(file, range, is_sequential)? };
                self.results.push_back((user_data, bytes));
            }
            Source::Remote {
                blocks_range,
                blocks_byte_range,
            } => {
                let self_placeholder = self
                    .in_flight
                    .iter()
                    .map(|(_, fetch)| fetch)
                    .chain(&self.unsent)
                    .find(|fetch| fetch.covers(file, &blocks_range))
                    // Any placeholder of the fetch will do: they all complete together.
                    .map(|fetch| fetch.guards[0].placeholder().clone());

                let follower = self_placeholder.is_some();
                let placeholder = if let Some(placeholder) = self_placeholder {
                    placeholder
                } else {
                    match state.local.placeholders.get_or_register(
                        state.local,
                        blocks_range,
                        blocks_byte_range,
                    ) {
                        PlaceholderResult::AlreadyLocal => {
                            let bytes = unsafe { read_local::<R>(file, range, P::IS_SEQUENTIAL)? };
                            self.results.push_back((user_data, bytes));
                            return Ok(());
                        }
                        PlaceholderResult::Piggyback(placeholder) => placeholder,
                        PlaceholderResult::Leader(guard) => {
                            self.schedule_remote_fetch(file, guard, P::IS_SEQUENTIAL)?
                        }
                    }
                };

                self.pending.push_back(ScheduledRead {
                    user_data,
                    file,
                    range,
                    is_sequential: P::IS_SEQUENTIAL,
                    placeholder,
                    follower,
                });
                self.next_round += usize::from(!follower);
            }
        }
        Ok(())
    }

    fn schedule_whole(
        &mut self,
        user_data: U,
        file: &'file DiskCache<R>,
        from: u64,
    ) -> UioResult<()>
    where
        Self::File: UniversalRead,
    {
        let state = file.state()?;
        let eof = state.local.mmap().len::<u8>()?;

        if from >= eof {
            return Ok(());
        }

        self.schedule::<Sequential>(user_data, file, from..eof, 1)
    }

    fn wait(&mut self) -> UioResult<Option<(U, ACow<'file>)>> {
        loop {
            // Send the unsent fetch before returning ready results,
            // so it overlaps their processing.
            // If the remote is full, a later iteration sends it.
            if self.remote_has_room() {
                self.send_unsent()?;
            }

            if let Some((user_data, slice)) = self.results.pop_front() {
                return Ok(Some((user_data, ACow::Borrowed(slice))));
            }

            // Check if a piggybacking or completed request is done
            if let Some(idx) = self
                .pending
                .iter()
                .position(|read| read.placeholder.is_completed())
            {
                let read = self.pending.remove(idx).expect("idx exists");
                return unsafe { self.finish(read) }.map(Some);
            }

            // Drive remote fetches this pipeline is leading
            if !self.in_flight.is_empty() {
                self.drive_in_flight()?;
                continue;
            }

            // Wait for a piggybacking read to complete or promote to leader
            if let Some(read) = self.pending.pop_front() {
                match read.placeholder.wait() {
                    WaitResult::Completed => return unsafe { self.finish(read) }.map(Some),
                    WaitResult::Promoted(guard) => {
                        self.schedule_remote_fetch(read.file, guard, read.is_sequential)?;
                        self.pending.push_front(read);
                    }
                    WaitResult::TimedOut => {
                        if let Some(done) = self.handle_timed_out_wait(read)? {
                            return Ok(Some(done));
                        }
                    }
                }
                continue;
            }

            return Ok(None);
        }
    }
}
