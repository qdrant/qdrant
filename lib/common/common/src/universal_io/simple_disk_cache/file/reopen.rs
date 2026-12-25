//! [`live_reload`] the local mirror after the (append-only) remote has grown,
//! either in one blocking step or split into a schedule and an apply phase
//! ([`live_preload`]).
//!
//! [`live_reload`]: crate::universal_io::UniversalRead::live_reload
//! [`live_preload`]: crate::universal_io::UniversalRead::live_preload

use std::io::{self, ErrorKind};
use std::path::Path;
use std::sync::Arc;

use aligned_vec::AVec;
use futures::FutureExt;

use super::{DiskCache, ScheduledReopen, SharedFetch, State};
use crate::generic_consts::Sequential;
use crate::universal_io::cached_fs::FileInfo;
use crate::universal_io::simple_disk_cache::DiskCacheRemote;
use crate::universal_io::simple_disk_cache::pipeline::REMOTE_READ_ALIGNMENT;
use crate::universal_io::{Populate, UioResult, UniversalIoError, UniversalRead};

impl<R> DiskCache<R>
where
    R: DiskCacheRemote,
{
    /// Body of [`UniversalRead::live_reload`](crate::universal_io::UniversalRead::live_reload).
    pub(super) fn reopen_impl(&mut self) -> UioResult<()> {
        if self.resolve_pending_reload()? {
            return Ok(());
        }

        // If not previously done, schedule and wait blockingly. A failed fetch
        // is reported by the apply, which owns its error.
        let _ = futures::executor::block_on(self.live_preload_with_len(None)?);
        self.resolve_pending_reload()?;

        Ok(())
    }

    // Apply whatever `live_preload` staged, if anything.
    //
    // Returns `true` if a pending reopen was resolved, `false` otherwise.
    fn resolve_pending_reload(&mut self) -> UioResult<bool> {
        let State::Ready {
            remote,
            local,
            scheduled_reopen,
        } = self.state.get_mut()
        else {
            return Ok(false);
        };

        let Some(scheduled_reopen) = scheduled_reopen.take() else {
            // There isn't anything scheduled.
            return Ok(false);
        };

        // Handle the scheduled reopen.
        match scheduled_reopen {
            // It was staged without changes.
            ScheduledReopen::Unchanged => {}
            ScheduledReopen::Resize { target_len } => {
                // reopen remote, so we can read up to the new length.
                remote.live_reload()?;

                local.resize(&self.local_path, target_len)?;
            }
            ScheduledReopen::Tail {
                future,
                mut data,
                blocks_range,
                target_len,
            } => {
                let (new_remote, fetched) = match data.try_recv() {
                    Ok(Some(res)) => res?,
                    Ok(None) => {
                        let _ = futures::executor::block_on(future);
                        data.try_recv()
                            .expect("sender is never dropped before sending")
                            .expect("data should be available, and no other consumer exists")?
                    }
                    Err(_) => panic!("sender is never dropped before sending"),
                };

                // resize only after the fetch succeeded
                local.resize(&self.local_path, target_len)?;

                // The fetch can start below the old length: what the mirror held from there on
                // is replaced, not kept.
                local.forget_blocks(blocks_range.clone());

                if !fetched.is_empty() {
                    // SAFETY: `fetched` covers `blocks_range` exactly
                    // (clamped to EOF)
                    unsafe { local.write_mmap_bytes(&fetched, blocks_range) }
                }

                // replace remote with the one that fetched the tail
                *remote = new_remote;
            }
            ScheduledReopen::UnboundedTail {
                future,
                mut data,
                from,
            } => {
                let (new_remote, total_len, fetched) = match data.try_recv() {
                    Ok(Some(res)) => res?,
                    Ok(None) => {
                        let _ = futures::executor::block_on(future);
                        data.try_recv()
                            .expect("sender is never dropped before sending")
                            .expect("data should be available, and no other consumer exists")?
                    }
                    Err(_) => panic!("sender is never dropped before sending"),
                };

                let local_len = local.mmap().len::<u8>()?;
                check_not_shrunk(local_len, total_len)?;

                // Resize only after the fetch succeeded
                local.resize(&self.local_path, total_len)?;

                if !fetched.is_empty() {
                    let blocks_range = local.block_size.to_block_range(from..total_len);
                    // SAFETY: `fetched` covers `blocks_range` exactly
                    // (clamped to EOF)
                    unsafe { local.write_mmap_bytes(&fetched, blocks_range) }
                }

                // replace remote with the one that fetched the tail
                *remote = new_remote;
            }
        }

        Ok(true)
    }

    pub(super) fn live_preload_impl<F: FnOnce(&Path) -> Option<FileInfo>>(
        &self,
        get_file_info: F,
    ) -> UioResult<SharedFetch> {
        let file_info = get_file_info(&self.remote_path);
        let fut = self.live_preload_with_len(file_info.as_ref().map(|info| info.size))?;
        if let Some(file_info) = file_info {
            self.set_etag(file_info.etag);
        }
        Ok(fut)
    }

    /// Body of [`UniversalRead::live_preload`].
    ///
    /// Records what the next [`reopen_impl`](Self::reopen_impl) must do and,
    /// for populated files, puts the tail fetch in flight — without waiting on
    /// it and without touching the mirror, so readers see no change until the
    /// apply.
    ///
    /// [`UniversalRead::live_preload`]: crate::universal_io::UniversalRead::live_preload
    pub(super) fn live_preload_with_len(&self, known_len: Option<u64>) -> UioResult<SharedFetch> {
        // Wait for scheduled prefill, if any.
        //
        // warn: this will do a length request if uninit, but when using a
        // cached fs to create the file it should never be uninit.
        self.init_state()?;

        let mut state = self.state.lock();
        let State::Ready {
            remote,
            local,
            scheduled_reopen,
        } = &mut *state
        else {
            unreachable!("init_state drives state to Ready");
        };

        let local_len = local.mmap().len::<u8>()?;

        // Already staged for this request: reuse the staged signal so callers
        // still observe its completion. A failed fetch is staged anew.
        if let Some(scheduled) = scheduled_reopen.as_ref()
            && !scheduled.has_failed()
        {
            let already_staged = match (scheduled, known_len) {
                (_, Some(len)) => scheduled.target_len() == Some(len),
                (ScheduledReopen::UnboundedTail { .. }, None) => true,
                _ => false,
            };
            if already_staged {
                return Ok(scheduled.future());
            }
        }

        match self.open_options.populate {
            Populate::Blocking | Populate::PreferBackground => match known_len {
                Some(remote_len) => {
                    check_not_shrunk(local_len, remote_len)?;
                    if remote_len == local_len {
                        *scheduled_reopen = Some(ScheduledReopen::Unchanged);
                        Ok(async { Ok(()) }.boxed().shared())
                    } else {
                        self.schedule_bounded_tail(scheduled_reopen, local_len, remote_len)
                    }
                }
                None => self.schedule_unbounded_tail(scheduled_reopen, local_len),
            },
            Populate::Auto | Populate::No | Populate::Partial(_) => {
                let remote_len = match known_len {
                    Some(known_len) => known_len,
                    None => {
                        remote.live_reload()?;
                        remote.len::<u8>()?
                    }
                };

                check_not_shrunk(local_len, remote_len)?;

                *scheduled_reopen = Some(if remote_len == local_len {
                    ScheduledReopen::Unchanged
                } else {
                    ScheduledReopen::Resize {
                        target_len: remote_len,
                    }
                });

                Ok(async { Ok(()) }.boxed().shared())
            }
        }
    }

    /// Body of [`UniversalRead::live_preload_tail`].
    ///
    /// Stages the fetch of everything from `unchanged_len` to the listed end of the file,
    /// whatever the populate mode. The apply replaces what the mirror held from there on.
    ///
    /// [`UniversalRead::live_preload_tail`]: crate::universal_io::UniversalRead::live_preload_tail
    pub(super) fn live_preload_tail_impl(
        &self,
        unchanged_len: u64,
        file_info: FileInfo,
    ) -> UioResult<SharedFetch> {
        let FileInfo {
            size: remote_len,
            last_modified: _,
            etag,
        } = file_info;

        self.init_state()?;

        let mut state = self.state.lock();
        let State::Ready {
            remote: _,
            local,
            scheduled_reopen,
        } = &mut *state
        else {
            unreachable!("init_state drives state to Ready");
        };

        let local_len = local.mmap().len::<u8>()?;
        check_not_shrunk(local_len, remote_len)?;
        let from = unchanged_len.min(local_len);

        let future = if from == remote_len {
            *scheduled_reopen = Some(ScheduledReopen::Unchanged);
            async { Ok(()) }.boxed().shared()
        } else {
            // Never reuse a staged fetch: the writer may have replaced the tail since, at the same
            // length.
            self.schedule_bounded_tail(scheduled_reopen, from, remote_len)?
        };
        drop(state);

        self.set_etag(etag);
        Ok(future)
    }

    /// Stage the fetch of the blocks holding the bytes `from..remote_len`.
    fn schedule_bounded_tail(
        &self,
        scheduled_reopen: &mut Option<ScheduledReopen<R>>,
        from: u64,
        remote_len: u64,
    ) -> UioResult<SharedFetch> {
        let (blocks_range, byte_range) = self
            .block_size
            .block_aligned_fetch(from..remote_len, remote_len)
            .expect("the byte range is non-empty");

        let new_remote = self.open_remote()?;
        let (tx, rx) = futures::channel::oneshot::channel();
        let future = {
            async move {
                let fetch = || async {
                    Ok(new_remote
                        .read_bytes_async(byte_range, Sequential, REMOTE_READ_ALIGNMENT)
                        .await?
                        .into_owned(REMOTE_READ_ALIGNMENT))
                };
                let result = fetch().await.map(|fetched| (new_remote, fetched));
                let outcome = fetch_outcome(&result);
                tx.send(result).ok();
                outcome
            }
            .boxed()
            .shared()
        };

        *scheduled_reopen = Some(ScheduledReopen::Tail {
            target_len: remote_len,
            future: future.clone(),
            data: rx,
            blocks_range,
        });

        Ok(future)
    }

    fn schedule_unbounded_tail(
        &self,
        scheduled_reopen: &mut Option<ScheduledReopen<R>>,
        local_len: u64,
    ) -> UioResult<SharedFetch> {
        let block_size = self.block_size.bytes();
        let from = (local_len / block_size) * block_size;

        let new_remote = self.open_remote()?;
        let (tx, rx) = futures::channel::oneshot::channel();
        let future = {
            async move {
                let fetch = || async {
                    let (total_len, buffer) = new_remote
                        .read_from_into_async(
                            from,
                            move |total_len| {
                                let mut buffer = AVec::new(REMOTE_READ_ALIGNMENT);
                                buffer.resize(total_len.saturating_sub(from) as usize, 0);
                                Ok((total_len, buffer))
                            },
                            move |(_, buffer), offset, bytes| {
                                let start = (offset - from) as usize;
                                buffer[start..start + bytes.len()].copy_from_slice(bytes);
                                Ok(())
                            },
                        )
                        .await?;
                    Ok((new_remote, total_len, buffer))
                };
                let result = fetch().await;
                let outcome = fetch_outcome(&result);
                tx.send(result).ok();
                outcome
            }
            .boxed()
            .shared()
        };

        *scheduled_reopen = Some(ScheduledReopen::UnboundedTail {
            future: future.clone(),
            data: rx,
            from,
        });

        Ok(future)
    }
}

/// What a staged fetch reports to its waiters; the owned result goes to the apply.
fn fetch_outcome<T>(result: &UioResult<T>) -> Result<(), Arc<UniversalIoError>> {
    match result {
        Ok(_) => Ok(()),
        Err(err) => Err(Arc::new(err.duplicate())),
    }
}

fn check_not_shrunk(local_len: u64, new_len: u64) -> UioResult<()> {
    if new_len < local_len {
        return Err(UniversalIoError::Io(io::Error::new(
            ErrorKind::UnexpectedEof,
            format!(
                "Reopen encountered a smaller file than expected; old_len: {local_len}, new_len: {new_len}"
            ),
        )));
    }
    Ok(())
}
