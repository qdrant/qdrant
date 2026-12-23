use std::io;
use std::ops::Range;

use ::io_uring::{opcode, squeue};
use aligned_vec::{AVec, RuntimeAlign};
use slab::Slab;

use super::*;

pub type IoUringReadRuntime<'file, U> = IoUringRuntime<Read<'file>, U>;
pub type IoUringWriteRuntime<'data, U> = IoUringRuntime<Write<'data>, U>;

pub struct IoUringRuntime<Req, U> {
    io_uring: IoUringGuard,
    state: IoUringState<Req, U>,
    in_progress: usize,
}

impl<Req, U> IoUringRuntime<Req, U> {
    pub fn new() -> UioResult<Self> {
        let mut io_uring = pool::get_io_uring()?;
        let capacity = io_uring.submission().capacity();

        let rt = Self {
            io_uring,
            state: IoUringState::with_capacity(capacity),
            in_progress: 0,
        };

        Ok(rt)
    }

    pub fn can_schedule(&mut self) -> bool {
        self.enqueued() + self.in_progress < IO_URING_QUEUE_LENGTH as _
    }

    pub fn enqueued(&mut self) -> usize {
        self.io_uring.submission().len()
    }

    pub fn in_progress(&self) -> usize {
        self.in_progress
    }

    /// Submitted operations the kernel has not completed yet, i.e. `in_progress`
    /// minus the completions already sitting in the queue waiting to be reaped.
    pub fn outstanding(&mut self) -> usize {
        let ready = self.io_uring.completion().len();
        self.in_progress.saturating_sub(ready)
    }

    pub fn state(&mut self) -> &mut IoUringState<Req, U> {
        &mut self.state
    }

    pub fn enqueue(&mut self, entry: squeue::Entry) -> UioResult<()> {
        unsafe {
            self.io_uring
                .submission()
                .push(&entry)
                .map_err(|_| UniversalIoError::QueueIsFull)
        }
    }

    /// Push entries into Submission Queue while `entries` returns `Ok(Something)`
    /// or the queue is full.
    pub fn enqueue_while<F>(&mut self, mut entries: F) -> UioResult<()>
    where
        F: FnMut(&mut IoUringState<Req, U>) -> UioResult<Option<squeue::Entry>>,
    {
        let mut squeue = self.io_uring.submission();

        if squeue.len() + self.in_progress >= IO_URING_QUEUE_LENGTH as _ {
            return Ok(());
        }

        while let Some(entry) = entries(&mut self.state)? {
            unsafe { squeue.push(&entry).expect("submission queue is not full") };

            if squeue.len() + self.in_progress >= IO_URING_QUEUE_LENGTH as _ {
                break;
            }
        }

        Ok(())
    }

    pub fn submit_and_wait(&mut self, want: usize) -> io::Result<()> {
        let enqueued = self.enqueued();

        debug_assert!(
            want == 0 || enqueued + self.in_progress >= want,
            "io_uring would block: \
             requested to wait for {want} operations to complete, \
             but not enough operations are enqueued or in-progress"
        );

        self.submit_and_wait_retry_early_wakeup(want)?;

        let remaining = self.enqueued();
        debug_assert!(enqueued == 0 || enqueued > remaining);
        debug_assert_eq!(remaining, 0);

        self.in_progress += enqueued - remaining;

        Ok(())
    }

    fn submit_and_wait_retry_early_wakeup(&mut self, want: usize) -> io::Result<()> {
        self.submit_and_wait_retry_eintr(want)?;

        while want > 0 && self.io_uring.completion().is_empty() {
            self.submit_and_wait_retry_eintr(want)?;
        }

        Ok(())
    }

    fn submit_and_wait_retry_eintr(&self, want: usize) -> io::Result<()> {
        let result = loop {
            match self.io_uring.submit_and_wait(want) {
                Err(err) if err.kind() == io::ErrorKind::Interrupted => (),
                res => break res,
            }
        };

        result.map_err(|err| io_error_context(err, "failed to submit io_uring operations"))?;
        Ok(())
    }

    pub fn completed(&mut self) -> impl Iterator<Item = io::Result<(U, Req::Resp)>> + '_
    where
        Req: Finalize,
    {
        self.completions().map(|result| {
            let (user_data, request, length) = result?;
            let response = request.finalize(length)?;
            Ok((user_data, response))
        })
    }

    fn completions(&mut self) -> impl Iterator<Item = io::Result<(U, Req, u32)>> + '_ {
        self.io_uring.completion().map(|entry| {
            self.in_progress -= 1;

            let slot = entry.user_data() as usize;
            let result = entry.result();

            let (user_data, request) = self.state.complete(slot)?;

            if result >= 0 {
                Ok((user_data, request, result as _))
            } else {
                Err(io_error_context(
                    io::Error::from_raw_os_error(-result),
                    format!("io_uring operation in slot {slot} failed"),
                ))
            }
        })
    }
}

impl<Req, U> Drop for IoUringRuntime<Req, U> {
    fn drop(&mut self) {
        // TODO: Cancel operations with `io_uring::Submitter::register_sync_cancel`?

        while self.enqueued() > 0 || self.in_progress > 0 {
            self.submit_and_wait(self.in_progress)
                .expect("pending operations submitted");

            for result in self.completions() {
                if let Err(err) = result {
                    log::debug!("{err}");
                }
            }
        }
    }
}

#[derive(Debug)]
pub struct IoUringState<Req, U> {
    requests: Slab<Pending<Req, U>>,
}

#[derive(Debug)]
struct Pending<Req, U> {
    request: Req,
    user_data: U,
}

impl<Req, U> IoUringState<Req, U> {
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            requests: Slab::with_capacity(capacity),
        }
    }
}

impl<'file, U> IoUringState<Read<'file>, U> {
    pub fn read(
        &mut self,
        user_data: U,
        file: &'file IoUringFile,
        range: Range<u64>,
        align: usize,
    ) -> squeue::Entry {
        let Range { start, end } = range;

        let offset = start;
        let length = u32::try_from(end - start).expect("read length fit within u32");

        // O_DIRECT needs the buffer, offset and length aligned to KERNEL_PAGE_SIZE
        let (align, kernel_length) = if file.direct_io {
            assert!(
                offset.is_multiple_of(KERNEL_PAGE_SIZE as _),
                "O_DIRECT read offset must be aligned to {KERNEL_PAGE_SIZE} bytes (offset: {offset})",
            );

            let kernel_length = length
                .checked_next_multiple_of(KERNEL_PAGE_SIZE as _)
                .expect("read length fit within u32");
            (align.max(KERNEL_PAGE_SIZE), kernel_length)
        } else {
            (align, length)
        };

        let read = Read {
            file,
            offset,
            buffer: AVec::with_capacity(align, kernel_length as _),
            kernel_length,
            expected_length: length,
        };

        let (slot, read) = self.init(user_data, read);
        opcode::Read::new(file.fd(), read.buffer.as_mut_ptr(), kernel_length)
            .offset(offset)
            .build()
            .user_data(slot as u64)
    }
}

impl<'data, U> IoUringState<Write<'data>, U> {
    pub fn write(
        &mut self,
        user_data: U,
        file: &'data IoUringFile,
        offset: u64,
        bytes: &'data [u8],
    ) -> squeue::Entry {
        let length = u32::try_from(bytes.len()).expect("write length fit within u32");
        let write = Write {
            file,
            offset,
            bytes,
        };
        let (slot, _) = self.init(user_data, write);
        opcode::Write::new(file.fd(), bytes.as_ptr(), length)
            .offset(offset)
            .build()
            .user_data(slot as u64)
    }
}

impl<Req, U> IoUringState<Req, U> {
    fn init(&mut self, user_data: U, request: Req) -> (usize, &mut Req) {
        let entry = self.requests.vacant_entry();
        let slot = entry.key();
        let pending = entry.insert(Pending { request, user_data });
        (slot, &mut pending.request)
    }

    fn complete(&mut self, slot: usize) -> io::Result<(U, Req)> {
        let pending = self.requests.try_remove(slot).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("request slot {slot} is empty"),
            )
        })?;

        let Pending { request, user_data } = pending;
        Ok((user_data, request))
    }
}

impl<Req, U> Drop for IoUringState<Req, U> {
    fn drop(&mut self) {
        debug_assert!(self.requests.is_empty());
    }
}

/// Validate that io_uring request completed successfully and extract response to return
pub trait Finalize {
    type Resp;
    fn finalize(self, result: u32) -> io::Result<Self::Resp>;
}

#[derive(Clone, Debug)]
pub struct Read<'file> {
    pub(super) file: &'file IoUringFile,
    pub(super) offset: u64,
    pub(super) buffer: AVec<u8, RuntimeAlign>,
    /// Length requested from the kernel: `expected_length`, rounded up to whole blocks for
    /// `O_DIRECT`.
    pub(super) kernel_length: u32,
    /// Length requested by the caller.
    pub(super) expected_length: u32,
}

impl<'file> Finalize for Read<'file> {
    type Resp = AVec<u8, RuntimeAlign>;

    /// Like `read(2)`, a successful io_uring read may be short, e.g. at the end of the file, or if
    /// the disk fails halfway through. Read the rest synchronously: this either completes the read,
    /// or returns the actual error (e.g. `EIO`), which a short read does not carry.
    ///
    /// An `O_DIRECT` read may also be longer than what the caller asked for, because it always
    /// covers whole blocks.
    fn finalize(self, bytes_read: u32) -> io::Result<Self::Resp> {
        let Self {
            file,
            offset,
            mut buffer,
            kernel_length,
            expected_length,
        } = self;

        assert!(buffer.capacity() >= bytes_read as _);
        unsafe { buffer.set_len(bytes_read as _) };

        if bytes_read < expected_length {
            buffer.resize(kernel_length as _, 0);
            read_rest(
                file,
                offset,
                &mut buffer,
                bytes_read as _,
                expected_length as _,
            )?;
        }

        buffer.truncate(expected_length as _);
        Ok(buffer)
    }
}

/// Synchronously continue a read at `offset` of which the first `filled` bytes are in `buffer`
/// already, until at least `expected` bytes are.
#[cold]
fn read_rest(
    file: &IoUringFile,
    offset: u64,
    buffer: &mut [u8],
    mut filled: usize,
    expected: usize,
) -> io::Result<()> {
    while filled < expected {
        // `O_DIRECT` can only continue at a block boundary, read a partial block again
        let start = if file.direct_io {
            filled - filled % KERNEL_PAGE_SIZE
        } else {
            filled
        };

        let end = match file
            .file
            .read_at(&mut buffer[start..], offset + start as u64)
        {
            Ok(bytes_read) => start + bytes_read,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        };

        // No progress, this is the end of the file
        if end <= filled {
            return Err(io_error_context(
                io::Error::from(io::ErrorKind::UnexpectedEof),
                format!(
                    "failed to read {expected} bytes at offset {offset} from {}, got {filled} bytes",
                    file.file.path().display(),
                ),
            ));
        }

        filled = end;
    }

    Ok(())
}

#[derive(Copy, Clone, Debug)]
pub struct Write<'data> {
    file: &'data IoUringFile,
    offset: u64,
    bytes: &'data [u8],
}

impl<'data> Finalize for Write<'data> {
    type Resp = ();

    /// Like `write(2)`, a successful io_uring write may be short, most notably when the disk
    /// fills up halfway through. Write the rest synchronously: this either completes the write,
    /// or returns the actual error (e.g. `ENOSPC`), which a short write does not carry.
    fn finalize(self, bytes_written: u32) -> io::Result<()> {
        let Self {
            file,
            offset,
            bytes,
        } = self;

        let remaining = &bytes[bytes_written as usize..];
        if remaining.is_empty() {
            return Ok(());
        }

        file.file
            .write_all_at(remaining, offset + u64::from(bytes_written))
    }
}
