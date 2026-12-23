use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use nix::libc;
use nix::sys::resource::{Resource, getrlimit, setrlimit};

use super::super::*;
use super::pipeline::IoUringPipeline;
use super::*;
use crate::generic_consts::Sequential;
use crate::universal_io::UioResult;

/// Create `path`, populate it with the binary representation of `data`,
/// then open and return it.
fn test_file<T: bytemuck::Pod>(path: &Path, data: &[T], direct_io: bool) -> UioResult<IoUringFile> {
    fs_err::write(path, bytemuck::cast_slice(data))?;

    let fs = IoUringFs::from_context(Default::default())?;

    fs.open(
        path,
        OpenOptions::new_for_test(),
        IoUringOpenExtra {
            prevent_caching: direct_io,
        },
    )
}

/// Build a [`ReadRange`] for type `T` spanning `length` elements starting at
/// element `offset`. E.g. `read_range::<u64>(2, 10)` covers `[2_u64..12_u64]`
/// from the start of the file.
fn read_range<T>(offset: usize, length: usize) -> ReadRange {
    ReadRange {
        byte_offset: (offset * size_of::<T>()) as u64,
        length: length as u64,
    }
}

#[test]
fn test_io_uring_read() -> UioResult<()> {
    // 1. Populate test file with u64 binary data
    let dir = tempfile::tempdir().unwrap();

    let data: Vec<u64> = (0..128).collect();
    let file = test_file(&dir.path().join("test_u64.bin"), &data, false)?;
    let file = TypedStorage::<_, u64>::new(file);

    // 2. Read data back and verify it matches what was written

    // Read all elements
    let full = file.read(read_range::<u64>(0, data.len()), Sequential)?;
    assert_eq!(full.as_ref(), &data);

    // Read a sub-range (elements 10..30)
    let sub = file.read(read_range::<u64>(10, 20), Sequential)?;
    assert_eq!(sub.as_ref(), &data[10..30]);

    // Verify len()
    let len = file.len()?;
    assert_eq!(len, 128);

    Ok(())
}

#[test]
fn test_io_uring_read_batch_read_iter() -> UioResult<()> {
    let dir = tempfile::tempdir().unwrap();

    let data: Vec<u64> = (0..256).collect();
    let file = test_file(&dir.path().join("test_batch.bin"), &data, false)?;
    let file = TypedStorage::<_, u64>::new(file);

    // Non-contiguous ranges across the file (element offset, elements count)
    let ranges = [
        read_range::<u64>(0, 10),   // [0..10]
        read_range::<u64>(50, 20),  // [50..70]
        read_range::<u64>(100, 5),  // [100..105]
        read_range::<u64>(200, 56), // [200..256]
    ];

    let expected = [
        &data[0..10],
        &data[50..70],
        &data[100..105],
        &data[200..256],
    ];

    // --- read_batch (callback API) ---
    let mut batch_results = Vec::new();

    file.read_batch(ranges.into_iter().enumerate(), Sequential, |idx, items| {
        batch_results.push((idx, items.to_vec()));
        UioResult::Ok(())
    })?;

    batch_results.sort_by_key(|&(idx, _)| idx);

    for (idx, items) in batch_results {
        assert_eq!(
            items.as_slice(),
            expected[idx],
            "read_batch mismatch at index {idx}"
        );
    }

    // --- read_iter (iterator API) ---
    let read_iter = file.read_iter(ranges.into_iter().enumerate(), Sequential)?;

    let mut iter_results: Vec<_> = read_iter.collect::<UioResult<Vec<_>>>()?;
    iter_results.sort_by_key(|&(idx, _)| idx);

    for (idx, items) in iter_results {
        assert_eq!(
            items.as_ref(),
            expected[idx],
            "read_iter mismatch at index {idx}"
        );
    }

    // --- read_iter with more ranges than the io_uring queue depth (64 > 16) ---
    let many_ranges = (0..64).map(|i| read_range::<u64>(i, 1)).enumerate();

    let mut count = 0;
    for record in file.read_iter(many_ranges, Sequential)? {
        let (idx, items) = record?;

        assert_eq!(
            items.as_ref(),
            &[data[idx]],
            "many-ranges mismatch at index {idx}"
        );

        count += 1;
    }

    assert_eq!(count, 64);

    Ok(())
}

#[test]
fn test_io_uring_read_iter_concurrent() -> UioResult<()> {
    let dir = tempfile::tempdir().unwrap();

    // Large enough to span many io_uring batches (64 ranges, queue depth 16).
    const NUM_ELEMENTS: u64 = 6400;
    const NUM_RANGES: u64 = 64;
    const CHUNK: u64 = NUM_ELEMENTS / NUM_RANGES; // 100 elements per range

    // File A: 0..NUM_ELEMENTS
    let data_a: Vec<u64> = (0..NUM_ELEMENTS).collect();
    let file_a = test_file(&dir.path().join("a.bin"), &data_a, false)?;
    let file_a = TypedStorage::<_, u64>::new(file_a);

    // File B: offset so values never overlap with A.
    let data_b: Vec<u64> = (1_000_000..1_000_000 + NUM_ELEMENTS).collect();
    let file_b = test_file(&dir.path().join("b.bin"), &data_b, false)?;
    let file_b = TypedStorage::<_, u64>::new(file_b);

    // NUM_RANGES ranges, each reading CHUNK elements — well over the queue depth.
    let ranges_a = (0..NUM_RANGES).map(|i| read_range::<u64>((i * CHUNK) as usize, CHUNK as usize));
    let ranges_b = (0..NUM_RANGES).map(|i| read_range::<u64>((i * CHUNK) as usize, CHUNK as usize));

    let iter_a = file_a.read_iter(ranges_a.enumerate(), Sequential)?;
    let iter_b = file_b.read_iter(ranges_b.enumerate(), Sequential)?;

    // Zip alternates next() calls between the two iterators on the same
    // thread-local io_uring ring. With in-flight operations left across
    // next() calls, one iterator can reap the other's CQEs.
    let mut count = 0u64;

    for (rec_a, rec_b) in iter_a.zip(iter_b) {
        let (idx_a, cow_a) = rec_a?;
        let (idx_b, cow_b) = rec_b?;

        let chunk_len = CHUNK as usize;

        let offset_a = idx_a * chunk_len;
        let data_a = &data_a[offset_a..offset_a + chunk_len];
        assert_eq!(
            cow_a.as_ref(),
            data_a,
            "file A mismatch at range index {idx_a}"
        );

        let offset_b = idx_b * chunk_len;
        let data_b = &data_b[offset_b..offset_b + chunk_len];
        assert_eq!(
            cow_b.as_ref(),
            data_b,
            "file B mismatch at range index {idx_b}"
        );

        count += 1;
    }

    assert_eq!(count, NUM_RANGES);

    Ok(())
}

extern "C" fn noop_signal_handler(_sig: libc::c_int) {}

/// Asserts that `read_iter` handles `EINTR` transparently by retrying
/// `submit_and_wait`. Under signal bombardment with cold page cache,
/// no errors or panics should surface to the caller.
#[test]
fn test_io_uring_eintr_handling() -> UioResult<()> {
    // Install a no-op SIGUSR1 handler *without* SA_RESTART so that
    // io_uring_enter() receives EINTR instead of auto-restarting.
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = noop_signal_handler as *const () as usize;
        sa.sa_flags = 0;
        libc::sigemptyset(&mut sa.sa_mask);

        let ret = libc::sigaction(libc::SIGUSR1, &sa, std::ptr::null_mut());
        assert_eq!(ret, 0, "failed to install SIGUSR1 handler");
    }

    // 32 MB file — large enough that reads from cold cache block
    // inside io_uring_enter, giving signals a window to cause EINTR.
    const NUM_ELEMENTS: u64 = 4 * 1024 * 1024;
    const RANGES_PER_ROUND: u64 = 128;
    const TEST_DURATION_SECS: u64 = 10;

    let dir = tempfile::tempdir().unwrap();

    let data: Vec<u64> = (0..NUM_ELEMENTS).collect();
    let file = test_file(&dir.path().join("eintr_test.bin"), &data, false)?;
    let file = TypedStorage::<_, u64>::new(file);

    let stop = Arc::new(AtomicBool::new(false));
    let signals_sent = Arc::new(AtomicU64::new(0));
    let target_thread: libc::pthread_t = unsafe { libc::pthread_self() };

    let signal_thread = {
        let stop = stop.clone();
        let sent = signals_sent.clone();
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                unsafe { libc::pthread_kill(target_thread, libc::SIGUSR1) };
                sent.fetch_add(1, Ordering::Relaxed);
                std::thread::sleep(std::time::Duration::from_micros(50));
            }
        })
    };

    let chunk_size = NUM_ELEMENTS / RANGES_PER_ROUND;
    let mut eintr_errors = 0u64;
    let mut panics = 0u64;
    let mut rounds = 0u64;
    let start = std::time::Instant::now();

    while start.elapsed().as_secs() < TEST_DURATION_SECS {
        rounds += 1;

        // Evict pages so reads actually block in io_uring_enter.
        file.clear_ram_cache().ok();

        let ranges = (0..RANGES_PER_ROUND).map(|i| {
            let range = read_range::<u64>((i * chunk_size) as usize, chunk_size as usize);
            (i, range)
        });

        // catch_unwind: the Drop path has debug_assert!(self.is_empty())
        // which panics when in-flight requests leak due to EINTR.
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut errors = 0u64;

            let Ok(iter) = file.read_iter(ranges, Sequential) else {
                return 1;
            };

            for record in iter {
                if record.is_err() {
                    errors += 1;
                    break;
                }
            }

            errors
        }));

        match result {
            Ok(n) => eintr_errors += n,
            Err(_) => panics += 1,
        }

        if eintr_errors > 0 || panics > 0 {
            break;
        }
    }

    stop.store(true, Ordering::Relaxed);
    signal_thread.join().unwrap();

    let total_signals = signals_sent.load(Ordering::Relaxed);
    let failures = eintr_errors + panics;

    assert_eq!(
        failures, 0,
        "io_uring submit_and_wait does not retry on EINTR: \
         {eintr_errors} errors, {panics} panics in {rounds} rounds ({total_signals} signals). \
         Fix: retry submit_and_wait when it returns io::ErrorKind::Interrupted."
    );

    Ok(())
}

/// Reads an `O_DIRECT` file via [`IoUringFile::read_bytes`] and [`BorrowedIoUringPipeline`].
///
/// Every read is `KERNEL_PAGE_SIZE` aligned on both ends, with `align` set to `KERNEL_PAGE_SIZE`.
/// The last block extends past EOF, so its read returns a truncated tail of valid bytes.
#[test]
fn test_io_uring_direct_io() -> UioResult<()> {
    let dir = tempfile::tempdir().unwrap();

    // 2 + some pages of data
    let data: Vec<u8> = (0..KERNEL_PAGE_SIZE * 2 + 1337)
        .map(|idx| (idx % 256) as u8)
        .collect();

    let file = test_file(&dir.path().join("o_direct.bin"), &data, true)?;

    // Read each page-aligned block. Both ends of the range and `align` are `KERNEL_PAGE_SIZE`
    // aligned, as `O_DIRECT` requires.

    // --- via `read_bytes` ---
    for (idx, expected) in data.chunks(KERNEL_PAGE_SIZE).enumerate() {
        let start = idx * KERNEL_PAGE_SIZE;
        let end = start + expected.len();

        let range = start as u64..end as u64;
        let bytes = file.read_bytes(range, Sequential, KERNEL_PAGE_SIZE)?;

        assert_eq!(bytes.as_ref(), expected, "O_DIRECT block {idx} mismatch");
    }

    // --- via read pipeline ---
    let mut pipeline = IoUringPipeline::new()?;

    for (idx, expected) in data.chunks(KERNEL_PAGE_SIZE).enumerate() {
        let start = idx * KERNEL_PAGE_SIZE;
        let end = start + expected.len();

        let range = start as u64..end as u64;
        pipeline.schedule::<Sequential>((idx, expected), &file, range, KERNEL_PAGE_SIZE)?;
    }

    let mut count = 0;
    while let Some(((idx, expected), bytes)) = pipeline.wait()? {
        assert_eq!(
            bytes.as_ref(),
            expected,
            "O_DIRECT pipeline block {idx} mismatch",
        );

        count += 1;
    }

    let num_blocks = data.len().div_ceil(KERNEL_PAGE_SIZE);
    assert_eq!(count, num_blocks);

    Ok(())
}

/// Submit a write of `bytes` at `offset`, but have the kernel write only the first `submitted`
/// bytes, so that it completes short. Returns the result of the completed operation.
fn short_write(
    file: &IoUringFile,
    offset: u64,
    bytes: &[u8],
    submitted: u32,
) -> UioResult<io::Result<()>> {
    let mut rt = IoUringWriteRuntime::new()?;

    // Registers the full write in slot 0, submit a truncated entry in its place
    let _ = rt.state().write((), file, offset, bytes);
    let entry = ::io_uring::opcode::Write::new(file.fd(), bytes.as_ptr(), submitted)
        .offset(offset)
        .build()
        .user_data(0);

    rt.enqueue(entry)?;
    rt.submit_and_wait(1)?;

    let result = rt.completed().next().expect("write is completed");
    Ok(result.map(|((), ())| ()))
}

/// A short write must be completed, not panic.
#[test]
fn test_io_uring_short_write_is_completed() -> UioResult<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("short_write.bin");
    let file = test_file(&path, &[0u8; 64], false)?;

    let bytes: Vec<u8> = (1..=32).collect();

    for submitted in [0, 1, 31, 32] {
        fs_err::write(&path, [0u8; 64])?;
        short_write(&file, 16, &bytes, submitted)??;

        let written = fs_err::read(&path)?;
        assert_eq!(written[..16], [0; 16]);
        assert_eq!(written[16..48], bytes);
        assert_eq!(written[48..], [0; 16]);
    }

    Ok(())
}

/// If the rest of a short write can't be written, the error must be returned, not panic.
///
/// Uses `RLIMIT_FSIZE` to make the kernel itself cut the write short, and fail the retry. This is
/// how a full disk behaves as well: a short write up to the last free block, then `ENOSPC`.
#[test]
fn test_io_uring_short_write_returns_error() -> UioResult<()> {
    // The limit is process wide. Keep it well above what other tests may write.
    const LIMIT: u64 = 1 << 40;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("short_write_error.bin");

    // Sparse file, takes no actual disk space
    fs_err::File::create(&path)?.set_len(LIMIT + 4096)?;
    let mut file = IoUringFs.open(
        &path,
        OpenOptions::new_for_test(),
        IoUringOpenExtra::default(),
    )?;

    // Exceeding the limit also raises `SIGXFSZ`, which would kill the process
    unsafe { libc::signal(libc::SIGXFSZ, libc::SIG_IGN) };
    let (soft, hard) = getrlimit(Resource::RLIMIT_FSIZE).unwrap();
    setrlimit(Resource::RLIMIT_FSIZE, LIMIT, hard).unwrap();

    let bytes = [7u8; 128];
    let batch = file.write_batch([(LIMIT - 64, bytes.as_slice())]);
    let multi = IoUringFile::write_multi(
        std::slice::from_mut(&mut file),
        [(0, LIMIT - 64, bytes.as_slice())],
    );

    setrlimit(Resource::RLIMIT_FSIZE, soft, hard).unwrap();

    for result in [batch, multi] {
        let Err(UniversalIoError::Io(err)) = result else {
            panic!("expected an IO error, got {result:?}");
        };
        assert_eq!(err.kind(), io::ErrorKind::FileTooLarge);
    }

    // The runtime stays usable after a failed write
    file.write_batch([(0, bytes.as_slice())])?;

    Ok(())
}

/// Finalize a read of `range` as if the kernel only read the first `bytes_read` bytes of it.
fn short_read(file: &IoUringFile, range: Range<u64>, bytes_read: u32) -> io::Result<Vec<u8>> {
    let expected_length = (range.end - range.start) as u32;
    let (align, kernel_length) = if file.direct_io {
        let kernel_length = expected_length.next_multiple_of(KERNEL_PAGE_SIZE as u32);
        (KERNEL_PAGE_SIZE, kernel_length)
    } else {
        (1, expected_length)
    };

    let content = fs_err::read(file.file.path())?;
    let mut buffer = avec_rt!([align] | 0u8; kernel_length as usize);
    buffer[..bytes_read as usize]
        .copy_from_slice(&content[range.start as usize..][..bytes_read as usize]);

    let read = Read {
        file,
        offset: range.start,
        buffer,
        kernel_length,
        expected_length,
    };

    let result = read.finalize(bytes_read)?;
    Ok(result.to_vec())
}

/// Read a single range through the pipeline, which always goes through io_uring.
fn pipeline_read(file: &IoUringFile, range: Range<u64>) -> UioResult<Vec<u8>> {
    let mut pipeline = IoUringPipeline::new()?;
    pipeline.schedule::<Sequential>((), file, range, 1)?;
    let ((), bytes) = pipeline.wait()?.expect("there's exactly one read");
    Ok(bytes.to_vec())
}

fn assert_unexpected_eof(result: UioResult<Vec<u8>>) {
    let Err(UniversalIoError::Io(err)) = result else {
        panic!("expected an IO error, got {result:?}");
    };
    assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
}

/// A short read must be completed, not panic.
#[test]
fn test_io_uring_short_read_is_completed() -> UioResult<()> {
    const PAGE: u64 = KERNEL_PAGE_SIZE as u64;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("short_read.bin");
    let data: Vec<u8> = (0..PAGE * 3 + 1337).map(|i| (i % 251) as u8).collect();

    for direct_io in [false, true] {
        let file = test_file(&path, &data, direct_io)?;

        // Ends within a block, at a block boundary, and at the end of the file
        for end in [PAGE * 2 + 100, PAGE * 3, data.len() as u64] {
            let expected = &data[PAGE as usize..end as usize];

            // Cut short at a block boundary, and within a block
            for bytes_read in [0, 1, 512, PAGE as u32, PAGE as u32 + 1] {
                if bytes_read as usize > expected.len() {
                    continue;
                }
                let bytes = short_read(&file, PAGE..end, bytes_read)?;
                assert_eq!(bytes, expected, "{direct_io} {end} {bytes_read}");
            }
        }
    }

    Ok(())
}

/// Reading past the end of the file, e.g. because it got truncated, must return an error, not panic.
#[test]
fn test_io_uring_read_past_eof_returns_error() -> UioResult<()> {
    const PAGE: u64 = KERNEL_PAGE_SIZE as u64;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("read_past_eof.bin");
    let data = vec![7u8; KERNEL_PAGE_SIZE + 1337];

    for direct_io in [false, true] {
        let file = test_file(&path, &data, direct_io)?;

        // Partially and entirely past the end of the file
        assert_unexpected_eof(pipeline_read(&file, PAGE..PAGE + 1338));
        assert_unexpected_eof(pipeline_read(&file, 0..PAGE * 3));
        assert_unexpected_eof(pipeline_read(&file, PAGE * 2..PAGE * 3));

        // Other reads still work after a failed one
        assert_eq!(pipeline_read(&file, PAGE..PAGE + 1337)?, data[..1337]);
    }

    Ok(())
}

/// `O_DIRECT` reads whole blocks, only the requested part must be returned.
#[test]
fn test_io_uring_direct_io_partial_block() -> UioResult<()> {
    let dir = tempfile::tempdir().unwrap();
    let data: Vec<u8> = (0..KERNEL_PAGE_SIZE * 2).map(|i| (i % 251) as u8).collect();
    let file = test_file(&dir.path().join("partial_block.bin"), &data, true)?;

    for length in [1, 100, KERNEL_PAGE_SIZE + 1] {
        assert_eq!(pipeline_read(&file, 0..length as u64)?, data[..length]);
    }

    Ok(())
}
