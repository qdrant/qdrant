use std::cmp::Ordering;
use std::io::{Error, ErrorKind, Result};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::{fmt, mem, ops, result, thread};

use fs_err as fs;
use fs_err::File;
use log::{debug, info, trace};
pub use segment::{Entry, Segment};

use crate::segment_creator::SegmentCreatorV2;

mod mmap_view_sync;
mod segment;
mod segment_creator;
pub mod test_utils;

#[cfg(test)]
mod test_segment_recovery;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WalOptions {
    /// The segment capacity. Defaults to 32MiB.
    pub segment_capacity: usize,

    /// The number of segments to create ahead of time, so that appends never
    /// need to wait on creating a new segment.
    pub segment_queue_len: usize,

    /// The number of "closed-*" wal files to retain. Defaults to 1.
    pub retain_closed: NonZeroUsize,
}

impl Default for WalOptions {
    fn default() -> WalOptions {
        WalOptions {
            segment_capacity: 32 * 1024 * 1024,
            segment_queue_len: 0,
            retain_closed: NonZeroUsize::new(1).unwrap(),
        }
    }
}

/// An open segment and its ID.
#[derive(Debug)]
struct OpenSegment {
    pub id: u64,
    pub segment: Segment,
}

/// A closed segment, and the associated start and stop indices.
#[derive(Debug)]
struct ClosedSegment {
    pub start_index: u64,
    pub segment: Segment,
}

enum WalSegment {
    Open(OpenSegment),
    Closed(ClosedSegment),
}

struct PendingFlush {
    start_index: u64,
    flush_offset: usize,
    handle: thread::JoinHandle<Result<()>>,
}

/// A write ahead log.
///
/// ### Logging
///
/// Wal operations are logged. Metadata operations (open) are logged at `info`
/// level. Segment operations (create, close, delete) are logged at `debug`
/// level. Flush operations are logged at `debug` level. Entry operations
/// (append, truncate) are logged at `trace` level. Long-running or multi-step
/// operations will log a message at a lower level when beginning, and a final
/// completion message.
pub struct Wal {
    /// The segment currently being appended to.
    open_segment: OpenSegment,
    closed_segments: Vec<ClosedSegment>,
    creator: SegmentCreatorV2,

    /// The number of closed segments to retain.
    retain_closed: NonZeroUsize,

    /// The directory which contains the write ahead log. Used to hold an open
    /// file lock for the lifetime of the log and sync directory entries on Unix.
    #[cfg_attr(target_os = "windows", expect(dead_code))]
    dir: File,

    /// The directory path.
    path: PathBuf,

    /// Tracks the flush status of recently closed segments between user calls
    /// to `Wal::flush`.
    flush: Option<PendingFlush>,

    /// Set on Unix after unlinking a closed segment until `self.dir.sync_all()` succeeds.
    #[cfg(not(target_os = "windows"))]
    dir_sync_pending: bool,

    /// Closed segment file on Windows whose mmap was dropped for deletion but
    /// `remove_file` failed, retried before subsequent WAL mutations or flushes.
    #[cfg(target_os = "windows")]
    pending_deleted_segment: Option<PathBuf>,
}

impl Wal {
    pub fn open<P>(path: P) -> Result<Wal>
    where
        P: AsRef<Path>,
    {
        Wal::with_options(path, &WalOptions::default())
    }

    pub fn generate_empty_wal_starting_at_index(
        path: impl Into<PathBuf>,
        options: &WalOptions,
        index: u64,
    ) -> Result<()> {
        let open_id = 0;
        let mut path_buf = path.into();
        path_buf.push(format!("open-{open_id}"));
        let segment = OpenSegment {
            id: index + 1,
            segment: Segment::create(&path_buf, options.segment_capacity)?,
        };

        let mut close_segment = close_segment(segment, index + 1)?;

        close_segment.segment.flush()
    }

    pub fn with_options<P>(path: P, options: &WalOptions) -> Result<Wal>
    where
        P: AsRef<Path>,
    {
        debug!("Wal {{ path: {:?} }}: opening", path.as_ref());

        #[cfg(not(target_os = "windows"))]
        let path = path.as_ref().to_path_buf();
        #[cfg(not(target_os = "windows"))]
        let dir = File::open(&path)?;

        // Windows workaround. Directories cannot be exclusively held so we create a proxy file
        // inside the tmp directory which is used for locking. This is done because:
        // - A Windows directory is not a file unlike in Linux, so we cannot open it with
        //   `File::open` nor lock it with `try_lock`
        // - We want this to be auto-deleted together with the `TempDir`
        #[cfg(target_os = "windows")]
        let mut path = path.as_ref().to_path_buf();
        #[cfg(target_os = "windows")]
        let dir = {
            path.push(".wal");
            let dir = File::options()
                .create(true)
                .read(true)
                .write(true)
                .truncate(true)
                .open(&path)?;
            path.pop();
            dir
        };

        // Use `fs4`'s `flock(2)`-based lock rather than `dir.try_lock()`.
        //
        // `dir.try_lock()` resolves to the inherent `fs_err`/`std` `File::try_lock`,
        // which is gated to a fixed list of targets in stdlib and returns
        // `ErrorKind::Unsupported` ("try_lock() not supported") on others — notably
        // Android. `fs4::FileExt::try_lock` issues a direct `flock(LOCK_EX | LOCK_NB)`
        // syscall, which Android supports. We call it via UFCS on the underlying
        // `std::fs::File` because the trait method collides with the inherent one
        // (which would otherwise win method resolution).
        fs4::FileExt::try_lock(dir.file())?;

        // Holds open segments in the directory.
        let mut open_segments: Vec<OpenSegment> = Vec::new();
        let mut closed_segments: Vec<ClosedSegment> = Vec::new();

        for entry in fs::read_dir(&path)? {
            match open_dir_entry(entry?)? {
                Some(WalSegment::Open(open_segment)) => open_segments.push(open_segment),
                Some(WalSegment::Closed(closed_segment)) => closed_segments.push(closed_segment),
                None => {}
            }
        }

        // Validate the closed segments. They must be non-overlapping, and contiguous.
        closed_segments.sort_by_key(|s| s.start_index);
        let mut next_start_index = closed_segments
            .first()
            .map_or(0, |segment| segment.start_index);
        for &ClosedSegment {
            start_index,
            ref segment,
        } in &closed_segments
        {
            match start_index.cmp(&next_start_index) {
                Ordering::Less => {
                    return Err(Error::new(
                        ErrorKind::InvalidData,
                        format!(
                            "overlapping segments: segment at {start_index} overlaps with already-covered range up to {next_start_index}"
                        ),
                    ));
                }
                Ordering::Equal => {
                    next_start_index = start_index + segment.len() as u64;
                }
                Ordering::Greater => {
                    return Err(Error::new(
                        ErrorKind::InvalidData,
                        format!(
                            "missing segment(s) containing wal entries {next_start_index} to {start_index}"
                        ),
                    ));
                }
            }
        }

        // Validate the open segments.
        open_segments.sort_by_key(|s| s.id);

        // The latest open segment, may already have segments.
        let mut open_segment: Option<OpenSegment> = None;
        // Unused open segments.
        let mut unused_segments: Vec<OpenSegment> = Vec::new();

        for segment in open_segments {
            if !segment.segment.is_empty() {
                // This segment has already been written to. If a previous open
                // segment has also already been written to, we close it out and
                // replace it with this new one. This may happen because when a
                // segment is closed it is renamed, but the directory is not
                // sync'd, so the operation is not guaranteed to be durable.
                let stranded_segment = open_segment.take();
                open_segment = Some(segment);
                if let Some(segment) = stranded_segment {
                    let closed_segment = close_segment(segment, next_start_index)?;
                    next_start_index += closed_segment.segment.len() as u64;
                    closed_segments.push(closed_segment);
                }
            } else if open_segment.is_none() {
                open_segment = Some(segment);
            } else {
                unused_segments.push(segment);
            }
        }

        let mut creator = SegmentCreatorV2::new(
            &path,
            open_segment.as_ref(),
            unused_segments,
            options.segment_capacity,
            options.segment_queue_len,
        );

        let open_segment = match open_segment {
            Some(segment) => segment,
            None => creator.next()?,
        };

        let wal = Wal {
            open_segment,
            closed_segments,
            retain_closed: options.retain_closed,
            creator,
            dir,
            path,
            flush: None,
            #[cfg(not(target_os = "windows"))]
            dir_sync_pending: false,
            #[cfg(target_os = "windows")]
            pending_deleted_segment: None,
        };
        info!("{wal:?}: opened");
        Ok(wal)
    }

    fn join_pending_flush(&mut self) -> Result<()> {
        let Some(pending) = self.flush.take() else {
            return Ok(());
        };
        let result = pending
            .handle
            .join()
            .map_err(|err| Error::other(format!("wal flush thread panicked: {err:?}")))
            .and_then(|res| res);
        if let Err(err) = result {
            if let Some(last_closed) = self
                .closed_segments
                .last_mut()
                .filter(|segment| segment.start_index == pending.start_index)
            {
                last_closed
                    .segment
                    .mark_unflushed_from(pending.flush_offset);
            }
            return Err(err);
        }
        Ok(())
    }

    fn retire_open_segment(&mut self) -> Result<()> {
        trace!("{self:?}: retiring open segment");
        self.join_pending_flush()?;

        let flushed_truncate = self.open_segment.segment.has_pending_truncate_flush();
        if flushed_truncate {
            // Propagate truncation flush failures before transferring ownership of
            // `open_segment`, rather than deferring the error through `self.flush`.
            self.open_segment.segment.flush()?;
        }

        let mut segment = self.creator.next()?;
        let start_index = self.open_segment_start_index();
        let closed_path = self
            .open_segment
            .segment
            .path()
            .with_file_name(format!("closed-{start_index}"));

        #[cfg(not(target_os = "windows"))]
        {
            if let Some(last_closed) = self.closed_segments.last_mut()
                && last_closed.segment.is_empty()
                && last_closed.segment.path() != closed_path
                && let Err(err) = last_closed.segment.rename(&closed_path)
            {
                self.creator.push_front(segment);
                return Err(err);
            }
            if let Err(err) = self.open_segment.segment.rename(&closed_path) {
                self.creator.push_front(segment);
                return Err(err);
            }
            // POSIX `rename` already atomically replaced the empty sentinel on disk.
            self.closed_segments
                .pop_if(|last_closed| last_closed.segment.is_empty());
        }

        #[cfg(target_os = "windows")]
        {
            if let Some(empty_segment) = self
                .closed_segments
                .last_mut()
                .filter(|last_closed| last_closed.segment.is_empty())
            {
                // Stage the mapped empty sentinel under a `tmp-*` name so Windows allows
                // renaming `open_segment` into `closed-{start_index}` while keeping the
                // sentinel intact in `closed_segments` and recoverable if `rename` fails.
                let empty_path = empty_segment.segment.path().to_path_buf();
                let staged_path = empty_path.with_file_name(format!("tmp-empty-{start_index}"));
                if empty_path != staged_path
                    && let Err(err) = empty_segment.segment.rename(&staged_path)
                {
                    self.creator.push_front(segment);
                    return Err(err);
                }
                if let Err(err) = self.open_segment.segment.rename(&closed_path) {
                    if empty_path != staged_path {
                        let _ = empty_segment.segment.rename(&empty_path);
                    }
                    self.creator.push_front(segment);
                    return Err(err);
                }
                let empty_segment = self.closed_segments.pop().unwrap();
                if let Err(err) = empty_segment.segment.delete() {
                    log::warn!(
                        "Failed to delete replaced empty WAL segment {staged_path:?}: {err}"
                    );
                }
            } else if let Err(err) = self.open_segment.segment.rename(&closed_path) {
                self.creator.push_front(segment);
                return Err(err);
            }
        }

        // Ownership transfer is infallible from here on.
        mem::swap(&mut self.open_segment, &mut segment);

        if !flushed_truncate && segment.segment.has_pending_flush() {
            let flush_offset = segment.segment.flush_offset();
            self.flush = Some(PendingFlush {
                start_index,
                flush_offset,
                handle: segment.segment.flush_async(),
            });
        }

        segment.segment.close();
        self.closed_segments.push(ClosedSegment {
            start_index,
            segment: segment.segment,
        });
        debug!("{self:?}: open segment retired. start_index: {start_index}");
        Ok(())
    }

    pub fn append<T>(&mut self, entry: &T) -> Result<u64>
    where
        T: ops::Deref<Target = [u8]>,
    {
        trace!("{:?}: appending entry of length {}", self, entry.len());
        self.finish_pending_truncate_barriers()?;
        if !self.open_segment.segment.sufficient_capacity(entry.len()) {
            if !self.open_segment.segment.is_empty() {
                self.retire_open_segment()?;
            }
            self.open_segment.segment.ensure_capacity(entry.len())?;
        }

        Ok(self.open_segment_start_index()
            + self.open_segment.segment.append(entry).unwrap() as u64)
    }

    pub fn flush_open_segment(&mut self) -> Result<()> {
        trace!("{self:?}: flushing open segments");
        self.finish_pending_truncate_barriers()?;
        self.open_segment.segment.flush()?;
        Ok(())
    }

    pub fn flush_open_segment_async(&mut self) -> thread::JoinHandle<Result<()>> {
        trace!("{self:?}: flushing open segments");
        if let Err(err) = self.finish_pending_truncate_barriers() {
            return thread::spawn(move || Err(err));
        }
        self.open_segment.segment.flush_async()
    }

    /// Retrieve the entry with the provided index from the log.
    pub fn entry(&self, index: u64) -> Option<Entry<'_>> {
        let open_start_index = self.open_segment_start_index();
        if index >= open_start_index {
            return self
                .open_segment
                .segment
                .entry((index - open_start_index) as usize);
        }

        match self.find_closed_segment(index) {
            Ok(segment_index) => {
                let segment = &self.closed_segments[segment_index];
                segment
                    .segment
                    .entry((index - segment.start_index) as usize)
            }
            Err(i) => {
                // Sanity check that the missing index is less than the start of the log.
                assert_eq!(0, i);
                None
            }
        }
    }

    fn finish_pending_truncate_barriers(&mut self) -> Result<()> {
        #[cfg(not(target_os = "windows"))]
        if self.dir_sync_pending {
            self.dir.sync_all()?;
            self.dir_sync_pending = false;
        }
        #[cfg(target_os = "windows")]
        if let Some(path) = self.pending_deleted_segment.as_deref() {
            if let Err(err) = fs::remove_file(path)
                && err.kind() != ErrorKind::NotFound
            {
                return Err(err);
            }
            self.pending_deleted_segment = None;
        }
        if let Some(last_closed) = self.closed_segments.last_mut()
            && last_closed.segment.has_pending_flush()
        {
            last_closed.segment.flush()?;
        }
        Ok(())
    }

    fn delete_closed_segments_from(&mut self, from_segment_idx: usize) -> Result<()> {
        // Delete newest closed segments first and sync the directory on Unix after each
        // removal so a crash mid-truncation always leaves a contiguous closed prefix on disk.
        while self.closed_segments.len() > from_segment_idx {
            #[cfg(not(target_os = "windows"))]
            {
                let path = self.closed_segments.last().unwrap().segment.path();
                fs::remove_file(path)?;
                self.closed_segments.pop();
                self.dir_sync_pending = true;
                self.dir.sync_all()?;
                self.dir_sync_pending = false;
            }
            #[cfg(target_os = "windows")]
            {
                let segment = self.closed_segments.pop().unwrap();
                let path = segment.segment.path().to_path_buf();
                if let Err(err) = segment.segment.delete() {
                    if err.kind() != ErrorKind::NotFound {
                        self.pending_deleted_segment = Some(path);
                    }
                    return Err(err);
                }
            }
        }
        Ok(())
    }

    /// Truncates entries in the log beginning with `from`.
    ///
    /// Entries can be immediately appended to the log once this method returns,
    /// but the truncated entries are not guaranteed to be removed until the
    /// wal is flushed.
    pub fn truncate(&mut self, from: u64) -> Result<()> {
        trace!("{self:?}: truncate from entry {from}");
        self.finish_pending_truncate_barriers()?;
        let open_start_index = self.open_segment_start_index();
        if from >= open_start_index {
            self.open_segment
                .segment
                .truncate((from - open_start_index) as usize);
        } else {
            // Wait for any pending background flush before mutating or deleting closed segments.
            self.join_pending_flush()?;

            // Truncate and flush the open segment first so its old entries cannot survive
            // after preceding closed segments are removed or shortened.
            self.open_segment.segment.truncate(0);
            self.open_segment.segment.flush()?;

            match self.find_closed_segment(from) {
                Ok(index) => {
                    if from == self.closed_segments[index].start_index {
                        self.delete_closed_segments_from(index)?;
                    } else {
                        // Durably remove trailing closed segments BEFORE shortening
                        // `closed_segments[index]` so a crash cannot leave a
                        // `missing segment(s)` gap on recovery.
                        self.delete_closed_segments_from(index + 1)?;
                        let segment = &mut self.closed_segments[index];
                        segment
                            .segment
                            .truncate((from - segment.start_index) as usize);
                        // flushing closed segment after truncation
                        segment.segment.flush()?;
                    }
                }
                Err(index) => {
                    // The truncate index is before the first entry of the wal
                    assert!(
                        from <= self
                            .closed_segments
                            .get(index)
                            .map_or(0, |segment| segment.start_index)
                    );
                    self.delete_closed_segments_from(0)?;
                }
            }
        }
        Ok(())
    }

    /// Possibly removes entries from the beginning of the log before the given index.
    ///
    /// After calling this method, the `first_index` will be between the current
    /// `first_index` (inclusive), and `until` (exclusive).
    ///
    /// This always keeps at least one closed segment.
    pub fn prefix_truncate(&mut self, until: u64) -> Result<()> {
        trace!("{self:?}: prefix_truncate until entry {until}");

        // Return early if everything up to `until` has already been truncated
        if until
            <= self
                .closed_segments
                .first()
                .map_or(0, |segment| segment.start_index)
        {
            return Ok(());
        }

        // Retain closed segments starting from this index.
        // If `retain_closed` is 1 (default), only the last closed segment will be preserved.
        let retain_start_index = self
            .closed_segments
            .len()
            .saturating_sub(self.retain_closed.get());

        // If `until` goes into or above our open segment, delete till preserved closed segment index
        if until >= self.open_segment_start_index() {
            for segment in self.closed_segments.drain(..retain_start_index) {
                segment.segment.delete()?
            }
            return Ok(());
        }

        // Delete all closed segments before the one `until` is in
        let index = self.find_closed_segment(until).unwrap();
        let truncate_until_index = index.min(retain_start_index);
        trace!("{self:?}: prefix truncating until closed segment {truncate_until_index}");
        for segment in self.closed_segments.drain(..truncate_until_index) {
            segment.segment.delete()?
        }
        Ok(())
    }

    /// Returns the start index of the open segment.
    fn open_segment_start_index(&self) -> u64 {
        self.closed_segments
            .last()
            .map_or(0, |segment: &ClosedSegment| {
                segment.start_index + segment.segment.len() as u64
            })
    }

    fn find_closed_segment(&self, index: u64) -> result::Result<usize, usize> {
        self.closed_segments.binary_search_by(|segment| {
            if index < segment.start_index {
                Ordering::Greater
            } else if index >= segment.start_index + segment.segment.len() as u64 {
                Ordering::Less
            } else {
                Ordering::Equal
            }
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn num_segments(&self) -> usize {
        self.closed_segments.len() + 1
    }

    pub fn num_entries(&self) -> u64 {
        self.open_segment_start_index()
            - self
                .closed_segments
                .first()
                .map_or(0, |segment| segment.start_index)
            + self.open_segment.segment.len() as u64
    }

    /// The index of the first entry.
    pub fn first_index(&self) -> u64 {
        self.closed_segments
            .first()
            .map_or(0, |segment| segment.start_index)
    }

    /// The index of the last entry
    pub fn last_index(&self) -> u64 {
        let num_entries = self.num_entries();
        self.first_index() + num_entries.saturating_sub(1)
    }

    /// Remove all entries
    pub fn clear(&mut self) -> Result<()> {
        self.truncate(self.first_index())
    }

    /// Set how many segments closed segments to retain on prefix truncation.
    ///
    /// Can't be less than 1. If 0 is provided, it will be set to 1.
    pub fn set_retention(&mut self, retain_closed: usize) {
        self.retain_closed = NonZeroUsize::new(retain_closed.max(1)).unwrap();
    }
}

impl fmt::Debug for Wal {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let Self {
            open_segment,
            closed_segments,
            path,
            creator: _,
            retain_closed: _,
            dir: _,
            flush: _,
            #[cfg(not(target_os = "windows"))]
                dir_sync_pending: _,
            #[cfg(target_os = "windows")]
                pending_deleted_segment: _,
        } = self;
        let start_index = closed_segments
            .first()
            .map_or(0, |segment| segment.start_index);
        let end_index = self.open_segment_start_index() + open_segment.segment.len() as u64;
        f.debug_struct("Wal")
            .field("path", path)
            .field("segment-count", &(closed_segments.len() + 1))
            .field("entries", &format_args!("[{start_index}, {end_index})"))
            .finish_non_exhaustive()
    }
}

fn close_segment(mut segment: OpenSegment, start_index: u64) -> Result<ClosedSegment> {
    let new_path = segment
        .segment
        .path()
        .with_file_name(format!("closed-{start_index}"));
    segment.segment.rename(new_path)?;
    segment.segment.close();
    Ok(ClosedSegment {
        start_index,
        segment: segment.segment,
    })
}

fn open_dir_entry(entry: fs::DirEntry) -> Result<Option<WalSegment>> {
    let metadata = entry.metadata()?;

    let error = || {
        Error::new(
            ErrorKind::InvalidData,
            format!("unexpected entry in wal directory: {:?}", entry.path()),
        )
    };

    if !metadata.is_file() {
        return Ok(None); // ignore non-files
    }

    let filename = entry.file_name().into_string().map_err(|_| error())?;
    match filename.split_once('-') {
        Some(("tmp", _)) => {
            // remove temporary files.
            fs::remove_file(entry.path())?;
            Ok(None)
        }
        Some(("open", id)) => {
            let id = u64::from_str(id).map_err(|_| error())?;
            let segment = Segment::open(entry.path())?;
            Ok(Some(WalSegment::Open(OpenSegment { id, segment })))
        }
        Some(("closed", start)) => {
            let start = u64::from_str(start).map_err(|_| error())?;
            let segment = Segment::open(entry.path())?;
            Ok(Some(WalSegment::Closed(ClosedSegment {
                start_index: start,
                segment,
            })))
        }
        _ => Ok(None), // Ignore other files.
    }
}

#[cfg(test)]
mod test {
    use std::io::{ErrorKind, Write};
    use std::num::{NonZeroU8, NonZeroUsize};

    use fs_err as fs;
    use log::trace;
    use quickcheck::{QuickCheck, TestResult};
    use tempfile::Builder;

    use super::{Wal, WalOptions};
    use crate::test_utils::EntryGenerator;

    /// Windows has very slow IO
    #[cfg(target_os = "windows")]
    const QC_TESTS: u64 = 3;

    #[cfg(not(target_os = "windows"))]
    const QC_TESTS: u64 = 50;

    fn init_logger() {
        let _ = env_logger::builder().is_test(true).try_init();
    }

    #[test]
    fn test_generate_empty_wal() {
        init_logger();
        let dir = Builder::new().prefix("wal").tempdir().unwrap();
        let options = WalOptions {
            segment_capacity: 80,
            segment_queue_len: 3,
            retain_closed: NonZeroUsize::new(1).unwrap(),
        };

        // Create empty wal with initial id 10.
        let init_offset = 10;
        Wal::generate_empty_wal_starting_at_index(dir.path(), &options, init_offset).unwrap();

        let mut wal = Wal::with_options(dir.path(), &options).unwrap();

        let first_index = wal.first_index();
        let last_index = wal.last_index();
        let num_entries = wal.num_entries();

        assert!(first_index <= last_index);
        assert_eq!(num_entries, 0);

        let next_entry: Vec<u8> = vec![1, 2, 3];
        let op = wal.append(&next_entry).unwrap();

        assert!(op > init_offset);

        let first_index = wal.first_index();
        let last_index = wal.last_index();
        let num_entries = wal.num_entries();

        assert!(first_index <= last_index);
        assert_eq!(num_entries, 1);

        wal.append(&next_entry).unwrap();
        wal.append(&next_entry).unwrap();

        let first_index = wal.first_index();
        let last_index = wal.last_index();
        let num_entries = wal.num_entries();

        assert!(first_index <= last_index);
        assert_eq!(num_entries, 3);
    }

    #[test]
    fn test_create_empty_wal_with_initial_id() {
        init_logger();
        let dir = Builder::new().prefix("wal").tempdir().unwrap();
        let options = WalOptions {
            segment_capacity: 80,
            segment_queue_len: 3,
            retain_closed: NonZeroUsize::new(1).unwrap(),
        };

        // Create empty wal with initial id 10.
        let init_offset = 10;
        Wal::generate_empty_wal_starting_at_index(dir.path(), &options, init_offset).unwrap();

        let mut wal = Wal::with_options(dir.path(), &options).unwrap();

        let last_index = wal.last_index();

        assert!(last_index > init_offset);

        assert_eq!(wal.num_entries(), 0);

        let next_entry: Vec<u8> = vec![1, 2, 3];

        wal.append(&next_entry).unwrap();

        let last_index = wal.last_index();
        assert_eq!(last_index, init_offset + 1);

        assert_eq!(wal.num_entries(), 1);

        let entry_count = 50;

        let entries = EntryGenerator::new().take(entry_count).collect::<Vec<_>>();

        for entry in &entries {
            wal.append(entry).unwrap();
        }

        let last_index = wal.last_index();
        assert_eq!(last_index, init_offset + 1 + entry_count as u64);

        assert_eq!(wal.num_entries(), 1 + entry_count as u64);

        // read random entry back to make sure it is correct.
        {
            let entry_index = init_offset + 1;
            let entry = wal.entry(entry_index).unwrap();
            assert_eq!(next_entry[..], entry[..]);

            let entry_index = init_offset + 1 + entry_count as u64;
            let entry = wal.entry(entry_index).unwrap();
            assert_eq!(entries[entry_count - 1][..], entry[..]);

            let entry_index = init_offset + 1 + 10;
            let entry = wal.entry(entry_index).unwrap();
            assert_eq!(entries[9][..], entry[..]);
        }

        wal.prefix_truncate(init_offset).unwrap();

        assert_eq!(wal.num_entries(), entry_count as u64 + 1);

        wal.prefix_truncate(init_offset + 20).unwrap();

        assert!(wal.num_entries() < entry_count as u64 + 1);

        let truncate_index = init_offset + 30;
        wal.truncate(truncate_index).unwrap();

        let last_index = wal.last_index();
        assert_eq!(last_index, truncate_index - 1);
    }

    /// Check that entries appended to the write ahead log can be read back.
    #[test]
    fn check_wal() {
        init_logger();
        fn wal(entry_count: u8) -> TestResult {
            let dir = Builder::new().prefix("wal").tempdir().unwrap();
            let mut wal = Wal::with_options(
                dir.path(),
                &WalOptions {
                    segment_capacity: 80,
                    segment_queue_len: 3,
                    retain_closed: NonZeroUsize::new(1).unwrap(),
                },
            )
            .unwrap();
            let entries = EntryGenerator::new()
                .take(entry_count as usize)
                .collect::<Vec<_>>();

            for entry in &entries {
                wal.append(entry).unwrap();
            }

            for (index, expected) in entries.iter().enumerate() {
                match wal.entry(index as u64) {
                    Some(ref entry) if entry[..] != expected[..] => return TestResult::failed(),
                    None => return TestResult::failed(),
                    _ => (),
                }
            }
            TestResult::passed()
        }

        QuickCheck::new()
            .tests(QC_TESTS)
            .quickcheck(wal as fn(u8) -> TestResult);
    }

    #[test]
    fn check_last_index() {
        init_logger();
        fn check(entry_count: u8) -> TestResult {
            let dir = Builder::new().prefix("wal").tempdir().unwrap();
            let mut wal = Wal::with_options(
                dir.path(),
                &WalOptions {
                    segment_capacity: 80,
                    segment_queue_len: 3,
                    retain_closed: NonZeroUsize::new(1).unwrap(),
                },
            )
            .unwrap();
            let entries = EntryGenerator::new()
                .take(entry_count as usize)
                .collect::<Vec<_>>();

            for entry in &entries {
                wal.append(entry).unwrap();
            }
            if entries.is_empty() {
                assert_eq!(wal.last_index(), 0);
            } else {
                assert_eq!(wal.last_index(), entries.len() as u64 - 1);
            }

            let last_index = wal.last_index();
            if wal.entry(last_index).is_none() && wal.num_entries() != 0 {
                return TestResult::failed();
            }
            if wal.entry(last_index + 1).is_some() {
                return TestResult::failed();
            }
            TestResult::passed()
        }

        QuickCheck::new()
            .tests(QC_TESTS)
            .quickcheck(check as fn(u8) -> TestResult)
    }

    #[test]
    fn check_clear() {
        init_logger();
        fn check(entry_count: u8) -> TestResult {
            let dir = Builder::new().prefix("wal").tempdir().unwrap();
            let mut wal = Wal::with_options(
                dir.path(),
                &WalOptions {
                    segment_capacity: 80,
                    segment_queue_len: 3,
                    retain_closed: NonZeroUsize::new(1).unwrap(),
                },
            )
            .unwrap();
            let entries = EntryGenerator::new()
                .take(entry_count as usize)
                .collect::<Vec<_>>();

            for entry in &entries {
                wal.append(entry).unwrap();
            }
            wal.clear().unwrap();
            TestResult::from_bool(wal.num_entries() == 0)
        }

        QuickCheck::new()
            .tests(QC_TESTS)
            .quickcheck(check as fn(u8) -> TestResult)
    }

    /// Check that the Wal will read previously written entries.
    #[test]
    fn check_reopen() {
        init_logger();
        fn wal(entry_count: u8) -> TestResult {
            let entries = EntryGenerator::new()
                .take(entry_count as usize)
                .collect::<Vec<_>>();
            let dir = Builder::new().prefix("wal").tempdir().unwrap();
            {
                let mut wal = Wal::with_options(
                    dir.path(),
                    &WalOptions {
                        segment_capacity: 80,
                        segment_queue_len: 3,
                        retain_closed: NonZeroUsize::new(1).unwrap(),
                    },
                )
                .unwrap();
                for entry in &entries {
                    let _ = wal.append(entry);
                }
            }

            {
                // Create fake temp file to simulate a crash.
                let mut file = fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .open(dir.path().join("tmp-open-123"))
                    .unwrap();

                let _ = file.write(b"123").unwrap();
            }

            let wal = Wal::with_options(
                dir.path(),
                &WalOptions {
                    segment_capacity: 80,
                    segment_queue_len: 3,
                    retain_closed: NonZeroUsize::new(1).unwrap(),
                },
            )
            .unwrap();
            // Check that all of the entries are present.
            for (index, expected) in entries.iter().enumerate() {
                match wal.entry(index as u64) {
                    Some(ref entry) if entry[..] != expected[..] => return TestResult::failed(),
                    None => return TestResult::failed(),
                    _ => (),
                }
            }
            TestResult::passed()
        }

        QuickCheck::new()
            .tests(QC_TESTS)
            .quickcheck(wal as fn(u8) -> TestResult);
    }

    #[test]
    fn check_truncate() {
        init_logger();
        fn truncate(entry_count: u8, truncate: u8) -> TestResult {
            if truncate > entry_count {
                return TestResult::discard();
            }
            let dir = Builder::new().prefix("wal").tempdir().unwrap();
            let mut wal = Wal::with_options(
                dir.path(),
                &WalOptions {
                    segment_capacity: 80,
                    segment_queue_len: 3,
                    retain_closed: NonZeroUsize::new(1).unwrap(),
                },
            )
            .unwrap();
            let entries = EntryGenerator::new()
                .take(entry_count as usize)
                .collect::<Vec<_>>();

            for entry in &entries {
                if let Err(error) = wal.append(entry) {
                    return TestResult::error(error.to_string());
                }
            }

            wal.truncate(u64::from(truncate)).unwrap();

            for (index, expected) in entries.iter().take(truncate as usize).enumerate() {
                match wal.entry(index as u64) {
                    Some(ref entry) if entry[..] != expected[..] => return TestResult::failed(),
                    None => return TestResult::failed(),
                    _ => (),
                }
            }

            TestResult::from_bool(wal.entry(u64::from(truncate)).is_none())
        }

        QuickCheck::new()
            .tests(QC_TESTS)
            .quickcheck(truncate as fn(u8, u8) -> TestResult);
    }

    #[test]
    fn check_prefix_truncate() {
        init_logger();
        fn prefix_truncate(entry_count: u8, until: u8, retain_closed: NonZeroU8) -> TestResult {
            trace!(
                "prefix truncate; entry_count: {entry_count}, until: {until}, retain_closed: {retain_closed}",
            );
            if until > entry_count {
                return TestResult::discard();
            }
            let dir = Builder::new().prefix("wal").tempdir().unwrap();
            let mut wal = Wal::with_options(
                dir.path(),
                &WalOptions {
                    segment_capacity: 80,
                    segment_queue_len: 3,
                    retain_closed: NonZeroUsize::from(retain_closed),
                },
            )
            .unwrap();
            let entries = EntryGenerator::new()
                .take(entry_count as usize)
                .collect::<Vec<_>>();

            let mut has_ever_reached_max = false;
            let retain_closed = retain_closed.get() as usize;

            for entry in &entries {
                wal.append(entry).unwrap();
                if wal.closed_segments.len() >= retain_closed {
                    has_ever_reached_max = true;
                }
            }

            wal.prefix_truncate(u64::from(until)).unwrap();

            let retained = if has_ever_reached_max {
                // If it ever reaches max, it should stay there
                if until < entry_count {
                    // If `until` is (much) lower we might retain more to satisfy prefix_truncate
                    wal.closed_segments.len() >= retain_closed
                } else {
                    wal.closed_segments.len() == retain_closed
                }
            } else {
                wal.closed_segments.len() < retain_closed
            };

            let num_entries = wal.num_entries() as u8;
            TestResult::from_bool(
                num_entries <= entry_count && num_entries >= entry_count - until && retained,
            )
        }
        QuickCheck::new()
            .tests(QC_TESTS)
            .quickcheck(prefix_truncate as fn(u8, u8, NonZeroU8) -> TestResult);
    }

    #[test]
    fn test_append() {
        init_logger();
        let dir = Builder::new().prefix("wal").tempdir().unwrap();
        let mut wal = Wal::open(dir.path()).unwrap();

        let entry: &[u8] = &[42u8; 4096];
        for _ in 1..10 {
            wal.append(&entry).unwrap();
        }
    }

    #[test]
    fn test_truncate() {
        init_logger();
        let dir = Builder::new().prefix("wal").tempdir().unwrap();
        // 2 entries should fit in each segment
        let mut wal = Wal::with_options(
            dir.path(),
            &WalOptions {
                segment_capacity: 4096,
                segment_queue_len: 3,
                retain_closed: NonZeroUsize::new(1).unwrap(),
            },
        )
        .unwrap();

        let entry: [u8; 2000] = [42u8; 2000];

        for truncate_index in 0..10 {
            assert!(wal.entry(0).is_none());
            for i in 0..10 {
                assert_eq!(i, wal.append(&&entry[..]).unwrap());
            }

            wal.truncate(truncate_index).unwrap();

            assert!(wal.entry(truncate_index).is_none());

            if truncate_index > 0 {
                assert!(wal.entry(truncate_index - 1).is_some());
            }
            wal.truncate(0).unwrap();
        }
    }

    fn run_test_with_retain_closed(retain_closed: usize) {
        init_logger();
        let num_entries = 10;
        let dir = Builder::new().prefix("wal").tempdir().unwrap();
        let entry: [u8; 2000] = [42u8; 2000];
        let mut wal = Wal::with_options(
            dir.path(),
            &WalOptions {
                segment_capacity: 4096,
                segment_queue_len: 3,
                retain_closed: NonZeroUsize::new(retain_closed).unwrap(),
            },
        )
        .unwrap();

        let entries_per_segment = 2; // Based on segment_capacity / entry_size

        for truncate_index in 0..num_entries {
            assert!(wal.entry(0).is_none());
            for i in 0..num_entries {
                assert_eq!(i, wal.append(&&entry[..]).unwrap());
            } // for num_entries=10 => 4 closed segments + 1 open segment (each having 2 entries)

            let initial_closed_segments = wal.closed_segments.len();

            // Do the prefix truncation
            wal.prefix_truncate(truncate_index).unwrap();

            // Generalized logic
            let segments_that_can_be_truncated = truncate_index / entries_per_segment;
            let expected_closed_segments = (initial_closed_segments
                - segments_that_can_be_truncated as usize)
                .max(retain_closed);
            let expected_trimmed_until =
                (initial_closed_segments - expected_closed_segments) as u64 * entries_per_segment;

            assert!(wal.entry(truncate_index).is_some()); // truncate_index should be intact

            for i in 0..expected_trimmed_until {
                // before should be trimmed
                assert!(wal.entry(i).is_none());
            }

            for i in expected_trimmed_until..num_entries {
                // after should be intact
                assert!(wal.entry(i).is_some());
            }

            assert_eq!(wal.closed_segments.len(), expected_closed_segments);
            wal.truncate(0).unwrap(); // Clean up for the next test case
        }
    }

    #[test]
    fn test_prefix_truncate_parametric() {
        run_test_with_retain_closed(1);
        run_test_with_retain_closed(2);
        run_test_with_retain_closed(3);
    }

    #[test]
    fn test_truncate_flush() {
        init_logger();
        let dir = Builder::new().prefix("wal").tempdir().unwrap();
        // 2 entries should fit in each segment
        let mut wal = Wal::with_options(
            dir.path(),
            &WalOptions {
                segment_capacity: 4096,
                segment_queue_len: 3,
                retain_closed: NonZeroUsize::new(1).unwrap(),
            },
        )
        .unwrap();

        let entry: [u8; 2000] = [42u8; 2000];
        // wal is empty
        assert!(wal.entry(0).is_none());

        // add 10 entries
        for i in 0..10 {
            assert_eq!(i, wal.append(&&entry[..]).unwrap());
        }

        // 4 closed segments
        assert_eq!(wal.num_entries(), 10);
        assert_eq!(wal.first_index(), 0);
        assert_eq!(wal.last_index(), 9);
        assert_eq!(wal.closed_segments.len(), 4); // 4 x 2 entries
        assert_eq!(wal.closed_segments[0].segment.len(), 2);
        assert_eq!(wal.closed_segments[1].segment.len(), 2);
        assert_eq!(wal.closed_segments[2].segment.len(), 2);
        assert_eq!(wal.closed_segments[3].segment.len(), 2);
        assert_eq!(wal.open_segment.segment.len(), 2); // 1 x 2 entries

        // first flush to set `flush_offset
        wal.flush_open_segment().unwrap();

        // content unchanged after flushing
        assert_eq!(wal.num_entries(), 10);
        assert_eq!(wal.first_index(), 0);
        assert_eq!(wal.last_index(), 9);
        assert_eq!(wal.closed_segments.len(), 4); // 4 x 2 entries
        assert_eq!(wal.closed_segments[0].segment.len(), 2);
        assert_eq!(wal.closed_segments[1].segment.len(), 2);
        assert_eq!(wal.closed_segments[2].segment.len(), 2);
        assert_eq!(wal.closed_segments[3].segment.len(), 2);
        assert_eq!(wal.open_segment.segment.len(), 2); // 1 x 2 entries

        wal.truncate(9).unwrap();

        assert_eq!(wal.open_segment.segment.len(), 1); // 1 x 2 entries

        // truncate half of it
        wal.truncate(5).unwrap();

        // assert truncation
        for i in 5..10 {
            assert!(wal.entry(i).is_none());
        }

        // flush again with `flush_offset` > segment size
        wal.flush_open_segment().unwrap();

        assert_eq!(wal.num_entries(), 5); // 5 entries removed
        assert_eq!(wal.first_index(), 0);
        assert_eq!(wal.last_index(), 4);
        assert_eq!(wal.closed_segments.len(), 3); // (0, 1) + (2, 3) + (4, empty slot)
        assert_eq!(wal.closed_segments[0].segment.len(), 2);
        assert_eq!(wal.closed_segments[1].segment.len(), 2);
        assert_eq!(wal.closed_segments[2].segment.len(), 1);
        assert_eq!(wal.open_segment.segment.len(), 0); // empty open segment

        // add 5 more entries
        for i in 0..5 {
            assert_eq!(i + 5, wal.append(&&entry[..]).unwrap());
        }

        // 5 closed segments
        assert_eq!(wal.num_entries(), 10);
        assert_eq!(wal.first_index(), 0);
        assert_eq!(wal.last_index(), 9);
        assert_eq!(wal.closed_segments.len(), 5);
        assert_eq!(wal.closed_segments[0].segment.len(), 2); // 1,2
        assert_eq!(wal.closed_segments[1].segment.len(), 2); // 3
        assert_eq!(wal.closed_segments[2].segment.len(), 1); // 4 empty slot due to truncation
        assert_eq!(wal.closed_segments[3].segment.len(), 2); // 5, 6
        assert_eq!(wal.closed_segments[4].segment.len(), 2); // 7, 8
        assert_eq!(wal.open_segment.segment.len(), 1); // 9

        eprintln!("wal: {wal:?}");
        eprintln!("wal open: {:?}", wal.open_segment);
        eprintln!("wal closed: {:?}", wal.closed_segments);

        // test persistence
        drop(wal);
        let wal = Wal::open(dir.path()).unwrap();
        assert_eq!(wal.num_entries(), 10);
        assert_eq!(wal.first_index(), 0);
        assert_eq!(wal.last_index(), 9);
        assert_eq!(wal.closed_segments.len(), 5);
        assert_eq!(wal.closed_segments[0].segment.len(), 2);
        assert_eq!(wal.closed_segments[1].segment.len(), 2);
        assert_eq!(wal.closed_segments[2].segment.len(), 1); // previously half truncated
        assert_eq!(wal.closed_segments[3].segment.len(), 2);
        assert_eq!(wal.closed_segments[4].segment.len(), 2);
        assert_eq!(wal.open_segment.segment.len(), 1);
    }

    /// Tests that two Wal instances can not coexist for the same directory.
    #[test]
    fn test_exclusive_lock() {
        init_logger();
        let dir = Builder::new().prefix("wal").tempdir().unwrap();
        let wal = Wal::open(dir.path()).unwrap();
        assert_eq!(
            ErrorKind::WouldBlock,
            Wal::open(dir.path()).unwrap_err().kind()
        );
        drop(wal);
        assert!(Wal::open(dir.path()).is_ok());
    }

    #[test]
    fn test_record_id_preserving() {
        init_logger();
        let entry_count = 55;
        let dir = Builder::new().prefix("wal").tempdir().unwrap();
        let options = WalOptions {
            segment_capacity: 512,
            segment_queue_len: 3,
            retain_closed: NonZeroUsize::new(1).unwrap(),
        };

        let mut wal = Wal::with_options(dir.path(), &options).unwrap();
        // Fixed-size entries make the segment boundaries deterministic.
        let entries = vec![vec![0; 32]; entry_count];

        for entry in &entries {
            wal.append(entry).unwrap();
        }
        let closed_segments = wal.closed_segments.len();
        let start_index = wal.open_segment_start_index();

        wal.prefix_truncate(25).unwrap();
        let half_trunk_closed_segments = wal.closed_segments.len();
        let half_trunk_start_index = wal.open_segment_start_index();

        wal.prefix_truncate((entry_count - 2) as u64).unwrap();
        let full_trunk_closed_segments = wal.closed_segments.len();
        let full_trunk_start_index = wal.open_segment_start_index();

        assert!(closed_segments > half_trunk_closed_segments);
        assert!(half_trunk_closed_segments > full_trunk_closed_segments);

        assert_eq!(start_index, half_trunk_start_index);
        assert_eq!(start_index, full_trunk_start_index);
    }

    #[test]
    fn test_offset_after_open() {
        init_logger();
        let entry_count = 55;
        let dir = Builder::new().prefix("wal").tempdir().unwrap();
        let options = WalOptions {
            segment_capacity: 512,
            segment_queue_len: 3,
            retain_closed: NonZeroUsize::new(1).unwrap(),
        };
        let start_index;
        {
            let mut wal = Wal::with_options(dir.path(), &options).unwrap();
            let entries = EntryGenerator::new().take(entry_count).collect::<Vec<_>>();

            for entry in &entries {
                wal.append(entry).unwrap();
            }
            start_index = wal.open_segment_start_index();
            wal.prefix_truncate(25).unwrap();
            assert_eq!(start_index, wal.open_segment_start_index());
        }
        {
            let wal2 = Wal::with_options(dir.path(), &options).unwrap();
            assert_eq!(start_index, wal2.open_segment_start_index());
        }
    }

    #[test]
    fn test_truncate_open_segment_flush() {
        init_logger();
        let dir = Builder::new().prefix("wal-trunc-open").tempdir().unwrap();
        let opts = WalOptions {
            segment_capacity: 512,
            segment_queue_len: 1,
            retain_closed: NonZeroUsize::new(1).unwrap(),
        };
        let mut wal = Wal::with_options(dir.path(), &opts).unwrap();
        for i in 0..4u64 {
            assert_eq!(i, wal.append(&vec![i as u8; 32]).unwrap());
        }
        wal.flush_open_segment().unwrap();
        let old_size = wal.open_segment.segment.size();

        // Truncate + shorter append before flushing keeps `old_size` pending.
        wal.truncate(1).unwrap();
        let replacement = vec![99u8; 8];
        assert_eq!(wal.append(&replacement).unwrap(), 1);
        assert!(wal.open_segment.segment.size() < old_size);
        assert_eq!(
            wal.open_segment.segment.pending_flush_range().unwrap().1,
            old_size
        );
        wal.flush_open_segment().unwrap();
        assert_eq!(wal.open_segment.segment.pending_flush_range(), None);
        drop(wal);

        let reopened = Wal::with_options(dir.path(), &opts).unwrap();
        assert_eq!(reopened.num_entries(), 2);
        assert_eq!(&*reopened.entry(1).unwrap(), replacement.as_slice());
    }

    #[test]
    fn test_truncate_across_closed_segments() {
        init_logger();
        let dir = Builder::new().prefix("wal-trunc-closed").tempdir().unwrap();
        let opts = WalOptions {
            segment_capacity: 128,
            segment_queue_len: 1,
            retain_closed: NonZeroUsize::new(1).unwrap(),
        };
        let entry = vec![42u8; 32];
        let mut wal = Wal::with_options(dir.path(), &opts).unwrap();
        for i in 0..10u64 {
            assert_eq!(i, wal.append(&entry).unwrap());
        }
        wal.flush_open_segment().unwrap();

        // Force unlink failure on `closed-4` to verify newest-first removal before shortening `closed-0`.
        #[cfg(not(target_os = "windows"))]
        {
            fs::rename(dir.path().join("closed-4"), dir.path().join("closed-4.bak")).unwrap();
            assert!(wal.truncate(1).is_err());
            assert!(!dir.path().join("closed-6").exists());
            assert!(dir.path().join("closed-2").exists());
            assert_eq!(wal.closed_segments[0].segment.len(), 2);
            fs::rename(dir.path().join("closed-4.bak"), dir.path().join("closed-4")).unwrap();
        }

        wal.truncate(1).unwrap();
        assert_eq!(wal.closed_segments.len(), 1);
        assert_eq!(wal.closed_segments[0].segment.len(), 1);
        assert_eq!(wal.open_segment.segment.pending_flush_range(), None);
        assert_eq!(wal.closed_segments[0].segment.pending_flush_range(), None);

        // Retry pending barrier even on `from >= open_start_index`.
        #[cfg(not(target_os = "windows"))]
        {
            wal.dir_sync_pending = true;
            wal.truncate(1).unwrap();
            assert!(!wal.dir_sync_pending);
        }

        let replacement = vec![99u8; 32];
        for expected in 1..4u64 {
            assert_eq!(expected, wal.append(&replacement).unwrap());
        }
        wal.flush_open_segment().unwrap();
        wal.join_pending_flush().unwrap();
        drop(wal);

        let mut reopened = Wal::with_options(dir.path(), &opts).unwrap();
        assert_eq!(reopened.num_entries(), 4);
        assert_eq!(&*reopened.entry(3).unwrap(), replacement.as_slice());

        reopened.truncate(0).unwrap();
        assert_eq!(reopened.num_entries(), 0);
        assert!(!dir.path().join("closed-0").exists());
    }

    #[test]
    fn test_retire_open_segment_preserves_entries_on_flush_error() {
        init_logger();
        let dir = Builder::new().prefix("wal-retire-err").tempdir().unwrap();
        let opts = WalOptions {
            segment_capacity: 128,
            segment_queue_len: 1,
            retain_closed: NonZeroUsize::new(1).unwrap(),
        };
        let mut wal = Wal::with_options(dir.path(), &opts).unwrap();

        // Populate `closed-0` with [0, 1] and leave [2] in `open_segment`.
        let small = vec![11u8; 32];
        assert_eq!(wal.append(&small).unwrap(), 0);
        assert_eq!(wal.append(&small).unwrap(), 1);
        let committed = vec![22u8; 32];
        assert_eq!(wal.append(&committed).unwrap(), 2);
        wal.join_pending_flush().unwrap();

        // Inject a failed deferred flush handle for `closed-0` and trigger rotation.
        wal.flush = Some(super::PendingFlush {
            start_index: 0,
            flush_offset: 0,
            handle: std::thread::spawn(|| Err(std::io::Error::other("injected flush failure"))),
        });
        let large = vec![33u8; 80];
        assert!(wal.append(&large).is_err());

        // The populated `open_segment` must be preserved and the failed flush range kept retryable.
        assert_eq!(wal.num_entries(), 3);
        assert_eq!(&*wal.entry(2).unwrap(), committed.as_slice());
        assert_eq!(
            wal.closed_segments[0].segment.pending_flush_range(),
            Some((0, wal.closed_segments[0].segment.size()))
        );

        // A subsequent append retries the pending flush on `closed-0` and must not reuse index 2.
        assert_eq!(wal.append(&large).unwrap(), 3);
        assert_eq!(wal.closed_segments[0].segment.pending_flush_range(), None);
        wal.flush_open_segment().unwrap();
        wal.join_pending_flush().unwrap();
        drop(wal);

        let reopened = Wal::with_options(dir.path(), &opts).unwrap();
        assert_eq!(reopened.num_entries(), 4);
        assert_eq!(&*reopened.entry(2).unwrap(), committed.as_slice());
        assert_eq!(&*reopened.entry(3).unwrap(), large.as_slice());
    }

    #[test]
    fn test_retire_open_segment_flushes_pending_truncate_synchronously() {
        init_logger();
        let dir = Builder::new().prefix("wal-retire-trunc").tempdir().unwrap();
        let opts = WalOptions {
            segment_capacity: 128,
            segment_queue_len: 1,
            retain_closed: NonZeroUsize::new(1).unwrap(),
        };
        let mut wal = Wal::with_options(dir.path(), &opts).unwrap();

        let first = vec![10u8; 32];
        let second = vec![20u8; 32];
        assert_eq!(wal.append(&first).unwrap(), 0);
        assert_eq!(wal.append(&second).unwrap(), 1);
        wal.flush_open_segment().unwrap();

        wal.truncate(1).unwrap();
        assert!(wal.open_segment.segment.has_pending_truncate_flush());

        // Rotating the truncated open segment must flush its zeroed tail synchronously
        // without deferring through `self.flush`.
        let large = vec![30u8; 80];
        assert_eq!(wal.append(&large).unwrap(), 1);
        assert!(wal.flush.is_none());
        assert_eq!(wal.closed_segments.len(), 1);
        assert_eq!(wal.closed_segments[0].segment.pending_flush_range(), None);

        wal.flush_open_segment().unwrap();
        drop(wal);

        let reopened = Wal::with_options(dir.path(), &opts).unwrap();
        assert_eq!(reopened.num_entries(), 2);
        assert_eq!(&*reopened.entry(0).unwrap(), first.as_slice());
        assert_eq!(&*reopened.entry(1).unwrap(), large.as_slice());
    }

    #[cfg(not(target_os = "windows"))]
    #[test]
    fn test_retire_open_segment_rename_failure_preserves_creator_ids() {
        init_logger();
        let dir = Builder::new().prefix("wal-retire-id").tempdir().unwrap();
        let opts = WalOptions {
            segment_capacity: 128,
            segment_queue_len: 1,
            retain_closed: NonZeroUsize::new(1).unwrap(),
        };
        let mut wal = Wal::with_options(dir.path(), &opts).unwrap();

        let entry = vec![41u8; 32];
        assert_eq!(wal.append(&entry).unwrap(), 0);
        assert_eq!(wal.append(&entry).unwrap(), 1);

        // Blocking `closed-0` with a directory makes `rename("open-*", "closed-0")` fail.
        let blocker = dir.path().join("closed-0");
        fs::create_dir(&blocker).unwrap();

        // Failing rotation twice must return the prepared replacement segment to the creator
        // instead of stranding lower-ID empty `open-*` files that break reopen's debug_assert.
        assert!(wal.append(&entry).is_err());
        assert!(wal.append(&entry).is_err());
        assert_eq!(wal.num_entries(), 2);
        assert_eq!(&*wal.entry(0).unwrap(), entry.as_slice());
        assert_eq!(&*wal.entry(1).unwrap(), entry.as_slice());

        fs::remove_dir(&blocker).unwrap();

        assert_eq!(wal.append(&entry).unwrap(), 2);
        wal.flush_open_segment().unwrap();
        wal.join_pending_flush().unwrap();
        drop(wal);

        let reopened = Wal::with_options(dir.path(), &opts).unwrap();
        assert_eq!(reopened.num_entries(), 3);
        assert_eq!(&*reopened.entry(2).unwrap(), entry.as_slice());
    }

    #[cfg(not(target_os = "windows"))]
    #[test]
    fn test_retire_open_segment_empty_sentinel_rename_failure() {
        init_logger();
        let dir = Builder::new()
            .prefix("wal-retire-sentinel")
            .tempdir()
            .unwrap();
        let opts = WalOptions {
            segment_capacity: 128,
            segment_queue_len: 1,
            retain_closed: NonZeroUsize::new(1).unwrap(),
        };

        Wal::generate_empty_wal_starting_at_index(dir.path(), &opts, 10).unwrap();
        let mut wal = Wal::with_options(dir.path(), &opts).unwrap();
        assert_eq!(wal.first_index(), 11);

        let entry_a = vec![51u8; 32];
        let entry_b = vec![52u8; 32];
        let entry_c = vec![53u8; 32];
        assert_eq!(wal.append(&entry_a).unwrap(), 11);
        assert_eq!(wal.append(&entry_b).unwrap(), 12);

        // Temporarily move the open segment file away so `rename(..., "closed-11")` fails.
        let open_path = wal.open_segment.segment.path().to_path_buf();
        let backup_path = open_path.with_extension("bak");
        fs::rename(&open_path, &backup_path).unwrap();

        assert!(wal.append(&entry_c).is_err());
        assert_eq!(wal.first_index(), 11);
        assert_eq!(wal.open_segment_start_index(), 11);
        assert_eq!(wal.num_entries(), 2);
        assert_eq!(&*wal.entry(11).unwrap(), entry_a.as_slice());
        assert_eq!(&*wal.entry(12).unwrap(), entry_b.as_slice());
        assert!(dir.path().join("closed-11").exists());

        fs::rename(&backup_path, &open_path).unwrap();

        assert_eq!(wal.append(&entry_c).unwrap(), 13);
        wal.flush_open_segment().unwrap();
        wal.join_pending_flush().unwrap();
        drop(wal);

        let reopened = Wal::with_options(dir.path(), &opts).unwrap();
        assert_eq!(reopened.first_index(), 11);
        assert_eq!(reopened.num_entries(), 3);
        assert_eq!(&*reopened.entry(11).unwrap(), entry_a.as_slice());
        assert_eq!(&*reopened.entry(12).unwrap(), entry_b.as_slice());
        assert_eq!(&*reopened.entry(13).unwrap(), entry_c.as_slice());
    }

    #[cfg(target_os = "windows")]
    #[test]
    fn test_truncate_retries_failed_closed_segment_delete_windows() {
        use fs_err::os::windows::fs::OpenOptionsExt as _;

        fn hold_without_delete(path: &std::path::Path) -> fs::File {
            const FILE_SHARE_READ: u32 = 0x1;
            const FILE_SHARE_WRITE: u32 = 0x2;
            fs::OpenOptions::new()
                .read(true)
                .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
                .open(path)
                .unwrap()
        }

        init_logger();
        let dir = Builder::new()
            .prefix("wal-trunc-win-del")
            .tempdir()
            .unwrap();
        let opts = WalOptions {
            segment_capacity: 128,
            segment_queue_len: 1,
            retain_closed: NonZeroUsize::new(1).unwrap(),
        };
        let entry = vec![42u8; 32];
        let mut wal = Wal::with_options(dir.path(), &opts).unwrap();
        for i in 0..6u64 {
            assert_eq!(i, wal.append(&entry).unwrap());
        }
        wal.flush_open_segment().unwrap();

        // Hold `closed-2` without FILE_SHARE_DELETE so `remove_file` fails after unmapping.
        let closed_2 = dir.path().join("closed-2");
        assert!(closed_2.exists());
        let held = hold_without_delete(&closed_2);

        assert!(wal.truncate(2).is_err());
        assert!(closed_2.exists());

        // Subsequent truncate/append/flush must keep failing until `closed-2` is deleted.
        assert!(wal.truncate(2).is_err());
        assert!(wal.append(&entry).is_err());
        assert!(wal.flush_open_segment().is_err());
        assert!(wal.flush_open_segment_async().join().unwrap().is_err());

        drop(held);

        wal.truncate(2).unwrap();
        assert!(!closed_2.exists());
        drop(wal);

        let reopened = Wal::with_options(dir.path(), &opts).unwrap();
        assert_eq!(reopened.num_entries(), 2);
        assert!(reopened.entry(2).is_none());
    }
}
