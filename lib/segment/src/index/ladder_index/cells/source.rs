use std::borrow::Cow;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread;

use common::ambient;
use common::generic_consts::{Random, Sequential};
use common::reason::reason;
use common::universal_io::{ReadRange, UniversalRead};
use parking_lot::Mutex;

use super::super::env::CellTableKnobs;
use super::codes::code_bytes;
use crate::common::operation_error::{OperationError, OperationResult};

/// Bytes of one read.
const MOST_READ: usize = 1 << 20;

/// A search that needs a larger share of the codes than this reads all of them.
const MOST_IN_PARTS: f64 = 2.0 / 3.0;

/// Where the codes of the cells are.
#[derive(Debug)]
pub enum CodeSource<S> {
    InRam(Vec<u8>),
    /// In the file until a search needs them.
    Stored(Arc<StoredCodes<S>>),
}

/// The codes in the file of the table.
#[derive(Debug)]
pub struct StoredCodes<S> {
    file: S,
    /// Their place in the file.
    place: Range<usize>,
    code_bytes: usize,
    /// See [`CellTableKnobs`].
    gap_bytes: usize,
    leaves_at_once: usize,
    /// All of them, once somebody has read them.
    whole: OnceLock<Vec<u8>>,
    /// Held while all of them are read.
    reading: Mutex<()>,
    /// A search needed codes.
    needed: AtomicBool,
    /// The rest is being read in the background, or was.
    rest_started: AtomicBool,
}

/// The codes as one search sees them.
pub(super) struct SearchCodes<'a, S> {
    code_bytes: usize,
    held: Held<'a, S>,
}

enum Held<'a, S> {
    Whole(&'a [u8]),
    Parts {
        stored: &'a StoredCodes<S>,
        /// The parts of every read, each ascending.
        reads: Vec<Vec<Part<'a>>>,
        /// Bytes of all of them.
        bytes: usize,
    },
}

/// The codes of consecutive cells.
struct Part<'a> {
    first_cell: usize,
    codes: Cow<'a, [u8]>,
}

impl<S: UniversalRead> CodeSource<S> {
    /// The codes at `place` in `file`, of cells coded along `dirs` directions.
    pub(super) fn stored(
        file: S,
        place: Range<usize>,
        dirs: usize,
        knobs: &CellTableKnobs,
    ) -> Self {
        let CellTableKnobs {
            at_open_bytes: _,
            gap_bytes,
            leaves_at_once,
            rest: _,
        } = *knobs;
        Self::Stored(Arc::new(StoredCodes {
            file,
            place,
            code_bytes: code_bytes(dirs),
            gap_bytes,
            leaves_at_once,
            whole: OnceLock::new(),
            reading: Mutex::new(()),
            needed: AtomicBool::new(false),
            rest_started: AtomicBool::new(false),
        }))
    }

    /// The codes for a search, those of cells coded along `dirs` directions.
    pub(super) fn for_search(&self, dirs: usize) -> SearchCodes<'_, S> {
        let held = match self {
            Self::InRam(codes) => Held::Whole(codes),
            Self::Stored(stored) => match stored.whole.get() {
                Some(codes) => Held::Whole(codes),
                None => {
                    stored.needed.store(true, Ordering::Relaxed);
                    Held::Parts {
                        stored,
                        reads: Vec::new(),
                        bytes: 0,
                    }
                }
            },
        };
        SearchCodes {
            code_bytes: code_bytes(dirs),
            held,
        }
    }

    /// Heap bytes.
    pub(super) fn ram_bytes(&self) -> usize {
        match self {
            Self::InRam(codes) => codes.len(),
            Self::Stored(stored) => stored.whole.get().map_or(0, Vec::len),
        }
    }

    /// Reads all codes in the background, if a search has needed some and nobody has done it. The
    /// searches after that find them in RAM.
    pub fn read_rest(&self)
    where
        S: 'static,
    {
        let Self::Stored(stored) = self else {
            return;
        };
        if !stored.needed.load(Ordering::Relaxed)
            || stored.whole.get().is_some()
            || stored.rest_started.swap(true, Ordering::Relaxed)
        {
            return;
        }
        let stored = Arc::clone(stored);
        let started = thread::Builder::new()
            .name("ladder-cells".to_owned())
            .spawn(move || {
                let _scope = ambient::unmeasured_guard(reason("read for the searches to come"));
                // Nobody else has it once the index is closed
                let is_open = || Arc::strong_count(&stored) > 1;
                if let Err(err) = stored.read_whole(&[], is_open)
                    && is_open()
                {
                    log::warn!("searches go on reading the codes of the cells in parts: {err}");
                }
            });
        if let Err(err) = started {
            log::warn!("no thread to read the codes of the cells: {err}");
        }
    }
}

impl<S: UniversalRead> StoredCodes<S> {
    /// All codes, read once, see [`Self::read_missing`].
    fn read_whole(
        &self,
        reads: &[Vec<Part<'_>>],
        wanted: impl Fn() -> bool,
    ) -> OperationResult<&[u8]> {
        if let Some(codes) = self.whole.get() {
            return Ok(codes);
        }
        let _reading = self.reading.lock();
        if let Some(codes) = self.whole.get() {
            return Ok(codes);
        }
        let codes = self.read_missing(reads, wanted)?;
        Ok(self.whole.get_or_init(|| codes))
    }

    /// The parts that `reads` hold, and all codes around them from the file. Fails when they are no
    /// longer `wanted`.
    fn read_missing(
        &self,
        reads: &[Vec<Part<'_>>],
        wanted: impl Fn() -> bool,
    ) -> OperationResult<Vec<u8>> {
        let mut codes = vec![0u8; self.place.len()];
        let mut parts: Vec<&Part<'_>> = reads.iter().flatten().collect();
        parts.sort_unstable_by_key(|part| part.first_cell);
        let mut missing: Vec<Range<usize>> = Vec::with_capacity(parts.len() + 1);
        let mut next = 0;
        for Part {
            first_cell,
            codes: known,
        } in parts
        {
            codes[first_cell * self.code_bytes..][..known.len()].copy_from_slice(known);
            if next < *first_cell {
                missing.push(next..*first_cell);
            }
            next = next.max(first_cell + known.len() / self.code_bytes);
        }
        let cells = codes.len() / self.code_bytes;
        if next < cells {
            missing.push(next..cells);
        }
        let most = (MOST_READ / self.code_bytes).max(1);
        let reads = runs(missing.into_iter(), self.code_bytes, self.gap_bytes)
            .into_iter()
            .flat_map(|run| {
                let end = run.end;
                run.step_by(most)
                    .map(move |first| first..(first + most).min(end))
            })
            .map(|cells| (cells.start * self.code_bytes, self.range_of(&cells)));
        self.file
            .read_batch::<Sequential, u8, usize, OperationError>(
                reads,
                Sequential,
                |start, bytes| {
                    if !wanted() {
                        return Err(OperationError::cancelled("the ladder index is closed"));
                    }
                    codes[start..start + bytes.len()].copy_from_slice(bytes);
                    Ok(())
                },
            )?;
        Ok(codes)
    }

    /// The codes of `cells` as a range of the file.
    fn range_of(&self, cells: &Range<usize>) -> ReadRange {
        ReadRange::new(
            (self.place.start + cells.start * self.code_bytes) as u64,
            (cells.len() * self.code_bytes) as u64,
        )
    }
}

impl<S: UniversalRead> SearchCodes<'_, S> {
    /// How many of the best leaves to read the codes of for a look at `next` of all `leaves`. The
    /// looks after it are at twice as many each.
    pub fn leaves_to_read(&self, next: usize, leaves: usize) -> usize {
        match &self.held {
            Held::Whole(_) => leaves,
            Held::Parts {
                stored,
                reads: _,
                bytes: _,
            } => {
                let mut ahead = next.max(1);
                while ahead < stored.leaves_at_once {
                    ahead *= 2;
                }
                ahead.min(leaves)
            }
        }
    }

    /// Reads the codes of `cells`, ascending ranges, in one round. Nothing to do when all of them are
    /// in RAM.
    pub fn read(&mut self, cells: impl Iterator<Item = Range<usize>>) -> OperationResult<()> {
        let Held::Parts {
            stored,
            reads,
            bytes: bytes_read,
        } = &mut self.held
        else {
            return Ok(());
        };
        let stored = *stored;
        let runs = runs(cells, stored.code_bytes, stored.gap_bytes);
        let bytes: usize = runs.iter().map(Range::len).sum::<usize>() * stored.code_bytes;
        *bytes_read += bytes;
        if *bytes_read as f64 > MOST_IN_PARTS * stored.place.len() as f64 {
            self.held = Held::Whole(stored.read_whole(reads, || true)?);
            return Ok(());
        }
        let ranges = runs
            .iter()
            .map(|cells| (cells.start, stored.range_of(cells)));
        let mut parts = stored
            .file
            .read_iter::<Random, u8, usize>(ranges, Random)?
            .map(|part| {
                let (first_cell, codes) = part?;
                Ok(Part { first_cell, codes })
            })
            .collect::<OperationResult<Vec<_>>>()?;
        parts.sort_unstable_by_key(|part| part.first_cell);
        reads.push(parts);
        Ok(())
    }

    /// The codes of `cells`, which were among those of one range given to [`Self::read`].
    #[inline]
    pub fn of(&self, cells: Range<usize>) -> OperationResult<&[u8]> {
        let bytes = cells.start * self.code_bytes..cells.end * self.code_bytes;
        let codes = match &self.held {
            Held::Whole(codes) => codes.get(bytes),
            // The last read is the one a search looks at
            Held::Parts {
                stored: _,
                reads,
                bytes: _,
            } => reads.iter().rev().find_map(|parts| {
                let after = parts.partition_point(|part| part.first_cell <= cells.start);
                let part = &parts[after.checked_sub(1)?];
                let skipped = part.first_cell * self.code_bytes;
                part.codes.get(bytes.start - skipped..bytes.end - skipped)
            }),
        };
        codes.ok_or_else(|| {
            OperationError::service_error("the codes of the cells of a leaf were not read")
        })
    }
}

/// Joins ascending ranges of cells of `code_bytes` bytes each when at most `gap_bytes` are between
/// them, into runs of about [`MOST_READ`] bytes at most. No range is split.
fn runs(
    cells: impl Iterator<Item = Range<usize>>,
    code_bytes: usize,
    gap_bytes: usize,
) -> Vec<Range<usize>> {
    let mut runs: Vec<Range<usize>> = Vec::new();
    for cells in cells {
        match runs.last_mut() {
            Some(last)
                if cells.start.saturating_sub(last.end) * code_bytes <= gap_bytes
                    && (cells.end - last.start) * code_bytes <= MOST_READ =>
            {
                last.end = last.end.max(cells.end);
            }
            Some(_) | None => runs.push(cells),
        }
    }
    runs
}

#[cfg(test)]
mod tests {
    use common::mmap::AdviceSetting;
    use common::universal_io::{MmapFile, MmapFs, OpenOptions, Populate, UniversalReadFs as _};

    use super::super::super::env::RestOfCodes;
    use super::*;

    const KNOBS: CellTableKnobs = CellTableKnobs {
        at_open_bytes: 0,
        gap_bytes: 4096,
        leaves_at_once: 4096,
        rest: RestOfCodes::InBackground,
    };
    const DIRS: usize = 256;
    const CODE: usize = 64;
    const CELLS: usize = 100_000;
    /// Bytes of the file before the codes.
    const HEAD: usize = 77;

    fn codes() -> Vec<u8> {
        (0..CELLS)
            .flat_map(|cell| [(cell % 251) as u8; CODE])
            .collect()
    }

    fn stored(dir: &std::path::Path) -> CodeSource<MmapFile> {
        let path = dir.join("codes");
        fs_err::write(&path, [vec![9; HEAD], codes(), vec![9; 5]].concat()).unwrap();
        let options = OpenOptions {
            writeable: false,
            need_sequential: false,
            populate: Populate::No,
            advice: AdviceSetting::Global,
        };
        let file = MmapFs.open(&path, options, ()).unwrap();
        CodeSource::stored(file, HEAD..HEAD + CELLS * CODE, DIRS, &KNOBS)
    }

    #[test]
    fn close_ranges_are_joined() {
        let close = KNOBS.gap_bytes / CODE;
        let most = MOST_READ / CODE;
        let joined = |cells: &[(usize, usize)]| -> Vec<(usize, usize)> {
            let cells = cells.iter().map(|&(start, end)| start..end);
            let runs = runs(cells, CODE, KNOBS.gap_bytes).into_iter();
            runs.map(|run| (run.start, run.end)).collect()
        };
        assert_eq!(joined(&[]), []);
        let near = (5 + close, 9 + close);
        assert_eq!(joined(&[(3, 5), near]), [(3, near.1)]);
        let far = (6 + close, 9 + close);
        assert_eq!(joined(&[(3, 5), far]), [(3, 5), far]);
        // A run ends before it gets too long, between two ranges
        assert_eq!(
            joined(&[(0, most - 1), (most - 1, most), (most, most + 4)]),
            [(0, most), (most, most + 4)]
        );
        assert_eq!(joined(&[(0, 2 * most)]), [(0, 2 * most)]);
    }

    #[test]
    fn parts_hold_what_the_whole_does() {
        let _scope = ambient::unmeasured_guard(reason("a test"));
        let dir = tempfile::tempdir().unwrap();
        let source = stored(dir.path());
        let codes = codes();
        let looks: [Vec<Range<usize>>; 3] = [
            vec![5_000..5_012, 5_100..5_109, 40_000..40_010],
            // Around those of the first look
            vec![4_990..5_000, 5_012..5_100, 5_109..5_110, 99_990..CELLS],
            vec![0..1, 60_000..60_000],
        ];
        let mut search = source.for_search(DIRS);
        assert!(search.of(5_000..5_012).is_err());
        for read in 1..=looks.len() {
            search.read(looks[read - 1].iter().cloned()).unwrap();
            for cells in looks[..read].iter().flatten().filter(|c| !c.is_empty()) {
                let expected = &codes[cells.start * CODE..cells.end * CODE];
                assert_eq!(search.of(cells.clone()).unwrap(), expected);
            }
        }
        assert!(search.of(20_000..20_010).is_err());
        assert!(search.of(99_990..CELLS + 1).is_err());
        assert!(matches!(search.held, Held::Parts { .. }));
        assert_eq!(source.ram_bytes(), 0);

        // Most of the table: all of it is read, and is there for the next search
        search
            .read([0..CELLS / 2, CELLS / 2..CELLS].into_iter())
            .unwrap();
        assert!(matches!(search.held, Held::Whole(whole) if whole == codes));
        assert_eq!(source.ram_bytes(), codes.len());
        let search = source.for_search(DIRS);
        assert_eq!(search.leaves_to_read(1, 9_000), 9_000);
        assert_eq!(search.of(20_000..20_010).unwrap().len(), 10 * CODE);
    }

    #[test]
    fn looks_are_read_ahead() {
        let dir = tempfile::tempdir().unwrap();
        let source = stored(dir.path());
        let search = source.for_search(DIRS);
        // The end of a later look, so that no look needs two reads
        assert_eq!(search.leaves_to_read(256, 1 << 20), 4096);
        assert_eq!(search.leaves_to_read(1536, 1 << 20), 6144);
        assert_eq!(search.leaves_to_read(8192, 1 << 20), 8192);
        assert_eq!(search.leaves_to_read(256, 3000), 3000);
    }

    #[test]
    fn the_rest_is_read_after_a_search() {
        let dir = tempfile::tempdir().unwrap();
        let source = stored(dir.path());
        // No search needed codes
        source.read_rest();
        let CodeSource::Stored(codes) = &source else {
            unreachable!()
        };
        assert!(!codes.rest_started.load(Ordering::Relaxed));
        source.for_search(DIRS);
        source.read_rest();
        let started = std::time::Instant::now();
        while source.ram_bytes() == 0 {
            assert!(started.elapsed().as_secs() < 60, "not read");
            thread::yield_now();
        }
        assert_eq!(codes.whole.get(), Some(&self::codes()));
    }
}
