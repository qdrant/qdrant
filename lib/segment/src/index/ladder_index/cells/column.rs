//! Columns of files: items of one size, which the searches read as far as they need them.

use std::borrow::Cow;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread;

use common::ambient;
use common::generic_consts::{Random, Sequential};
use common::reason::reason;
use common::universal_io::{ReadPipeline as _, ReadRange, UniversalRead};
use parking_lot::Mutex;

use super::super::env::CellTableKnobs;
use crate::common::operation_error::{OperationError, OperationResult};

/// Bytes of one read.
const MOST_READ: usize = 1 << 20;

/// A search that needs a larger share of a column than this reads all of it.
const MOST_IN_PARTS: f64 = 2.0 / 3.0;

/// Items of `item_bytes` bytes each, all of them in RAM or in a file.
#[derive(Debug)]
pub struct Column<S> {
    item_bytes: usize,
    items: Items<S>,
}

#[derive(Debug)]
enum Items<S> {
    InRam(Vec<u8>),
    /// In the file until a search needs them.
    Stored(Arc<StoredItems<S>>),
}

/// The items in the file.
#[derive(Debug)]
struct StoredItems<S> {
    file: S,
    /// Their place in the file.
    place: Range<usize>,
    item_bytes: usize,
    /// See [`CellTableKnobs`].
    gap_bytes: usize,
    leaves_at_once: usize,
    /// All of them, once somebody has read them.
    whole: OnceLock<Vec<u8>>,
    /// Held while all of them are read.
    reading: Mutex<()>,
    /// The next searches are likely to need any of them.
    needed: AtomicBool,
    /// The rest is being read in the background, or was.
    rest_started: AtomicBool,
}

/// A column as one search sees it.
pub(super) struct SearchColumn<'a, S> {
    item_bytes: usize,
    held: Held<'a, S>,
}

enum Held<'a, S> {
    Whole(&'a [u8]),
    Parts {
        stored: &'a StoredItems<S>,
        /// The parts of every read, each ascending.
        reads: Vec<Vec<Part<'a>>>,
        /// Bytes of all of them.
        bytes: usize,
    },
}

/// Consecutive items.
struct Part<'a> {
    first: usize,
    items: Cow<'a, [u8]>,
}

impl<S: UniversalRead> Column<S> {
    pub(super) fn in_ram(items: Vec<u8>, item_bytes: usize) -> Self {
        Self {
            item_bytes,
            items: Items::InRam(items),
        }
    }

    /// The items at the bytes `place` of `file`.
    pub(in super::super) fn stored(
        file: S,
        place: Range<usize>,
        item_bytes: usize,
        knobs: &CellTableKnobs,
    ) -> Self {
        let CellTableKnobs {
            at_open_bytes: _,
            gap_bytes,
            leaves_at_once,
            rest: _,
        } = *knobs;
        Self {
            item_bytes,
            items: Items::Stored(Arc::new(StoredItems {
                file,
                place,
                item_bytes,
                gap_bytes,
                leaves_at_once,
                whole: OnceLock::new(),
                reading: Mutex::new(()),
                needed: AtomicBool::new(false),
                rest_started: AtomicBool::new(false),
            })),
        }
    }

    /// The items for a search.
    pub(super) fn for_search(&self) -> SearchColumn<'_, S> {
        let held = match &self.items {
            Items::InRam(items) => Held::Whole(items),
            Items::Stored(stored) => match stored.whole.get() {
                Some(items) => Held::Whole(items),
                None => Held::Parts {
                    stored,
                    reads: Vec::new(),
                    bytes: 0,
                },
            },
        };
        SearchColumn {
            item_bytes: self.item_bytes,
            held,
        }
    }

    /// The bytes of all items if they are in RAM.
    pub(in super::super) fn in_ram_now(&self) -> Option<&[u8]> {
        match &self.items {
            Items::InRam(items) => Some(items),
            Items::Stored(stored) => stored.whole.get().map(Vec::as_slice),
        }
    }

    /// The bytes of all items. The first call reads them and keeps them in RAM.
    pub(in super::super) fn whole(&self) -> OperationResult<&[u8]> {
        match &self.items {
            Items::InRam(items) => Ok(items),
            Items::Stored(stored) => stored.read_whole(&[], || true),
        }
    }

    /// Heap bytes.
    pub(in super::super) fn ram_bytes(&self) -> usize {
        self.in_ram_now().map_or(0, <[u8]>::len)
    }

    /// The next searches are likely to need any of the items, see [`Self::read_rest`].
    pub(in super::super) fn will_be_needed(&self) {
        match &self.items {
            Items::InRam(_) => {}
            Items::Stored(stored) => stored.needed.store(true, Ordering::Relaxed),
        }
    }

    /// Reads all items in the background, if they [will be needed](Self::will_be_needed) and nobody has
    /// done it. The searches after that find them in RAM.
    pub(in super::super) fn read_rest(&self)
    where
        S: 'static,
    {
        let Items::Stored(stored) = &self.items else {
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
            .name("ladder-rest".to_owned())
            .spawn(move || {
                let _scope = ambient::unmeasured_guard(reason("read for the searches to come"));
                // Nobody else has it once the index is closed
                let is_open = || Arc::strong_count(&stored) > 1;
                if let Err(err) = stored.read_whole(&[], is_open)
                    && is_open()
                {
                    log::warn!("searches go on reading a ladder index in parts: {err}");
                }
            });
        if let Err(err) = started {
            log::warn!("no thread to read the rest of a ladder index: {err}");
        }
    }
}

impl<S: UniversalRead> StoredItems<S> {
    /// All items, read once, see [`Self::read_missing`].
    fn read_whole(
        &self,
        reads: &[Vec<Part<'_>>],
        wanted: impl Fn() -> bool,
    ) -> OperationResult<&[u8]> {
        if let Some(items) = self.whole.get() {
            return Ok(items);
        }
        let _reading = self.reading.lock();
        if let Some(items) = self.whole.get() {
            return Ok(items);
        }
        let items = self.read_missing(reads, wanted)?;
        Ok(self.whole.get_or_init(|| items))
    }

    /// The parts that `reads` hold, and all items around them from the file. Fails when they are no
    /// longer `wanted`.
    fn read_missing(
        &self,
        reads: &[Vec<Part<'_>>],
        wanted: impl Fn() -> bool,
    ) -> OperationResult<Vec<u8>> {
        let mut items = vec![0u8; self.place.len()];
        let mut parts: Vec<&Part<'_>> = reads.iter().flatten().collect();
        parts.sort_unstable_by_key(|part| part.first);
        let mut missing: Vec<Range<usize>> = Vec::with_capacity(parts.len() + 1);
        let mut next = 0;
        for Part {
            first,
            items: known,
        } in parts
        {
            items[first * self.item_bytes..][..known.len()].copy_from_slice(known);
            if next < *first {
                missing.push(next..*first);
            }
            next = next.max(first + known.len() / self.item_bytes);
        }
        let count = items.len() / self.item_bytes;
        if next < count {
            missing.push(next..count);
        }
        let most = (MOST_READ / self.item_bytes).max(1);
        let reads = runs(missing.into_iter(), self.item_bytes, self.gap_bytes)
            .into_iter()
            .flat_map(|run| {
                let end = run.end;
                run.step_by(most)
                    .map(move |first| first..(first + most).min(end))
            })
            .map(|run| (run.start * self.item_bytes, self.range_of(&run)));
        self.file
            .read_batch::<Sequential, u8, usize, OperationError>(
                reads,
                Sequential,
                |start, bytes| {
                    if !wanted() {
                        return Err(OperationError::cancelled("the ladder index is closed"));
                    }
                    items[start..start + bytes.len()].copy_from_slice(bytes);
                    Ok(())
                },
            )?;
        Ok(items)
    }

    /// The items `run` as a range of the file.
    fn range_of(&self, run: &Range<usize>) -> ReadRange {
        ReadRange::new(
            (self.place.start + run.start * self.item_bytes) as u64,
            (run.len() * self.item_bytes) as u64,
        )
    }
}

impl<'a, S: UniversalRead> SearchColumn<'a, S> {
    /// How many of the best leaves to read the items of for a look at `next` of all `leaves`. The
    /// looks after it are at twice as many each. `None` when all items are in RAM.
    pub fn leaves_to_read(&self, next: usize, leaves: usize) -> Option<usize> {
        match &self.held {
            Held::Whole(_) => None,
            Held::Parts {
                stored,
                reads: _,
                bytes: _,
            } => {
                let mut ahead = next.max(1);
                while ahead < stored.leaves_at_once {
                    ahead *= 2;
                }
                Some(ahead.min(leaves))
            }
        }
    }

    /// What [`read_planned`] has to read for `items`, ascending ranges. `None` when all items are in RAM,
    /// which they are too once a search needs most of them.
    pub fn plan(
        &mut self,
        items: impl Iterator<Item = Range<usize>>,
    ) -> OperationResult<Option<PlannedRead<'_, 'a, S>>> {
        let Held::Parts {
            stored,
            reads,
            bytes: bytes_read,
        } = &mut self.held
        else {
            return Ok(None);
        };
        let stored = *stored;
        let runs = runs(items, stored.item_bytes, stored.gap_bytes);
        *bytes_read += runs.iter().map(Range::len).sum::<usize>() * stored.item_bytes;
        if *bytes_read as f64 > MOST_IN_PARTS * stored.place.len() as f64 {
            self.held = Held::Whole(stored.read_whole(reads, || true)?);
            return Ok(None);
        }
        Ok(Some(PlannedRead {
            column: self,
            stored,
            runs,
            parts: Vec::new(),
        }))
    }

    /// The bytes of `items`, which were among those of one range read.
    #[inline]
    pub fn of(&self, items: Range<usize>) -> OperationResult<&[u8]> {
        let bytes = items.start * self.item_bytes..items.end * self.item_bytes;
        let found = match &self.held {
            Held::Whole(whole) => whole.get(bytes),
            // The last read is the one a search looks at
            Held::Parts {
                stored: _,
                reads,
                bytes: _,
            } => reads.iter().rev().find_map(|parts| {
                let after = parts.partition_point(|part| part.first <= items.start);
                let part = &parts[after.checked_sub(1)?];
                let skipped = part.first * self.item_bytes;
                part.items.get(bytes.start - skipped..bytes.end - skipped)
            }),
        };
        found.ok_or_else(|| {
            OperationError::service_error("the items of a leaf of the ladder index were not read")
        })
    }
}

/// Items of a column that a search is about to read.
pub(super) struct PlannedRead<'c, 'a, S> {
    column: &'c mut SearchColumn<'a, S>,
    stored: &'a StoredItems<S>,
    runs: Vec<Range<usize>>,
    /// What has been read.
    parts: Vec<Part<'a>>,
}

/// Reads what is `planned`, of several columns, in one round.
pub(super) fn read_planned<'c, 'a: 'c, S: UniversalRead + 'a>(
    planned: impl IntoIterator<Item = Option<PlannedRead<'c, 'a, S>>>,
) -> OperationResult<()> {
    let mut planned: Vec<PlannedRead<'c, 'a, S>> = planned.into_iter().flatten().collect();
    if planned.is_empty() {
        return Ok(());
    }
    let ranges: Vec<_> = planned
        .iter()
        .enumerate()
        .flat_map(|(at, read)| {
            let stored = read.stored;
            let runs = read.runs.iter();
            runs.map(move |run| ((at, run.start), stored, stored.range_of(run)))
        })
        .collect();
    let mut ranges = ranges.into_iter();
    let mut pipeline = S::ReadPipeline::<'a, (usize, usize)>::new()?;
    loop {
        while pipeline.can_schedule()
            && let Some((tag, stored, range)) = ranges.next()
        {
            let bytes = range.into_byte_range::<u8>();
            pipeline.schedule::<Random>(tag, &stored.file, bytes, align_of::<u8>())?;
        }
        let Some(((at, first), items)) = pipeline.wait_bytemuck()? else {
            break;
        };
        planned[at].parts.push(Part { first, items });
    }
    for read in planned {
        let PlannedRead {
            column,
            stored: _,
            runs: _,
            mut parts,
        } = read;
        parts.sort_unstable_by_key(|part| part.first);
        match &mut column.held {
            Held::Whole(_) => {}
            Held::Parts {
                stored: _,
                reads,
                bytes: _,
            } => reads.push(parts),
        }
    }
    Ok(())
}

/// Joins ascending ranges of items of `item_bytes` bytes each when at most `gap_bytes` are between
/// them, into runs of about [`MOST_READ`] bytes at most. No range is split.
fn runs(
    items: impl Iterator<Item = Range<usize>>,
    item_bytes: usize,
    gap_bytes: usize,
) -> Vec<Range<usize>> {
    let mut runs: Vec<Range<usize>> = Vec::new();
    for items in items {
        match runs.last_mut() {
            Some(last)
                if items.start.saturating_sub(last.end) * item_bytes <= gap_bytes
                    && (items.end - last.start) * item_bytes <= MOST_READ =>
            {
                last.end = last.end.max(items.end);
            }
            Some(_) | None => runs.push(items),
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
    const CODE: usize = 64;
    const CELLS: usize = 100_000;
    /// Bytes of the file before the codes.
    const HEAD: usize = 77;

    fn codes() -> Vec<u8> {
        (0..CELLS)
            .flat_map(|cell| [(cell % 251) as u8; CODE])
            .collect()
    }

    fn stored(dir: &std::path::Path) -> Column<MmapFile> {
        let path = dir.join("codes");
        fs_err::write(&path, [vec![9; HEAD], codes(), vec![9; 5]].concat()).unwrap();
        let options = OpenOptions {
            writeable: false,
            need_sequential: false,
            populate: Populate::No,
            advice: AdviceSetting::Global,
        };
        let file = MmapFs.open(&path, options, ()).unwrap();
        Column::stored(file, HEAD..HEAD + CELLS * CODE, CODE, &KNOBS)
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
        let mut search = source.for_search();
        assert!(search.of(5_000..5_012).is_err());
        for read in 1..=looks.len() {
            let look = looks[read - 1].iter().cloned();
            read_planned([search.plan(look).unwrap()]).unwrap();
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
        let planned = search.plan([0..CELLS / 2, CELLS / 2..CELLS].into_iter());
        assert!(planned.unwrap().is_none());
        assert!(matches!(search.held, Held::Whole(whole) if whole == codes));
        assert_eq!(source.ram_bytes(), codes.len());
        let search = source.for_search();
        assert_eq!(search.leaves_to_read(1, 9_000), None);
        assert_eq!(search.of(20_000..20_010).unwrap().len(), 10 * CODE);
    }

    #[test]
    fn looks_are_read_ahead() {
        let dir = tempfile::tempdir().unwrap();
        let source = stored(dir.path());
        let search = source.for_search();
        // The end of a later look, so that no look needs two reads
        assert_eq!(search.leaves_to_read(256, 1 << 20), Some(4096));
        assert_eq!(search.leaves_to_read(1536, 1 << 20), Some(6144));
        assert_eq!(search.leaves_to_read(8192, 1 << 20), Some(8192));
        assert_eq!(search.leaves_to_read(256, 3000), Some(3000));
    }

    #[test]
    fn the_rest_is_read_after_a_search() {
        let dir = tempfile::tempdir().unwrap();
        let source = stored(dir.path());
        // No search needs codes
        source.read_rest();
        let Items::Stored(codes) = &source.items else {
            unreachable!()
        };
        assert!(!codes.rest_started.load(Ordering::Relaxed));
        source.will_be_needed();
        source.read_rest();
        let started = std::time::Instant::now();
        while source.ram_bytes() == 0 {
            assert!(started.elapsed().as_secs() < 60, "not read");
            thread::yield_now();
        }
        assert_eq!(source.in_ram_now(), Some(self::codes().as_slice()));
    }
}
