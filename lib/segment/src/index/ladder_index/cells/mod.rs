//! Cells inside the leaves: groups of about [`CELL_RECORDS`] close records of a leaf that lie next
//! to each other in the records file. A search scores the cells of more leaves than it reads, and
//! reads the best range of cells of a leaf instead of the whole leaf. With a filter whose points are
//! listed, it reads the records of the points that are likely near the query.
//!
//! - [`divide`] splits the records of every leaf into cells at build and orders them by cell.
//! - [`CellCodes`] holds the coded centers: 2 bits along each of the first principal directions, of
//!   the center less the decoded code of its leaf.
//! - [`Cells`] is the table a search keeps in RAM, and its file, which holds the codes too.
//! - [`CellTable`] is both of them. The codes of a small table are read at open. Those of a large one
//!   are read by the searches, as far as they need them, and then in the background.
//! - [`LeafPoints`] tells the points of the leaves, by which a search with a filter knows how much of a
//!   cell passes. They are read as the codes of a large table are.
//! - [`CellTable::choose`] picks the cells a query reads, [`CellTable::choose_listed`] the records of
//!   the points of a filter.
//!
//! The file is optional. The records of a leaf have no order of their own, so an index with cells
//! can be searched by whole leaves too.

mod chances;
mod choose;
mod codes;
mod column;
mod divide;
mod leaf_points;
mod listed;
mod ones;
mod open;
mod passing;
mod pool;
mod scores;
mod stop;
mod strays;
mod table;

pub use self::choose::{CellQuery, Chosen};
pub use self::codes::cell_dirs;
pub use self::column::Column;
pub use self::divide::{Divided, divide};
pub use self::leaf_points::{LeafPoints, LeafPointsWriter};
pub use self::listed::Listed;
pub use self::open::CellTable;
pub use self::passing::{Passes, Passing};
pub use self::pool::ListedPoints;
pub use self::stop::Budget;
pub use self::table::Shape;

/// Records of a cell on average, unless the build is told otherwise.
///
/// Smaller cells tell a little more and take RAM and a download at open in proportion to their
/// number. At 1M points of 1,024 dimensions, for the price of 32 whole leaves (91.0 % of the 100
/// nearest points in what is read), cells of 9, 18, 36 and 72 records find 94.9, 94.7, 94.4 and
/// 94.3 %, with tables of 19, 10, 5 and 2 MB.
pub const CELL_RECORDS: usize = 36;

/// Edges of the groups of cells by score, in standard deviations of the leaf scores above their
/// mean.
const GROUP_EDGES: [f32; 8] = [0.0, 1.0, 1.5, 2.0, 2.5, 3.0, 3.5, 4.0];
const GROUPS: usize = GROUP_EDGES.len() + 1;

fn group_of(z: f32) -> usize {
    GROUP_EDGES.iter().take_while(|&&edge| z >= edge).count()
}

/// How widely the scores of the records of a cell are spread around the score of its center, for a
/// query of length one: the variance of the cell times the factor of the group of its score. The
/// cells near a query spread wider than the same cells do for a random one.
#[derive(Debug, Clone, PartialEq)]
pub struct Spread {
    pub variances: Vec<f32>,
    pub factors: [f32; GROUPS],
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::sync::atomic::AtomicBool;

    use common::bitvec::BitVec;
    use common::mmap::AdviceSetting;
    use common::universal_io::{MmapFile, MmapFs, OpenOptions, Populate, UniversalReadFs as _};
    use tempfile::TempDir;

    use super::super::codes::Coder;
    use super::super::env::{CellTableKnobs, RestOfCodes};
    use super::super::leaves::lay_out;
    use super::super::leaves::tests::blobs;
    use super::super::pca::{dot, pca};
    use super::super::points::Matrix;
    use super::super::rng::Rng;
    use super::super::router::Router;
    use super::table::Cells;
    use super::*;

    const READ_BY_LEAF: CellTableKnobs = CellTableKnobs {
        at_open_bytes: 0,
        gap_bytes: 0,
        leaves_at_once: 1,
        rest: RestOfCodes::Never,
    };

    /// The points by leaf in a file, read by every search leaf by leaf.
    fn points_in_parts(records: &[u32], offsets: &[u32]) -> (TempDir, LeafPoints<MmapFile>) {
        let count = *offsets.last().unwrap() as usize;
        let mut owners = vec![None; count];
        for (point, &record) in (0..).zip(records) {
            owners[record as usize] = Some(point);
        }
        let mut writer = LeafPointsWriter::with_capacity(offsets.len() - 1, records.len(), count);
        for ends in offsets.windows(2) {
            writer.push_leaf(owners[ends[0] as usize..ends[1] as usize].iter().copied());
        }
        let LeafPointsWriter { first_word, words } = writer;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("points");
        fs_err::write(&path, &words).unwrap();
        let options = OpenOptions {
            writeable: false,
            need_sequential: false,
            populate: Populate::No,
            advice: AdviceSetting::Global,
        };
        let file = MmapFs.open(&path, options, ()).unwrap();
        let word = LeafPoints::<MmapFile>::word_bytes();
        let words = Column::stored(file, 0..words.len(), word, &READ_BY_LEAF);
        (dir, LeafPoints::new(first_word, words))
    }

    /// The same table, its codes read by every search leaf by leaf.
    fn in_parts(cells: &Cells, codes: &[u8], shape: &Shape<'_>) -> (TempDir, CellTable<MmapFile>) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cells");
        fs_err::write(&path, cells.to_bytes(codes)).unwrap();
        let table = CellTable::open_with(&MmapFs, &path, *shape, &READ_BY_LEAF).unwrap();
        let table = table.expect("the table");
        assert!(table.cells == *cells);
        assert_eq!(table.codes.ram_bytes(), 0);
        (dir, table)
    }

    /// Cells of a small base: they keep the records of every leaf, do not depend on the threads,
    /// and for the price of a few whole leaves hold more of the nearest points than those leaves.
    /// The more of the wanted records a query asks for, the more it finds.
    #[test]
    fn cells_find_more_than_whole_leaves() {
        const PROBE: usize = 2;
        const BLOBS: usize = 400;
        const TOP: usize = 40;
        let (dim, count, leaves) = (64usize, 8000usize, 60usize);
        for length in [1.0f32, 12.0] {
            let rows = blobs(dim, count + 40, BLOBS, length, 21);
            let (rows, queries) = rows.split_at(count * dim);
            let points = Matrix { dim, rows };
            let stopped = AtomicBool::new(false);
            let pca = pca(&points, count, 1);
            let coder = Coder::new(pca.mean.clone(), &pca.dirs, &pca.eig);
            let laid_out = lay_out(&points, leaves, 1.0, 7, &stopped).unwrap();
            let own = laid_out.own;
            let mut whole = own.clone();
            for (point, leaf) in laid_out.copies {
                whole[leaf as usize].push(point);
            }
            let router =
                Router::build(dim, &laid_out.centers, &pca.mean, &pca.dirs, coder.tree()).unwrap();
            let by = Divided {
                centers: &laid_out.centers,
                router: &router,
                mean: &pca.mean,
                dirs: &pca.dirs,
                coded: coder.coded(),
                tree: coder.tree(),
                cell_records: 12,
            };
            let in_pool = |threads: usize| {
                let pool = rayon::ThreadPoolBuilder::new()
                    .num_threads(threads)
                    .build()
                    .unwrap();
                let mut records = whole.clone();
                let cells =
                    pool.install(|| divide(&points, &mut records, &by, 3, &stopped).unwrap());
                (records, cells)
            };
            let divided = in_pool(1);
            assert!(divided == in_pool(5));
            let (records, (cells, codes)) = divided;
            let sorted = |leaf: &[u32]| {
                let mut leaf = leaf.to_vec();
                leaf.sort_unstable();
                leaf
            };
            for (divided, whole) in records.iter().zip(&whole) {
                assert_eq!(sorted(divided), sorted(whole));
            }
            let mut offsets = vec![0u32];
            for leaf in &records {
                offsets.push(offsets.last().unwrap() + leaf.len() as u32);
            }
            let records = records.concat();
            let shape = Shape {
                dirs: cell_dirs(coder.coded()),
                cells: cells.count(),
                leaf_offsets: &offsets,
            };
            let read = Cells::from_bytes(&cells.to_bytes(&codes), shape).unwrap();
            assert!(read == (cells, codes));
            let (cells, codes) = read;
            let (_dir, in_parts) = in_parts(&cells, &codes, &shape);
            let table = CellTable::<MmapFile>::in_ram(cells, codes);

            let (mut by_leaves, mut by_cells) = (0usize, 0usize);
            // Shares of the wanted records and the leaves scored at first
            let asked = [(0.5, 60), (0.8, 60), (0.95, 60), (0.95, 1)];
            let mut by_coverage = [0usize; 4];
            for query in queries.chunks_exact(dim) {
                let mut nearest: Vec<u32> = (0..count as u32).collect();
                let score = |i: u32| dot(query, &rows[i as usize * dim..(i as usize + 1) * dim]);
                nearest.sort_by(|&a, &b| score(b).total_cmp(&score(a)));
                let nearest = &nearest[..TOP];
                let held = |ranges: &[(u32, u32)]| {
                    let mut read = ranges
                        .iter()
                        .flat_map(|&(a, b)| &records[a as usize..b as usize]);
                    let read: ahash::AHashSet<u32> = read.by_ref().copied().collect();
                    nearest.iter().filter(|point| read.contains(point)).count()
                };
                let dots = coder.dots(query, coder.coded());
                let query_mean_dot = dot(query, &pca.mean);
                let best: Vec<(u32, u32)> = router
                    .route(&dots, query_mean_dot, PROBE)
                    .into_iter()
                    .map(|leaf| (offsets[leaf as usize], offsets[leaf as usize + 1]))
                    .collect();
                let cost = |ranges: &[(u32, u32)]| -> u32 {
                    ranges.iter().map(|(first, end)| end - first + 100).sum()
                };
                let query = CellQuery {
                    dots: &dots,
                    length: dot(query, query).sqrt(),
                    leaf_scores: &router.scores(&dots, query_mean_dot),
                    tree: coder.tree(),
                };
                for (found, (coverage, first_leaves)) in by_coverage.iter_mut().zip(asked) {
                    let budget = Budget {
                        request: 100.0,
                        cost: 1e9,
                        wanted: 2.0 * TOP as f64,
                        coverage,
                    };
                    let chosen = table.choose(&query, first_leaves, budget, None).unwrap();
                    let parts = in_parts.choose(&query, first_leaves, budget, None).unwrap();
                    assert_eq!(parts, chosen);
                    *found += held(&chosen.ranges);
                }
                // More than the price of the best leaves allows
                let chosen = table
                    .choose(
                        &query,
                        6 * PROBE,
                        Budget {
                            request: 100.0,
                            cost: f64::from(cost(&best)),
                            wanted: 2.0 * TOP as f64,
                            coverage: 1.0,
                        },
                        None,
                    )
                    .unwrap()
                    .ranges;
                assert!(chosen.iter().all(|(first, end)| first < end));
                assert!(chosen.windows(2).all(|pair| pair[0].1 < pair[1].0));
                assert!(cost(&chosen) <= cost(&best), "over the budget");
                by_leaves += held(&best);
                by_cells += held(&chosen);
            }
            assert!(by_leaves < queries.len() / dim * TOP, "too easy");
            assert!(by_cells > by_leaves, "{by_cells} and {by_leaves}");
            let shares = by_coverage.map(|found| found as f64 / (queries.len() / dim * TOP) as f64);
            let [half, most, nearly_all, from_one_leaf] = shares;
            assert!(half < most && most < nearly_all, "{shares:?}");
            assert!(nearly_all > 0.9, "{shares:?}");
            // The leaves scored grow in number until the rest does not matter
            assert!(from_one_leaf > nearly_all - 0.02, "{shares:?}");

            // A filter that keeps out the blobs around the query: the cells near it look good but
            // hold nothing of use, and only the points themselves tell that
            const CUT_BLOBS: usize = 80;
            let mut own_records = vec![u32::MAX; count];
            for (leaf, own) in own.iter().enumerate() {
                for record in offsets[leaf]..offsets[leaf + 1] {
                    let point = records[record as usize];
                    if own.contains(&point) {
                        own_records[point as usize] = record;
                    }
                }
            }
            let in_ram = LeafPoints::from_records(own_records.iter().copied(), &offsets);
            let (_points_dir, stored) = points_in_parts(&own_records, &offsets);
            let (mut by_points, mut by_share) = (0usize, 0usize);
            for query in queries.chunks_exact(dim) {
                let score = |i: u32| dot(query, &rows[i as usize * dim..(i as usize + 1) * dim]);
                let mut nearest: Vec<u32> = (0..count as u32).collect();
                nearest.sort_by(|&a, &b| score(b).total_cmp(&score(a)));
                let mut cut: Vec<u32> = Vec::new();
                for blob in nearest.iter().map(|point| point % BLOBS as u32) {
                    if cut.len() < CUT_BLOBS && !cut.contains(&blob) {
                        cut.push(blob);
                    }
                }
                let everywhere = 1.0 - CUT_BLOBS as f32 / BLOBS as f32;
                let dots = coder.dots(query, coder.coded());
                let query = CellQuery {
                    dots: &dots,
                    length: dot(query, query).sqrt(),
                    leaf_scores: &router.scores(&dots, dot(query, &pca.mean)),
                    tree: coder.tree(),
                };
                let passes = |id: u32| !cut.contains(&(id % BLOBS as u32));
                let passing_of = |points| Passing {
                    points,
                    passes: Passes::Check(&passes),
                    everywhere,
                };
                let (passing, read_passing) = (passing_of(&in_ram), passing_of(&stored));
                let found = |wanted: f64, passing: Option<&Passing<'_, MmapFile>>| {
                    let budget = Budget {
                        request: 100.0,
                        cost: 1e9,
                        wanted,
                        coverage: 0.95,
                    };
                    let chosen = table.choose(&query, 2, budget, passing).unwrap();
                    let read = passing.map(|_| &read_passing);
                    let parts = in_parts.choose(&query, 2, budget, read).unwrap();
                    assert_eq!(parts, chosen);
                    let Chosen { ranges, care } = chosen;
                    assert_eq!(care > 1.0, passing.is_some(), "{care}");
                    let read: ahash::AHashSet<u32> = ranges
                        .iter()
                        .flat_map(|&(first, end)| &records[first as usize..end as usize])
                        .copied()
                        .collect();
                    let passing = nearest.iter().filter(|&&point| passes(point));
                    passing
                        .take(TOP)
                        .filter(|point| read.contains(point))
                        .count()
                };
                let wanted = 2.0 * TOP as f64;
                by_points += found(wanted, Some(&passing));
                by_share += found(wanted / f64::from(everywhere), None);
            }
            let asked = (queries.len() / dim * TOP) as f64;
            let shares = [by_points, by_share].map(|found| found as f64 / asked);
            println!("blobs kept out: {shares:?}");
            assert!(shares[0] > 0.75 && shares[1] < 0.4, "{shares:?}");

            // A tenth of the records, as a filter leaves them
            let listed_records: Vec<u32> = (0..records.len() as u32).step_by(10).collect();
            let listed = Listed::new(listed_records.iter().rev().copied().collect(), &table.cells);
            let listed = ListedPoints::Records(&listed);
            let budget = Budget {
                request: 50.0,
                cost: 7000.0,
                wanted: TOP as f64,
                coverage: 0.99,
            };
            let mut found = 0usize;
            for query in queries.chunks_exact(dim) {
                let score = |record: u32| {
                    let point = records[record as usize] as usize;
                    dot(query, &rows[point * dim..(point + 1) * dim])
                };
                let mut nearest = listed_records.clone();
                nearest.sort_by(|&a, &b| score(b).total_cmp(&score(a)));
                let dots = coder.dots(query, coder.coded());
                let leaf_scores = router.scores(&dots, dot(query, &pca.mean));
                let query = CellQuery {
                    dots: &dots,
                    length: dot(query, query).sqrt(),
                    leaf_scores: &leaf_scores,
                    tree: coder.tree(),
                };
                let chosen = table
                    .choose_listed(&query, &listed, 4, 1000, budget)
                    .unwrap();
                let parts = in_parts.choose_listed(&query, &listed, 4, 1000, budget);
                assert_eq!(parts.unwrap(), chosen);
                let ranges = chosen.ranges;
                assert!(ranges.windows(2).all(|pair| pair[0].1 < pair[1].0));
                // A range starts and ends with a listed record
                assert!(ranges.iter().all(|(a, b)| a % 10 == 0 && (b - 1) % 10 == 0));
                let cost: u32 = ranges.iter().map(|(first, end)| end - first + 50).sum();
                assert!(cost <= 7000, "over the budget: {cost}");
                found += nearest[..TOP]
                    .iter()
                    .filter(|record| ranges.iter().any(|(a, b)| (a..b).contains(record)))
                    .count();
            }
            // The points of a filter, their records known or found in the leaves: the same is read.
            // Sparse ones are in few of the leaves, and those of a few blobs are far from most queries
            let sparse: Vec<u32> = (0..count as u32).step_by(150).collect();
            let dense: Vec<u32> = (0..count as u32).step_by(9).collect();
            let blobs: Vec<u32> = (0..count as u32)
                .filter(|point| point % BLOBS as u32 % 40 == 3)
                .collect();
            let mut learned = Vec::new();
            for points in [sparse, dense, blobs] {
                let records = points.iter().map(|&point| own_records[point as usize]);
                let known = Listed::new(records.collect(), &table.cells);
                let mut bits = BitVec::repeat(false, count);
                for &point in &points {
                    bits.set(point as usize, true);
                }
                let all_learned = Cell::new(0);
                let learn_all = || {
                    all_learned.set(all_learned.get() + 1);
                    Ok(&known)
                };
                let of = |of_leaves| ListedPoints::InLeaves {
                    of_leaves,
                    points: &bits,
                    count: points.len(),
                    all: &learn_all,
                };
                for query in queries.chunks_exact(dim) {
                    let dots = coder.dots(query, coder.coded());
                    let leaf_scores = router.scores(&dots, dot(query, &pca.mean));
                    let query = CellQuery {
                        dots: &dots,
                        length: dot(query, query).sqrt(),
                        leaf_scores: &leaf_scores,
                        tree: coder.tree(),
                    };
                    for most in [(1, 1000), (4, 1000), (4, 60), (100, 60)] {
                        let known = ListedPoints::Records(&known);
                        let chosen = choose_of(&table, &query, &known, most, budget);
                        assert!(!chosen.ranges.is_empty());
                        for table in [&table, &in_parts] {
                            for points in [&in_ram, &stored] {
                                let same = choose_of(table, &query, &of(points), most, budget);
                                assert_eq!(same, chosen);
                            }
                        }
                    }
                }
                learned.push(all_learned.get());
            }
            // Those near the query are found without the others, and the last ones are not near
            assert!(learned[2] > learned[1], "all records learned: {learned:?}");
            let recall = found as f64 / (queries.len() / dim * TOP) as f64;
            // Less than the coverage asked for: the scores in a cell are taken to be normal, and
            // those of a few blobs of 20 points are not
            assert!(recall > 0.85, "listed records: recall {recall}");
        }
    }

    /// What a query reads of the points `listed`, given the leaves it looks at first and the points it
    /// looks at in the end at most.
    fn choose_of<'a>(
        table: &'a CellTable<MmapFile>,
        query: &CellQuery<'_>,
        listed: &ListedPoints<'a, MmapFile>,
        (first_leaves, pool): (usize, usize),
        budget: Budget,
    ) -> Chosen {
        let chosen = table.choose_listed(query, listed, first_leaves, pool, budget);
        chosen.unwrap()
    }

    /// Leaves of points that are much alike, and a few points like none of them: neither the spread
    /// of the cells nor the scale of their codes is made by those, and a query finds what it does
    /// without them.
    #[test]
    fn strays_do_not_stop_a_query() {
        const TOP: usize = 10;
        const LEAVES: usize = 40;
        let (dim, count, asked) = (48usize, 6000usize, 60usize);
        let mut rng = Rng::new(31);
        let mut random = |scale: f32| -> Vec<f32> {
            (0..dim)
                .map(|_| scale * (rng.unit() as f32 - 0.5))
                .collect()
        };
        let centers: Vec<Vec<f32>> = (0..LEAVES).map(|_| random(0.7)).collect();
        let mut rows: Vec<f32> = Vec::with_capacity((count + asked) * dim);
        for row in 0..count + asked {
            let noise = random(0.35);
            // One in every other leaf
            if row < count && row % 301 == 0 {
                rows.extend(random(2.0));
            } else {
                let center = &centers[row % centers.len()];
                rows.extend(center.iter().zip(noise).map(|(c, x)| 0.5 + c + x));
            }
        }
        let (rows, queries) = rows.split_at(count * dim);
        let points = Matrix { dim, rows };
        let stopped = AtomicBool::new(false);
        let pca = pca(&points, count, 1);
        let coder = Coder::new(pca.mean.clone(), &pca.dirs, &pca.eig);
        let mut records: Vec<Vec<u32>> = (0..LEAVES as u32)
            .map(|leaf| (leaf..count as u32).step_by(LEAVES).collect())
            .collect();
        let leaf_centers: Vec<f32> = centers.iter().flatten().map(|x| 0.5 + x).collect();
        let router = Router::build(dim, &leaf_centers, &pca.mean, &pca.dirs, coder.tree()).unwrap();
        let by = Divided {
            centers: &leaf_centers,
            router: &router,
            mean: &pca.mean,
            dirs: &pca.dirs,
            coded: coder.coded(),
            tree: coder.tree(),
            cell_records: 20,
        };
        let (cells, codes) = divide(&points, &mut records, &by, 3, &stopped).unwrap();
        let table = CellTable::<MmapFile>::in_ram(cells, codes);
        let records = records.concat();
        let mut found = 0usize;
        for query in queries.chunks_exact(dim) {
            let score = |i: u32| dot(query, &rows[i as usize * dim..(i as usize + 1) * dim]);
            let mut nearest: Vec<u32> = (0..count as u32).collect();
            nearest.sort_by(|&a, &b| score(b).total_cmp(&score(a)));
            let dots = coder.dots(query, coder.coded());
            let ranges = table
                .choose(
                    &CellQuery {
                        dots: &dots,
                        length: dot(query, query).sqrt(),
                        leaf_scores: &router.scores(&dots, dot(query, &pca.mean)),
                        tree: coder.tree(),
                    },
                    8,
                    Budget {
                        request: 20.0,
                        cost: 1e9,
                        wanted: TOP as f64,
                        coverage: 0.9,
                    },
                    None,
                )
                .unwrap()
                .ranges;
            let read: ahash::AHashSet<u32> = ranges
                .iter()
                .flat_map(|&(first, end)| &records[first as usize..end as usize])
                .copied()
                .collect();
            found += nearest[..TOP]
                .iter()
                .filter(|point| read.contains(point))
                .count();
        }
        let recall = found as f64 / (asked * TOP) as f64;
        assert!(recall > 0.9, "recall {recall}");
    }

    /// Bases with nothing to tell the points apart, or with values no base should hold: the build
    /// ends, keeps every point, and a query gets ranges within the records.
    #[test]
    fn odd_bases_are_built() {
        let count = 1200usize;
        let mut rng = Rng::new(17);
        let mut random = |dim: usize| -> Vec<f32> {
            (0..count * dim).map(|_| rng.unit() as f32 - 0.5).collect()
        };
        let (mut not_a_number, mut infinite) = (random(6), random(6));
        not_a_number[40] = f32::NAN;
        infinite[41] = f32::INFINITY;
        for (name, dim, rows) in [
            ("one component", 1usize, random(1)),
            ("three components", 3, random(3)),
            ("equal points", 5, vec![0.25f32; count * 5]),
            ("zeros", 4, vec![0.0; count * 4]),
            ("huge", 6, random(6).iter().map(|x| x * 1e18).collect()),
            ("too large", 6, random(6).iter().map(|x| x * 1e30).collect()),
            ("tiny", 6, random(6).iter().map(|x| x * 1e-18).collect()),
            ("NaN", 6, not_a_number),
            ("infinity", 6, infinite),
        ] {
            let points = Matrix { dim, rows: &rows };
            let stopped = AtomicBool::new(false);
            let pca = pca(&points, count, 1);
            let coder = Coder::new(pca.mean.clone(), &pca.dirs, &pca.eig);
            let laid_out = lay_out(&points, 8, 1.5, 7, &stopped).unwrap();
            let mut records = laid_out.own;
            assert_eq!(records.iter().map(Vec::len).sum::<usize>(), count, "{name}");
            assert!(records.iter().all(|leaf| !leaf.is_empty()), "{name}");
            for (point, leaf) in laid_out.copies {
                records[leaf as usize].push(point);
            }
            let router =
                Router::build(dim, &laid_out.centers, &pca.mean, &pca.dirs, coder.tree()).unwrap();
            let by = Divided {
                centers: &laid_out.centers,
                router: &router,
                mean: &pca.mean,
                dirs: &pca.dirs,
                coded: coder.coded(),
                tree: coder.tree(),
                cell_records: 9,
            };
            let (cells, codes) = divide(&points, &mut records, &by, 3, &stopped).unwrap();
            let table = CellTable::<MmapFile>::in_ram(cells, codes);
            let total: usize = records.iter().map(Vec::len).sum();
            let query = &rows[..dim];
            let dots = coder.dots(query, coder.coded());
            let leaf_scores = router.scores(&dots, dot(query, &pca.mean));
            let query = CellQuery {
                dots: &dots,
                length: dot(query, query).sqrt(),
                leaf_scores: &leaf_scores,
                tree: coder.tree(),
            };
            let budget = Budget {
                request: 100.0,
                cost: 500.0,
                wanted: 25.0,
                coverage: 0.99,
            };
            let ranges = table.choose(&query, 6, budget, None).unwrap().ranges;
            // Something is read for a filter even when the scores say nothing
            let listed = Listed::new((0..total as u32).step_by(7).collect(), &table.cells);
            let listed = ListedPoints::Records(&listed);
            let of_listed = table
                .choose_listed(&query, &listed, 2, 100, budget)
                .unwrap();
            let of_listed = of_listed.ranges;
            assert!(!of_listed.is_empty(), "{name}");
            let cost: u32 = of_listed.iter().map(|(first, end)| end - first + 100).sum();
            assert!(cost <= 500, "{name}: {cost}");
            assert!(
                ranges
                    .iter()
                    .chain(&of_listed)
                    .all(|&(first, end)| first < end && end as usize <= total),
                "{name}"
            );
            println!(
                "{name}: {} cells, {} ranges",
                table.cells.count(),
                ranges.len()
            );
        }
    }
}
