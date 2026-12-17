use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use super::*;

/// Level offsets of a links file whose levels have the given number of
/// points, level 0 first (see `GraphLinksView::level_offsets`).
fn level_offsets(level_lens: &[u64]) -> Vec<u64> {
    let mut offsets = vec![0];
    for len in level_lens {
        offsets.push(offsets.last().unwrap() + len);
    }
    offsets
}

/// Highest level of each of `point_count` points, sampled like
/// `GraphLayersBuilder` does: `P(level >= l) = m^-l`.
fn random_levels(point_count: usize, m: usize, rng: &mut StdRng) -> Vec<usize> {
    let level_factor = 1.0 / (m as f64).ln();
    (0..point_count)
        .map(|_| {
            let sample: f64 = rng.random_range(f64::EPSILON..1.0);
            (-sample.ln() * level_factor) as usize
        })
        .collect()
}

/// Reindex table and level offsets written by the serializer for points with
/// the given levels: by level (highest first), then by id.
fn serialize(levels: &[usize]) -> (Vec<PointOffsetType>, Vec<u64>) {
    let mut back_index: Vec<PointOffsetType> = (0..levels.len() as PointOffsetType).collect();
    back_index.sort_by_key(|&id| std::cmp::Reverse(levels[id as usize]));
    let mut reindex = vec![0; levels.len()];
    for (reindexed, &id) in (0..).zip(&back_index) {
        reindex[id as usize] = reindexed;
    }
    let levels_count = levels.iter().max().map_or(1, |&max| max + 1);
    let level_lens: Vec<u64> = (0..levels_count)
        .map(|level| levels.iter().filter(|&&l| l >= level).count() as u64)
        .collect();
    (reindex, level_offsets(&level_lens))
}

fn from_table(reindex: &[PointOffsetType], level_offsets: &[u64]) -> UpperReindex {
    let point_count = reindex.len() as u64;
    let upper_count = upper_count(level_offsets, point_count).unwrap();
    let back_index = back_index(reindex, upper_count).unwrap();
    let level_lens = upper_level_lens(level_offsets).unwrap();
    UpperReindex::from_back_index(&back_index, &level_lens, point_count).unwrap()
}

fn sidecar(reindex: &[PointOffsetType], level_offsets: &[u64]) -> Vec<u8> {
    let point_count = reindex.len() as u64;
    let upper_count = upper_count(level_offsets, point_count).unwrap();
    encode(&back_index(reindex, upper_count).unwrap(), point_count).unwrap()
}

#[test]
fn test_roundtrip() {
    let back_index = [5, 7, 1, 2, 9, 0, u32::MAX - 1, 3];
    let encoded = encode(&back_index, u64::from(u32::MAX)).unwrap();
    let max_count = back_index.len() as u64;
    assert_eq!(
        decode(&encoded, u64::from(u32::MAX), max_count).unwrap(),
        back_index,
    );

    let encoded = encode(&[], 0).unwrap();
    assert!(decode(&encoded, 0, 0).unwrap().is_empty());
}

#[test]
fn test_rejects_corruption() {
    let encoded = encode(&[1, 2, 3], 10).unwrap();
    assert!(decode(&encoded[..encoded.len() - 1], 10, 3).is_err());
    assert!(decode(&encoded[..4], 10, 3).is_err());
    assert!(decode(&encoded, 11, 3).is_err());
}

#[test]
fn test_lookup() {
    // Point 3 on level 2; 1 and 4 on level 1; 0 and 2 on level 0 only.
    let levels = [0, 1, 0, 2, 1];
    let (reindex, level_offsets) = serialize(&levels);
    assert_eq!(reindex, [3, 1, 4, 0, 2]);
    let encoded = sidecar(&reindex, &level_offsets);
    let from_sidecar = UpperReindex::from_sidecar(&encoded, 5, &level_offsets).unwrap();
    for upper in [from_table(&reindex, &level_offsets), from_sidecar] {
        assert_eq!(upper.get(3), Some(0));
        assert_eq!(upper.get(1), Some(1));
        assert_eq!(upper.get(4), Some(2));
        assert_eq!(upper.get(0), None);
        assert_eq!(upper.get(2), None);
        assert_eq!(upper.get(100), None);
        assert_eq!(upper.get(PointOffsetType::MAX), None);
    }

    // Level offsets of another graph.
    assert!(UpperReindex::from_sidecar(&encoded, 5, &self::level_offsets(&[5, 2, 1])).is_err());
    assert!(UpperReindex::from_sidecar(&encoded, 5, &self::level_offsets(&[5, 3, 3])).is_err());
    assert!(UpperReindex::from_sidecar(&encoded, 4, &level_offsets).is_err());
}

#[test]
fn test_no_upper_levels() {
    for levels in [vec![], vec![0], vec![0; 10]] {
        let (reindex, level_offsets) = serialize(&levels);
        let encoded = sidecar(&reindex, &level_offsets);
        let upper =
            UpperReindex::from_sidecar(&encoded, levels.len() as u64, &level_offsets).unwrap();
        for id in 0..levels.len() as PointOffsetType + 1 {
            assert_eq!(upper.get(id), None);
        }
    }
}

#[test]
fn test_rejects_invalid_back_index() {
    // Listed twice, across levels or within one.
    assert!(UpperReindex::from_back_index(&[1, 1], &[2, 1], 5).is_err());
    assert!(UpperReindex::from_back_index(&[1, 1], &[2], 5).is_err());
    // Out of range.
    assert!(UpperReindex::from_back_index(&[1, 5], &[2], 5).is_err());
    // Not ordered by id within a level.
    assert!(UpperReindex::from_back_index(&[3, 1], &[2], 5).is_err());
    assert!(UpperReindex::from_back_index(&[4, 3, 1], &[3, 1], 5).is_err());
    // Level sizes that don't match.
    assert!(UpperReindex::from_back_index(&[1, 3], &[3], 5).is_err());
    assert!(UpperReindex::from_back_index(&[1, 3], &[2, 3], 5).is_err());
    // Ordered by level then id: fine.
    let upper = UpperReindex::from_back_index(&[4, 1, 3], &[3, 1], 5).unwrap();
    assert_eq!(upper.get(4), Some(0));
    assert_eq!(upper.get(1), Some(1));
    assert_eq!(upper.get(3), Some(2));
}

/// Every point, in graphs with several chunks and up to many levels, agrees
/// with the reindex table.
#[test]
fn test_matches_reindex_table() {
    let mut rng = StdRng::seed_from_u64(42);
    for (point_count, m) in [(1_000, 2), (200_000, 4), (300_000, 16), (70_000, 64)] {
        let levels = random_levels(point_count, m, &mut rng);
        let (reindex, level_offsets) = serialize(&levels);
        let encoded = sidecar(&reindex, &level_offsets);
        let upper =
            UpperReindex::from_sidecar(&encoded, point_count as u64, &level_offsets).unwrap();
        for (id, (&level, &reindexed)) in (0..).zip(levels.iter().zip(&reindex)) {
            let expected = (level > 0).then_some(reindexed);
            assert_eq!(upper.get(id), expected, "point {id} on level {level}");
        }
    }
}

/// Compare RAM and lookup time with the previous representation, sorted
/// `(point_id, reindexed)` pairs:
///
/// `cargo nextest run -p segment --profile perf --run-ignored only upper_reindex::tests::bench_lookup --no-capture`
#[test]
#[ignore]
fn bench_lookup() {
    use std::hint::black_box;
    use std::time::Instant;

    let mut rng = StdRng::seed_from_u64(42);
    for (point_count, m) in [
        (100_000, 16),
        (1_250_000, 16),
        (1_250_000, 32),
        (1_250_000, 64),
        (10_000_000, 16),
        (10_000_000, 4),
    ] {
        let levels = random_levels(point_count, m, &mut rng);
        let (reindex, level_offsets) = serialize(&levels);
        let upper = from_table(&reindex, &level_offsets);
        let mut pairs: Vec<(PointOffsetType, PointOffsetType)> = (0..)
            .zip(levels.iter().zip(&reindex))
            .filter(|(_, (level, _))| **level > 0)
            .map(|(id, (_, &reindexed))| (id, reindexed))
            .collect();
        pairs.shrink_to_fit();
        let pairs_get = |id: PointOffsetType| {
            pairs
                .binary_search_by_key(&id, |&(id, _)| id)
                .ok()
                .map(|index| pairs[index].1)
        };

        // Upper levels are only asked about points that are on them.
        let queries: Vec<PointOffsetType> = (0..1_000_000)
            .map(|_| pairs[rng.random_range(0..pairs.len())].0)
            .collect();
        let time = |get: &dyn Fn(PointOffsetType) -> Option<PointOffsetType>| {
            let start = Instant::now();
            let mut sum = 0u64;
            for &id in &queries {
                sum += u64::from(get(black_box(id)).unwrap());
            }
            black_box(sum);
            start.elapsed().as_nanos() as f64 / queries.len() as f64
        };
        let pairs_ns = time(&pairs_get);
        let upper_ns = time(&|id| upper.get(id));
        let back_index = back_index(&reindex, pairs.len() as u64).unwrap();
        let level_lens = upper_level_lens(&level_offsets).unwrap();
        let build = Instant::now();
        let _ = UpperReindex::from_back_index(&back_index, &level_lens, point_count as u64);
        let build_ms = build.elapsed().as_secs_f64() * 1000.0;
        println!(
            "points {point_count:>9} m {m:>2} upper {:>7}: pairs {:>8} B {pairs_ns:>6.1} ns | \
             sets {:>7} B {upper_ns:>6.1} ns | build {build_ms:.1} ms",
            pairs.len(),
            pairs.capacity() * size_of::<(PointOffsetType, PointOffsetType)>(),
            upper.heap_bytes(),
        );
    }
}
