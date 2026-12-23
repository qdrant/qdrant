//! Leaf router: the table of coded leaf centroids (prototype: `src/main.rs`,
//! `compress_centroids` with `--centroid-dims 128 --centroid-bits 4`). A centroid minus the mean
//! of the base is projected on the first 128 principal directions; every projection is divided by
//! its root mean square over all centroids and coded with 4 bits of the nested codebook (`tree`).
//! 64 B per leaf, two directions per byte (direction `2b` in the low nibble of byte `b`).
//!
//! The whole table stays in RAM and a query reads nothing from storage. A leaf's score is `q .
//! decoded centroid = q . mean + sum_j (q . d_j) v_j`, summed from one table per byte of the code
//! (`64 x 256` entries). A query scores every leaf and takes the best ones.
//!
//! The table bytes ([`Router::to_hot_bytes`]): magic, the number of coded directions (`u32`), the
//! bits per direction (`u32`), the number of leaves (`u64`), the scale of every direction (`f32`),
//! then the codes leaf by leaf. Little-endian.

use rayon::prelude::*;

use super::pca::dot;
use super::tree::{LEVELS, Tree};

/// Principal directions a centroid is coded along (fewer when the vectors have fewer components).
pub const ROUTER_DIRS: usize = 128;
/// Bits of the nested codebook per direction.
const DIR_BITS: usize = 4;
/// Cells of a direction.
const DIR_CELLS: usize = 1 << DIR_BITS;
/// Values of a byte of a code.
const BYTE_VALUES: usize = 256;

const MAGIC: [u8; 8] = *b"LDRLEAF1";
/// Magic, directions, bits per direction, leaves.
const HEADER_BYTES: usize = MAGIC.len() + 4 + 4 + 8;

/// Directions coded for vectors of `dim` components.
fn dirs_for(dim: usize) -> usize {
    dim.min(ROUTER_DIRS)
}

/// Bytes of a code of `dirs` directions.
fn code_bytes_for(dirs: usize) -> usize {
    (dirs * DIR_BITS).div_ceil(8)
}

/// The coded centroids of all leaves.
pub struct Router {
    /// Directions coded.
    dirs: usize,
    /// Bytes of the code of a leaf.
    code_bytes: usize,
    /// Root mean square of the centroid projections, per direction.
    scales: Vec<f32>,
    /// Reconstruction value of every cell of a direction.
    cents: [f32; DIR_CELLS],
    /// `leaf_count x code_bytes`.
    codes: Vec<u8>,
}

/// A query's tables: per byte of a code and per value of the byte, the sum of `(q . d_j) v_j` over
/// the two directions of the byte.
struct ScoreTable {
    query_mean_dot: f32,
    lut: Vec<[f32; BYTE_VALUES]>,
}

impl ScoreTable {
    /// Score of the leaf with the code `code`. Four running sums, bytes dealt to them in turn.
    #[inline]
    fn score(&self, code: &[u8]) -> f32 {
        let mut acc = [0f32; 4];
        let (rows, last_rows) = self.lut.as_chunks::<4>();
        let (quads, last_bytes) = code.as_chunks::<4>();
        for (row, quad) in rows.iter().zip(quads) {
            acc[0] += row[0][usize::from(quad[0])];
            acc[1] += row[1][usize::from(quad[1])];
            acc[2] += row[2][usize::from(quad[2])];
            acc[3] += row[3][usize::from(quad[3])];
        }
        for ((sum, row), &byte) in acc.iter_mut().zip(last_rows).zip(last_bytes) {
            *sum += row[usize::from(byte)];
        }
        self.query_mean_dot + acc.iter().sum::<f32>()
    }
}

impl Router {
    /// Codes the centroids of the leaves (`leaf_count x dim`). `mean` is the mean of the base and
    /// `directions` its principal directions (`rows x dim`, at least `min(ROUTER_DIRS, dim)`
    /// rows, by descending variance). The result does not depend on the number of threads.
    pub fn build(
        dim: usize,
        centroids: &[f32],
        mean: &[f32],
        directions: &[f32],
        tree: &Tree,
    ) -> Result<Router, String> {
        if dim == 0 {
            return Err("leaf router: vectors of no components".to_string());
        }
        if mean.len() != dim {
            return Err(format!(
                "leaf router: mean of {} components for vectors of {dim}",
                mean.len(),
            ));
        }
        if !centroids.len().is_multiple_of(dim) {
            return Err(format!(
                "leaf router: {} centroid components are not rows of {dim}",
                centroids.len(),
            ));
        }
        let leaf_count = centroids.len() / dim;
        if u32::try_from(leaf_count).is_err() {
            return Err(format!(
                "leaf router: {leaf_count} leaves do not fit u32 ids"
            ));
        }
        let dirs = dirs_for(dim);
        if directions.len() < dirs * dim {
            return Err(format!(
                "leaf router: {} direction components, {dirs} directions of {dim} needed",
                directions.len(),
            ));
        }
        let directions = &directions[..dirs * dim];

        // Root mean square of `(c - mean) . d_j` over the centroids, per direction
        let scales: Vec<f32> = directions
            .par_chunks_exact(dim)
            .map(|direction| {
                let total: f64 = centroids
                    .chunks_exact(dim)
                    .map(|centroid| {
                        let projection: f32 = centroid
                            .iter()
                            .zip(mean)
                            .zip(direction)
                            .map(|((c, m), d)| (c - m) * d)
                            .sum();
                        f64::from(projection) * f64::from(projection)
                    })
                    .sum();
                ((total / leaf_count.max(1) as f64).sqrt() as f32).max(1e-12)
            })
            .collect();

        let code_bytes = code_bytes_for(dirs);
        let mut codes = vec![0u8; leaf_count * code_bytes];
        codes
            .par_chunks_mut(code_bytes)
            .zip(centroids.par_chunks(dim))
            .for_each_init(
                || vec![0f32; dim],
                |centered, (code, centroid)| {
                    for ((out, c), m) in centered.iter_mut().zip(centroid).zip(mean) {
                        *out = c - m;
                    }
                    let per_direction = directions.chunks_exact(dim).zip(&scales);
                    for (j, (direction, &scale)) in per_direction.enumerate() {
                        let cell =
                            tree.code(dot(direction, centered) / scale) >> (LEVELS - DIR_BITS);
                        code[j / 2] |= cell << (DIR_BITS * (j % 2));
                    }
                },
            );

        Ok(Router {
            dirs,
            code_bytes,
            scales,
            cents: cents_of(tree),
            codes,
        })
    }

    /// The table as bytes, to be read whole when the index is opened.
    pub fn to_hot_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(HEADER_BYTES + self.scales.len() * 4 + self.codes.len());
        bytes.extend_from_slice(&MAGIC);
        bytes.extend_from_slice(&(self.dirs as u32).to_le_bytes());
        bytes.extend_from_slice(&(DIR_BITS as u32).to_le_bytes());
        bytes.extend_from_slice(&(self.leaf_count() as u64).to_le_bytes());
        for scale in &self.scales {
            bytes.extend_from_slice(&scale.to_le_bytes());
        }
        bytes.extend_from_slice(&self.codes);
        bytes
    }

    /// The table from the bytes of [`Router::to_hot_bytes`], for an index of `leaf_count` leaves
    /// over vectors of `dim` components.
    pub fn from_hot_bytes(
        bytes: &[u8],
        dim: usize,
        leaf_count: usize,
        tree: &Tree,
    ) -> Result<Router, String> {
        let Some((header, body)) = bytes.split_at_checked(HEADER_BYTES) else {
            return Err(format!(
                "leaf router: {} bytes, the header takes {HEADER_BYTES}",
                bytes.len(),
            ));
        };
        let (magic, header) = header.split_at(MAGIC.len());
        if magic != MAGIC {
            return Err("leaf router: wrong magic".to_string());
        }
        let stored_dirs = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
        let stored_bits = u32::from_le_bytes([header[4], header[5], header[6], header[7]]);
        let stored_leaves = u64::from_le_bytes([
            header[8], header[9], header[10], header[11], header[12], header[13], header[14],
            header[15],
        ]);
        let dirs = dirs_for(dim);
        if dim == 0 || stored_dirs as usize != dirs {
            return Err(format!(
                "leaf router: {stored_dirs} directions stored, {dirs} expected for vectors of {dim}"
            ));
        }
        if stored_bits as usize != DIR_BITS {
            return Err(format!(
                "leaf router: {stored_bits} bits per direction stored, {DIR_BITS} expected"
            ));
        }
        if stored_leaves != leaf_count as u64 || u32::try_from(leaf_count).is_err() {
            return Err(format!(
                "leaf router: {stored_leaves} leaves stored, {leaf_count} expected"
            ));
        }
        let code_bytes = code_bytes_for(dirs);
        let scale_bytes = dirs * 4;
        let expected = leaf_count
            .checked_mul(code_bytes)
            .and_then(|codes| codes.checked_add(scale_bytes));
        if expected != Some(body.len()) {
            return Err(format!(
                "leaf router: {} bytes after the header for {leaf_count} leaves of {code_bytes} bytes",
                body.len(),
            ));
        }
        let (scale_part, code_part) = body.split_at(scale_bytes);
        let scales: Vec<f32> = scale_part
            .as_chunks::<4>()
            .0
            .iter()
            .map(|chunk| f32::from_le_bytes(*chunk))
            .collect();
        if scales
            .iter()
            .any(|scale| !scale.is_finite() || *scale <= 0.0)
        {
            return Err("leaf router: a scale is not a positive number".to_string());
        }
        Ok(Router {
            dirs,
            code_bytes,
            scales,
            cents: cents_of(tree),
            codes: code_part.to_vec(),
        })
    }

    pub fn leaf_count(&self) -> usize {
        self.codes.len() / self.code_bytes
    }

    /// Principal directions a query needs its dot products with.
    pub fn dirs(&self) -> usize {
        self.dirs
    }

    /// The decoded centroid of a leaf: its projections less those of the mean of the base, along
    /// [`Router::dirs`] principal directions.
    pub fn decode(&self, leaf: usize) -> Vec<f32> {
        let code = &self.codes[leaf * self.code_bytes..(leaf + 1) * self.code_bytes];
        self.scales
            .iter()
            .enumerate()
            .map(|(j, scale)| {
                let cell = usize::from(code[j / 2] >> (DIR_BITS * (j % 2))) % DIR_CELLS;
                scale * self.cents[cell]
            })
            .collect()
    }

    /// Bytes held in RAM.
    pub fn ram_bytes(&self) -> usize {
        size_of::<Self>() + self.scales.capacity() * size_of::<f32>() + self.codes.capacity()
    }

    /// `dots` are `q . d_j` for at least the first [`Router::dirs`] principal directions,
    /// `query_mean_dot` is `q . mean`.
    fn score_table(&self, dots: &[f32], query_mean_dot: f32) -> ScoreTable {
        let weights: Vec<f32> = dots[..self.dirs]
            .iter()
            .zip(&self.scales)
            .map(|(dot, &scale)| dot * scale)
            .collect();
        let mut lut = vec![[0f32; BYTE_VALUES]; self.code_bytes];
        for (row, pair) in lut.iter_mut().zip(weights.chunks(2)) {
            let low = pair[0];
            // An odd number of directions leaves the high half of the last byte unused
            let high = pair.get(1).copied().unwrap_or(0.0);
            for (byte, slot) in row.iter_mut().enumerate() {
                *slot = low * self.cents[byte % DIR_CELLS] + high * self.cents[byte / DIR_CELLS];
            }
        }
        ScoreTable {
            query_mean_dot,
            lut,
        }
    }

    /// The score of every leaf: the dot product of the query with the decoded centroid. `dots` are
    /// `q . d_j` for at least the first [`Router::dirs`] principal directions, `query_mean_dot`
    /// is `q . mean`.
    pub fn scores(&self, dots: &[f32], query_mean_dot: f32) -> Vec<f32> {
        let table = self.score_table(dots, query_mean_dot);
        self.codes
            .chunks_exact(self.code_bytes)
            .map(|code| table.score(code))
            .collect()
    }

    /// The `probe` leaves with the highest scores, best first; leaves of equal score by ascending
    /// id. `dots` and `query_mean_dot` as for [`Router::scores`]. Reads nothing from storage.
    pub fn route(&self, dots: &[f32], query_mean_dot: f32, probe: usize) -> Vec<u32> {
        let probe = probe.min(self.leaf_count());
        if probe == 0 {
            return Vec::new();
        }
        let table = self.score_table(dots, query_mean_dot);
        let mut leaves: Vec<(f32, u32)> = self
            .codes
            .chunks_exact(self.code_bytes)
            .enumerate()
            .map(|(leaf, code)| (table.score(code), leaf as u32))
            .collect();
        let best_first = |a: &(f32, u32), b: &(f32, u32)| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1));
        if probe < leaves.len() {
            leaves.select_nth_unstable_by(probe - 1, best_first);
            leaves.truncate(probe);
        }
        leaves.sort_unstable_by(best_first);
        leaves.into_iter().map(|(_, leaf)| leaf).collect()
    }
}

/// Reconstruction value of every cell of a direction.
fn cents_of(tree: &Tree) -> [f32; DIR_CELLS] {
    std::array::from_fn(|cell| tree.cent(DIR_BITS, (cell << (LEVELS - DIR_BITS)) as u8))
}

#[cfg(test)]
mod tests {
    use super::super::rng::Rng;
    use super::*;

    /// `rows x dim` unit axes as directions.
    fn axes(rows: usize, dim: usize) -> Vec<f32> {
        let mut directions = vec![0f32; rows * dim];
        for row in 0..rows {
            directions[row * dim + row] = 1.0;
        }
        directions
    }

    fn uniform(rng: &mut Rng, count: usize, width: f32) -> Vec<f32> {
        (0..count)
            .map(|_| (rng.unit() as f32 - 0.5) * width)
            .collect()
    }

    fn query_dots(query: &[f32], directions: &[f32], dim: usize) -> Vec<f32> {
        directions
            .chunks_exact(dim)
            .map(|direction| dot(query, direction))
            .collect()
    }

    /// Leaves in groups: the centroids of a group lie close to a corner of the cube that is the
    /// group's own. Returns the centroids and the corners.
    fn grouped(rng: &mut Rng, dim: usize, groups: usize, per_group: usize) -> (Vec<f32>, Vec<f32>) {
        let corners: Vec<f32> = (0..groups * dim)
            .map(|_| if rng.below(2) == 0 { -1.0 } else { 1.0 })
            .collect();
        let mut centroids = Vec::with_capacity(groups * per_group * dim);
        for corner in corners.chunks_exact(dim) {
            for _ in 0..per_group {
                centroids.extend(corner.iter().map(|&x| x + (rng.unit() as f32 - 0.5) * 0.05));
            }
        }
        (centroids, corners)
    }

    #[test]
    fn score_is_the_dot_product_with_the_decoded_centroid() {
        let dim = 256;
        let leaf_count = 50;
        let tree = Tree::build();
        let mut rng = Rng::new(5);
        let directions = axes(ROUTER_DIRS, dim);
        let mean = uniform(&mut rng, dim, 0.1);
        let centroids = uniform(&mut rng, leaf_count * dim, 1.0);
        let router = Router::build(dim, &centroids, &mean, &directions, &tree).unwrap();
        assert_eq!(router.dirs(), ROUTER_DIRS);
        assert_eq!(router.leaf_count(), leaf_count);
        let query = uniform(&mut rng, dim, 1.0);
        let dots = query_dots(&query, &directions, dim);
        let scores = router.scores(&dots, dot(&query, &mean));
        for (leaf, code) in router.codes.chunks_exact(router.code_bytes).enumerate() {
            let mut decoded = mean.clone();
            for j in 0..ROUTER_DIRS {
                let cell = (code[j / 2] >> (DIR_BITS * (j % 2))) & 15;
                decoded[j] += tree.cent(DIR_BITS, cell << 4) * router.scales[j];
            }
            let want = dot(&query, &decoded);
            assert!(
                (scores[leaf] - want).abs() < 1e-4,
                "leaf {leaf}: {} vs {want}",
                scores[leaf],
            );
        }
    }

    #[test]
    fn route_returns_the_leaves_of_the_query_group() {
        let dim = 160;
        let groups = 40;
        let per_group = 4;
        let tree = Tree::build();
        let mut rng = Rng::new(11);
        let (centroids, corners) = grouped(&mut rng, dim, groups, per_group);
        let directions = axes(ROUTER_DIRS, dim);
        let mean = vec![0f32; dim];
        let router = Router::build(dim, &centroids, &mean, &directions, &tree).unwrap();
        for (group, corner) in corners.chunks_exact(dim).enumerate() {
            // The exact best leaves by the dot product with the f32 centroids
            let mut exact: Vec<(f32, u32)> = centroids
                .chunks_exact(dim)
                .enumerate()
                .map(|(leaf, centroid)| (dot(corner, centroid), leaf as u32))
                .collect();
            exact.sort_unstable_by(|a, b| b.0.total_cmp(&a.0));
            let mut want: Vec<u32> = exact[..per_group].iter().map(|&(_, leaf)| leaf).collect();
            want.sort_unstable();
            let own: Vec<u32> = (0..per_group)
                .map(|i| (group * per_group + i) as u32)
                .collect();
            assert_eq!(want, own);

            let dots = query_dots(corner, &directions, dim);
            let mut got = router.route(&dots, dot(corner, &mean), per_group);
            got.sort_unstable();
            assert_eq!(got, want, "group {group}");
        }
    }

    #[test]
    fn route_orders_by_score_then_id() {
        let dim = 12;
        let tree = Tree::build();
        let mut rng = Rng::new(3);
        // Every centroid twice: equal codes, equal scores
        let half = uniform(&mut rng, 30 * dim, 2.0);
        let centroids: Vec<f32> = half
            .chunks_exact(dim)
            .flat_map(|centroid| centroid.iter().chain(centroid).copied())
            .collect();
        let directions = axes(dim, dim);
        let mean = uniform(&mut rng, dim, 0.1);
        let router = Router::build(dim, &centroids, &mean, &directions, &tree).unwrap();
        assert_eq!(router.dirs(), dim);
        let query = uniform(&mut rng, dim, 1.0);
        let dots = query_dots(&query, &directions, dim);
        let query_mean_dot = dot(&query, &mean);
        let scores = router.scores(&dots, query_mean_dot);
        let mut order: Vec<u32> = (0..router.leaf_count() as u32).collect();
        order.sort_by(|&a, &b| {
            scores[b as usize]
                .total_cmp(&scores[a as usize])
                .then(a.cmp(&b))
        });
        for probe in [0, 1, 2, 7, 59, 60, 1000] {
            let got = router.route(&dots, query_mean_dot, probe);
            assert_eq!(got, order[..probe.min(order.len())], "probe {probe}");
        }
    }

    #[test]
    fn hot_bytes_round_trip() {
        let tree = Tree::build();
        let mut rng = Rng::new(17);
        // Fewer components than directions with an odd count, and more components
        for (dim, leaf_count) in [(9, 21), (200, 33)] {
            let dirs = dim.min(ROUTER_DIRS);
            let directions = axes(dirs, dim);
            let mean = uniform(&mut rng, dim, 0.1);
            let centroids = uniform(&mut rng, leaf_count * dim, 1.0);
            let router = Router::build(dim, &centroids, &mean, &directions, &tree).unwrap();
            let bytes = router.to_hot_bytes();
            assert_eq!(
                bytes.len(),
                HEADER_BYTES + dirs * 4 + leaf_count * dirs.div_ceil(2),
            );
            let opened = Router::from_hot_bytes(&bytes, dim, leaf_count, &tree).unwrap();
            assert_eq!(opened.to_hot_bytes(), bytes);
            assert_eq!(opened.leaf_count(), leaf_count);
            assert_eq!(opened.ram_bytes(), router.ram_bytes());
            let query = uniform(&mut rng, dim, 1.0);
            let dots = query_dots(&query, &directions, dim);
            let query_mean_dot = dot(&query, &mean);
            assert_eq!(
                opened.route(&dots, query_mean_dot, 5),
                router.route(&dots, query_mean_dot, 5),
            );
            let bits = |scores: Vec<f32>| scores.iter().map(|s| s.to_bits()).collect::<Vec<_>>();
            assert_eq!(
                bits(opened.scores(&dots, query_mean_dot)),
                bits(router.scores(&dots, query_mean_dot)),
            );

            // Sizes and header fields that do not match are refused
            assert!(
                Router::from_hot_bytes(&bytes[..bytes.len() - 1], dim, leaf_count, &tree).is_err()
            );
            assert!(
                Router::from_hot_bytes(&bytes[..HEADER_BYTES - 1], dim, leaf_count, &tree).is_err()
            );
            assert!(Router::from_hot_bytes(&bytes, dim, leaf_count + 1, &tree).is_err());
            // Vectors of another number of coded directions
            assert!(Router::from_hot_bytes(&bytes, 8, leaf_count, &tree).is_err());
            let mut longer = bytes.clone();
            longer.push(0);
            assert!(Router::from_hot_bytes(&longer, dim, leaf_count, &tree).is_err());
            let mut wrong_magic = bytes.clone();
            wrong_magic[0] ^= 1;
            assert!(Router::from_hot_bytes(&wrong_magic, dim, leaf_count, &tree).is_err());
            let mut wrong_scale = bytes.clone();
            wrong_scale[HEADER_BYTES..HEADER_BYTES + 4].copy_from_slice(&f32::NAN.to_le_bytes());
            assert!(Router::from_hot_bytes(&wrong_scale, dim, leaf_count, &tree).is_err());
        }
    }

    #[test]
    fn build_refuses_wrong_sizes() {
        let tree = Tree::build();
        let dim = 16;
        let directions = axes(dim, dim);
        let mean = vec![0f32; dim];
        let centroids = vec![0.5f32; 4 * dim];
        assert!(Router::build(dim, &centroids, &mean, &directions, &tree).is_ok());
        assert!(Router::build(0, &centroids, &mean, &directions, &tree).is_err());
        assert!(Router::build(dim, &centroids[1..], &mean, &directions, &tree).is_err());
        assert!(Router::build(dim, &centroids, &mean[1..], &directions, &tree).is_err());
        assert!(Router::build(dim, &centroids, &mean, &directions[dim..], &tree).is_err());
        // No leaves: an empty table that routes nowhere
        let empty = Router::build(dim, &[], &mean, &directions, &tree).unwrap();
        assert_eq!(empty.leaf_count(), 0);
        assert!(empty.route(&vec![0f32; dim], 0.0, 3).is_empty());
        let bytes = empty.to_hot_bytes();
        assert!(Router::from_hot_bytes(&bytes, dim, 0, &tree).is_ok());
    }

    #[test]
    fn build_does_not_depend_on_threads() {
        let dim = 144;
        let leaf_count = 500;
        let tree = Tree::build();
        let mut rng = Rng::new(23);
        let directions = axes(ROUTER_DIRS, dim);
        let mean = uniform(&mut rng, dim, 0.1);
        let centroids = uniform(&mut rng, leaf_count * dim, 1.0);
        let build = || {
            Router::build(dim, &centroids, &mean, &directions, &tree)
                .unwrap()
                .to_hot_bytes()
        };
        let pool = |threads: usize| {
            rayon::ThreadPoolBuilder::new()
                .num_threads(threads)
                .build()
                .unwrap()
        };
        let single = pool(1).install(build);
        assert_eq!(pool(1).install(build), single);
        assert_eq!(pool(4).install(build), single);
    }
}
