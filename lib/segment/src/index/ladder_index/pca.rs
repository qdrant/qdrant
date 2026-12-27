//! Mean and principal directions of a sample of the base. The codes along principal directions need
//! every direction and its variance, so the whole covariance is decomposed: Householder
//! reduction to tridiagonal form and the implicit QL algorithm (EISPACK `tred2` / `tql2`).

use rayon::prelude::*;

use super::points::Points;
use super::rng::Rng;
use super::widest::widest;

pub struct Pca {
    pub mean: Vec<f32>,
    /// All `dim` unit directions, `dim x dim`, by descending variance.
    pub dirs: Vec<f32>,
    /// Their variances over the sample.
    pub eig: Vec<f64>,
}

/// Rows of a sample block for the covariance.
const BLOCK: usize = 768;

widest! {
    /// Dot product. Sixteen independent accumulators so the compiler vectorizes the loop.
    pub fn dot(a: &[f32], b: &[f32]) -> f32 = dot_body
}

#[inline(always)]
fn dot_body(a: &[f32], b: &[f32]) -> f32 {
    debug_assert_eq!(a.len(), b.len());
    let mut acc = [0f32; 16];
    let (ca, ra) = a.as_chunks::<16>();
    let (cb, rb) = b.as_chunks::<16>();
    for (x, y) in ca.iter().zip(cb) {
        for i in 0..16 {
            acc[i] += x[i] * y[i];
        }
    }
    let mut sum: f32 = acc.iter().sum();
    for (x, y) in ra.iter().zip(rb) {
        sum += x * y;
    }
    sum
}

/// `count` distinct ids in `0..n`, ascending (all when `count >= n`).
pub fn sample_ids(n: usize, count: usize, seed: u64) -> Vec<u32> {
    if count >= n {
        return (0..n as u32).collect();
    }
    // Floyd's algorithm
    let mut rng = Rng::new(seed);
    let mut chosen = std::collections::HashSet::with_capacity(count);
    for j in (n - count)..n {
        let t = rng.below(j as u64 + 1) as u32;
        if !chosen.insert(t) {
            chosen.insert(j as u32);
        }
    }
    let mut ids: Vec<u32> = chosen.into_iter().collect();
    ids.sort_unstable();
    ids
}

widest! {
    /// Adds the products `x_i x_j`, `j <= i`, of every row `x` of `rows` to `out[i * dim + j]`. A
    /// tile of rows stays in L2 and goes over `out` once; a row of `out` takes eight rows at a time.
    fn add_products(rows: &[f32], dim: usize, out: &mut [f32]) = add_products_body
}

#[inline(always)]
fn add_products_body(rows: &[f32], dim: usize, out: &mut [f32]) {
    const TOGETHER: usize = 8;
    const TILE: usize = 48;
    for tile in rows.chunks(TILE * dim) {
        for (i, out) in out.chunks_exact_mut(dim).enumerate() {
            let out = &mut out[..=i];
            for group in tile.chunks(TOGETHER * dim) {
                if group.len() == TOGETHER * dim {
                    let y: [&[f32]; TOGETHER] =
                        std::array::from_fn(|k| &group[k * dim..=k * dim + i]);
                    let x: [f32; TOGETHER] = std::array::from_fn(|k| y[k][i]);
                    // Zipped slices and not a loop over `k`: the compiler vectorizes only this form
                    let [y0, y1, y2, y3, y4, y5, y6, y7] = y;
                    let first = y0.iter().zip(y1).zip(y2).zip(y3);
                    let second = y4.iter().zip(y5).zip(y6).zip(y7);
                    for ((o, (((a, b), c), d)), (((e, f), g), h)) in
                        out.iter_mut().zip(first).zip(second)
                    {
                        *o = *o
                            + x[0] * a
                            + x[1] * b
                            + x[2] * c
                            + x[3] * d
                            + x[4] * e
                            + x[5] * f
                            + x[6] * g
                            + x[7] * h;
                    }
                } else {
                    for row in group.chunks_exact(dim) {
                        let x = row[i];
                        out.iter_mut().zip(row).for_each(|(o, y)| *o += x * y);
                    }
                }
            }
        }
    }
}

widest! {
    fn add_f64(acc: &mut [f64], part: &[f32]) = add_f64_body
}

#[inline(always)]
fn add_f64_body(acc: &mut [f64], part: &[f32]) {
    acc.iter_mut()
        .zip(part)
        .for_each(|(a, &p)| *a += f64::from(p));
}

/// The sum of `part(i)` for `i` in `0..parts`, added in the order of `i`. Which thread adds what
/// would change the last bits of a float sum, and a build has to give the same files every time.
/// Holds one part per thread in memory at a time.
pub fn sum_in_order(parts: usize, part: impl Fn(usize) -> Vec<f64> + Sync) -> Vec<f64> {
    let mut sum: Vec<f64> = Vec::new();
    let together = rayon::current_num_threads().max(1);
    for first in (0..parts).step_by(together) {
        let done: Vec<Vec<f64>> = (first..(first + together).min(parts))
            .into_par_iter()
            .map(&part)
            .collect();
        for part in done {
            if sum.is_empty() {
                sum = part;
            } else {
                sum.iter_mut().zip(&part).for_each(|(s, p)| *s += p);
            }
        }
    }
    sum
}

/// The squared length of a point is at most this many times the median one, or it has no say in the
/// directions.
const LONGEST: f32 = 1e4;

/// Reads a point; `false` for one longer than `longest` squared, or with a value that is not a finite
/// number.
fn read_usual(points: &impl Points, id: u32, longest: f32, out: &mut [f32]) -> bool {
    points.read(id as usize, out);
    dot(out, out) <= longest
}

/// The median squared length of the points of a part of the sample `ids`, if it is a positive number.
fn median_length(points: &impl Points, ids: &[u32]) -> Option<f32> {
    const LENGTHS: usize = 1_000;
    let mut vector = vec![0f32; points.dim()];
    let mut lengths: Vec<f32> = ids
        .iter()
        .step_by(ids.len().div_ceil(LENGTHS).max(1))
        .map(|&id| {
            points.read(id as usize, &mut vector);
            dot(&vector, &vector)
        })
        .filter(|length| length.is_finite())
        .collect();
    lengths.sort_unstable_by(f32::total_cmp);
    let median = lengths.get(lengths.len() / 2).copied();
    median.filter(|&median| median > 0.0)
}

/// Mean and principal directions of a sample of `sample` of the points. Points with values that are
/// not finite numbers are left out, and those many times longer than the others: one of them would
/// spoil every direction.
pub fn pca(points: &impl Points, sample: usize, seed: u64) -> Pca {
    /// Parts of the sample with a sum of their own: a covariance of `f64` each.
    const PARTS: usize = 32;
    let dim = points.dim();
    let ids = sample_ids(points.count(), sample, seed);
    // Rows are divided by the usual length of a point: the sums of the squares of large values do not fit
    // `f32`
    let (longest, unit) = match median_length(points, &ids) {
        Some(median) => ((LONGEST * median).min(f32::MAX), median.sqrt()),
        None => (f32::MAX, 1.0),
    };
    let parts: Vec<&[u32]> = ids
        .chunks(ids.len().div_ceil(PARTS).next_multiple_of(BLOCK).max(1))
        .collect();
    let sums = sum_in_order(parts.len(), |part| {
        // The sums of the components, then the number of points
        let mut acc = vec![0f64; dim + 1];
        let mut v = vec![0f32; dim];
        for &id in parts[part] {
            if read_usual(points, id, longest, &mut v) {
                add_f64(&mut acc[..dim], &v);
                acc[dim] += 1.0;
            }
        }
        acc
    });
    let count = sums[dim].max(1.0);
    let mean: Vec<f32> = sums[..dim].iter().map(|s| (s / count) as f32).collect();
    // Covariance, lower triangle: a block of centered rows adds its products to an f32 matrix
    let cov = sum_in_order(parts.len(), |part| {
        let mut acc = vec![0f64; dim * dim];
        let mut products = vec![0f32; dim * dim];
        let mut rows = vec![0f32; BLOCK * dim];
        for ids in parts[part].chunks(BLOCK) {
            for (&id, row) in ids.iter().zip(rows.chunks_exact_mut(dim)) {
                if read_usual(points, id, longest, row) {
                    row.iter_mut()
                        .zip(&mean)
                        .for_each(|(x, m)| *x = (*x - m) / unit);
                } else {
                    row.fill(0.0);
                }
            }
            products.fill(0.0);
            add_products(&rows[..ids.len() * dim], dim, &mut products);
            add_f64(&mut acc, &products);
        }
        acc
    });
    let mut c = vec![0f64; dim * dim];
    for i in 0..dim {
        for j in 0..=i {
            let v = cov[i * dim + j] / count;
            c[i * dim + j] = v;
            c[j * dim + i] = v;
        }
    }
    if c.iter().any(|x| !x.is_finite()) {
        // The squares of the values do not fit f32. The axes are as good as any directions, and the
        // iterations of `eigh` would not end
        c.fill(0.0);
    }
    let (vals, vecs) = eigh(c, dim);
    let mut order: Vec<usize> = (0..dim).collect();
    order.sort_by(|&x, &y| vals[y].total_cmp(&vals[x]).then(x.cmp(&y)));
    let mut dirs = vec![0f32; dim * dim];
    let mut eig = Vec::with_capacity(dim);
    for (r, &col) in order.iter().enumerate() {
        let d: Vec<f64> = (0..dim).map(|i| vecs[i * dim + col]).collect();
        let norm = d.iter().map(|v| v * v).sum::<f64>().sqrt().max(1e-300);
        // sign fixed so the largest component is positive
        let big = d
            .iter()
            .copied()
            .fold(0f64, |a, v| if v.abs() > a.abs() { v } else { a });
        let sign = if big < 0.0 { -1.0 } else { 1.0 };
        for (o, v) in dirs[r * dim..(r + 1) * dim].iter_mut().zip(&d) {
            *o = (sign * v / norm) as f32;
        }
        eig.push(vals[col].max(0.0) * f64::from(unit).powi(2));
    }
    Pca { mean, dirs, eig }
}

/// Eigen-decomposition of a symmetric `m x m` matrix by cyclic Jacobi: (eigenvalues, eigenvectors
/// as the columns of a row-major `m x m` matrix).
#[cfg(test)]
fn jacobi(mut a: Vec<f64>, m: usize) -> (Vec<f64>, Vec<f64>) {
    let mut v = vec![0f64; m * m];
    for i in 0..m {
        v[i * m + i] = 1.0;
    }
    for _sweep in 0..100 {
        let off: f64 = (0..m)
            .flat_map(|i| (0..m).filter(move |&j| j != i).map(move |j| (i, j)))
            .map(|(i, j)| a[i * m + j] * a[i * m + j])
            .sum();
        let total: f64 = a.iter().map(|x| x * x).sum();
        if off <= 1e-24 * total.max(1e-300) {
            break;
        }
        for p in 0..m {
            for q in p + 1..m {
                let apq = a[p * m + q];
                if apq.abs() < 1e-300 {
                    continue;
                }
                let (app, aqq) = (a[p * m + p], a[q * m + q]);
                let theta = (aqq - app) / (2.0 * apq);
                let t = theta.signum() / (theta.abs() + (theta * theta + 1.0).sqrt());
                let t = if theta == 0.0 { 1.0 } else { t };
                let cs = 1.0 / (t * t + 1.0).sqrt();
                let sn = t * cs;
                for k in 0..m {
                    let (akp, akq) = (a[k * m + p], a[k * m + q]);
                    a[k * m + p] = cs * akp - sn * akq;
                    a[k * m + q] = sn * akp + cs * akq;
                }
                for k in 0..m {
                    let (apk, aqk) = (a[p * m + k], a[q * m + k]);
                    a[p * m + k] = cs * apk - sn * aqk;
                    a[q * m + k] = sn * apk + cs * aqk;
                }
                for k in 0..m {
                    let (vkp, vkq) = (v[k * m + p], v[k * m + q]);
                    v[k * m + p] = cs * vkp - sn * vkq;
                    v[k * m + q] = sn * vkp + cs * vkq;
                }
            }
        }
    }
    ((0..m).map(|i| a[i * m + i]).collect(), v)
}

widest! {
    /// Eigen-decomposition of a symmetric `n x n` matrix: (eigenvalues, unit eigenvectors as the
    /// columns of a row-major `n x n` matrix). Householder reduction to tridiagonal form and the
    /// implicit QL algorithm (EISPACK `tred2` / `tql2`). Both work on columns, so the matrix is held
    /// transposed: column `j` is `w[j * n..(j + 1) * n]`.
    pub fn eigh(a: Vec<f64>, n: usize) -> (Vec<f64>, Vec<f64>) = eigh_body
}

/// Dot product with eight accumulators, so the compiler vectorizes the loop.
#[inline(always)]
fn dot64(a: &[f64], b: &[f64]) -> f64 {
    let mut acc = [0f64; 8];
    let (ca, ra) = a.as_chunks::<8>();
    let (cb, rb) = b.as_chunks::<8>();
    for (x, y) in ca.iter().zip(cb) {
        for i in 0..8 {
            acc[i] += x[i] * y[i];
        }
    }
    acc.iter().sum::<f64>() + ra.iter().zip(rb).map(|(x, y)| x * y).sum::<f64>()
}

#[inline(always)]
fn eigh_body(a: Vec<f64>, n: usize) -> (Vec<f64>, Vec<f64>) {
    assert_eq!(a.len(), n * n);
    if n == 0 {
        return (Vec::new(), Vec::new());
    }
    // a symmetric matrix is its own transpose
    let mut w = a;
    let mut d = vec![0f64; n];
    let mut e = vec![0f64; n];
    // tred2: Householder reduction to tridiagonal form
    for j in 0..n {
        d[j] = w[j * n + n - 1];
    }
    for i in (1..n).rev() {
        let mut h = 0f64;
        let scale: f64 = d[..i].iter().map(|x| x.abs()).sum();
        if scale == 0.0 {
            e[i] = d[i - 1];
            for j in 0..i {
                d[j] = w[j * n + i - 1];
                w[j * n + i] = 0.0;
                w[i * n + j] = 0.0;
            }
        } else {
            for x in &mut d[..i] {
                *x /= scale;
                h += *x * *x;
            }
            let f = d[i - 1];
            let g = if f > 0.0 { -h.sqrt() } else { h.sqrt() };
            e[i] = scale * g;
            h -= f * g;
            d[i - 1] = f - g;
            e[..i].fill(0.0);
            for j in 0..i {
                let f = d[j];
                w[i * n + j] = f;
                let col = &w[j * n + j + 1..j * n + i];
                e[j] += w[j * n + j] * f + dot64(col, &d[j + 1..i]);
                e[j + 1..i]
                    .iter_mut()
                    .zip(col)
                    .for_each(|(e, c)| *e += c * f);
            }
            for x in &mut e[..i] {
                *x /= h;
            }
            let hh = dot64(&e[..i], &d[..i]) / (h + h);
            e[..i]
                .iter_mut()
                .zip(&d[..i])
                .for_each(|(e, d)| *e -= hh * d);
            for j in 0..i {
                let (f, g) = (d[j], e[j]);
                let col = &mut w[j * n + j..j * n + i];
                for ((c, e), d) in col.iter_mut().zip(&e[j..i]).zip(&d[j..i]) {
                    *c -= f * e + g * d;
                }
                d[j] = w[j * n + i - 1];
                w[j * n + i] = 0.0;
            }
        }
        d[i] = h;
    }
    for i in 0..n - 1 {
        w[i * n + n - 1] = w[i * n + i];
        w[i * n + i] = 1.0;
        let h = d[i + 1];
        let (done, rest) = w.split_at_mut((i + 1) * n);
        let next = &mut rest[..=i];
        if h != 0.0 {
            d[..=i]
                .iter_mut()
                .zip(next.iter())
                .for_each(|(d, x)| *d = x / h);
            for col in done.chunks_exact_mut(n) {
                let col = &mut col[..=i];
                let g = dot64(next, col);
                col.iter_mut().zip(&d[..=i]).for_each(|(c, d)| *c -= g * d);
            }
        }
        next.fill(0.0);
    }
    for j in 0..n {
        d[j] = w[j * n + n - 1];
        w[j * n + n - 1] = 0.0;
    }
    w[n * n - 1] = 1.0;
    e[0] = 0.0;

    // tql2: implicit QL on the tridiagonal matrix; the rotations act on the columns
    for i in 1..n {
        e[i - 1] = e[i];
    }
    e[n - 1] = 0.0;
    let mut f = 0f64;
    let mut tst1 = 0f64;
    let eps = f64::EPSILON;
    for l in 0..n {
        tst1 = tst1.max(d[l].abs() + e[l].abs());
        let mut m = l;
        while m < n {
            if e[m].abs() <= eps * tst1 {
                break;
            }
            m += 1;
        }
        if m > l {
            loop {
                let mut g = d[l];
                let mut p = (d[l + 1] - g) / (2.0 * e[l]);
                let mut r = p.hypot(1.0);
                if p < 0.0 {
                    r = -r;
                }
                d[l] = e[l] / (p + r);
                d[l + 1] = e[l] * (p + r);
                let dl1 = d[l + 1];
                let mut h = g - d[l];
                for x in d.iter_mut().skip(l + 2) {
                    *x -= h;
                }
                f += h;
                p = d[m];
                let mut c = 1f64;
                let mut c2 = c;
                let mut c3 = c;
                let el1 = e[l + 1];
                let mut s = 0f64;
                let mut s2 = 0f64;
                for i in (l..m).rev() {
                    c3 = c2;
                    c2 = c;
                    s2 = s;
                    g = c * e[i];
                    h = c * p;
                    r = p.hypot(e[i]);
                    e[i + 1] = s * r;
                    s = e[i] / r;
                    c = p / r;
                    p = c * d[i] - s * g;
                    d[i + 1] = h + s * (c * g + s * d[i]);
                    let (lo, hi) = w.split_at_mut((i + 1) * n);
                    let (col_i, col_i1) = (&mut lo[i * n..], &mut hi[..n]);
                    for (a, b) in col_i.iter_mut().zip(col_i1.iter_mut()) {
                        let t = *b;
                        *b = s * *a + c * t;
                        *a = c * *a - s * t;
                    }
                }
                p = -s * s2 * c3 * el1 * e[l] / dl1;
                e[l] = s * p;
                d[l] = c * p;
                if e[l].abs() <= eps * tst1 {
                    break;
                }
            }
        }
        d[l] += f;
        e[l] = 0.0;
    }
    let mut vecs = vec![0f64; n * n];
    for i in 0..n {
        for k in 0..n {
            vecs[k * n + i] = w[i * n + k];
        }
    }
    (d, vecs)
}

#[cfg(test)]
mod tests {
    use super::super::points::Matrix;
    use super::super::rng::gaussian;
    use super::*;

    #[test]
    fn products_of_rows_are_the_covariance_sums() {
        let (dim, n) = (40, 61);
        let mut rng = Rng::new(2);
        let rows: Vec<f32> = (0..n * dim).map(|_| rng.unit() as f32 - 0.5).collect();
        let mut out = vec![0f32; dim * dim];
        add_products(&rows, dim, &mut out);
        for i in 0..dim {
            for j in 0..dim {
                let want: f32 = if j <= i {
                    rows.chunks_exact(dim).map(|r| r[i] * r[j]).sum()
                } else {
                    0.0
                };
                assert!((out[i * dim + j] - want).abs() < 1e-5);
            }
        }
    }

    #[test]
    fn sample_ids_are_distinct_and_ascending() {
        assert_eq!(sample_ids(5, 5, 1), vec![0, 1, 2, 3, 4]);
        assert_eq!(sample_ids(5, 9, 1), vec![0, 1, 2, 3, 4]);
        for (n, count) in [(10usize, 1usize), (10, 9), (1000, 37), (100_000, 2000)] {
            let ids = sample_ids(n, count, 7);
            assert_eq!(ids.len(), count);
            assert!(ids.windows(2).all(|w| w[0] < w[1]));
            assert!(ids.iter().all(|&i| (i as usize) < n));
            assert_eq!(ids, sample_ids(n, count, 7));
        }
    }

    /// Points spread along the coordinate axes with decaying variance around a shifted center:
    /// the directions are the axes in order, the variances those of the sample.
    #[test]
    fn pca_finds_the_axes() {
        let (dim, count) = (8usize, 4000usize);
        let mut rng = Rng::new(21);
        let center: Vec<f32> = (0..dim).map(|_| gaussian(&mut rng) as f32).collect();
        let sd: Vec<f32> = (0..dim).map(|c| 1.0 / (1.0 + c as f32)).collect();
        let data: Vec<f32> = (0..count * dim)
            .map(|j| center[j % dim] + sd[j % dim] * gaussian(&mut rng) as f32)
            .collect();
        let points = Matrix { dim, rows: &data };
        for sample in [count, 1500] {
            let found = pca(&points, sample, 3);
            assert_eq!(
                (found.mean.len(), found.dirs.len(), found.eig.len()),
                (dim, dim * dim, dim)
            );
            assert!(found.eig.windows(2).all(|w| w[0] >= w[1]));
            for r in 0..dim {
                let d = &found.dirs[r * dim..(r + 1) * dim];
                assert!(
                    (found.mean[r] - center[r]).abs() < 0.1 * sd[r] + 1e-3,
                    "sample {sample}: mean {r}"
                );
                assert!(d[r] > 0.97, "sample {sample}: direction {r} is {d:?}");
                let want = f64::from(sd[r] * sd[r]);
                assert!(
                    (found.eig[r] - want).abs() < 0.15 * want,
                    "sample {sample}: variance {r} is {}, want {want}",
                    found.eig[r]
                );
                for other in 0..dim {
                    let dots = f64::from(dot(d, &found.dirs[other * dim..(other + 1) * dim]));
                    assert!((dots - if other == r { 1.0 } else { 0.0 }).abs() < 1e-5);
                }
            }
        }
    }

    /// A row that is nothing like the others changes neither the directions nor the variances.
    #[test]
    fn a_huge_row_does_not_count() {
        let (dim, count) = (8usize, 3000usize);
        let mut rng = Rng::new(22);
        let mut data: Vec<f32> = (0..count * dim)
            .map(|j| gaussian(&mut rng) as f32 / (1.0 + (j % dim) as f32))
            .collect();
        for huge in [1e6f32, 1e20, f32::INFINITY, f32::NAN] {
            data[17 * dim..18 * dim].fill(huge);
            let found = pca(&Matrix { dim, rows: &data }, count, 3);
            for r in 0..dim {
                let want = 1.0 / (1.0 + r as f64).powi(2);
                assert!(
                    (found.eig[r] - want).abs() < 0.2 * want,
                    "{huge}: {:?}",
                    found.eig
                );
                assert!(found.dirs[r * dim + r] > 0.97, "{huge}: direction {r}");
            }
        }
    }

    #[test]
    fn jacobi_diagonalizes() {
        let m = 5;
        let mut a = vec![0f64; m * m];
        let mut rng = Rng::new(9);
        for i in 0..m {
            for j in 0..=i {
                let v = rng.unit() - 0.5;
                a[i * m + j] = v;
                a[j * m + i] = v;
            }
        }
        let (vals, vecs) = jacobi(a.clone(), m);
        for col in 0..m {
            let x: Vec<f64> = (0..m).map(|i| vecs[i * m + col]).collect();
            for i in 0..m {
                let ax: f64 = (0..m).map(|j| a[i * m + j] * x[j]).sum();
                assert!((ax - vals[col] * x[i]).abs() < 1e-9);
            }
        }
    }

    #[test]
    fn eigh_matches_jacobi() {
        for &m in &[1usize, 2, 7, 40] {
            let mut a = vec![0f64; m * m];
            let mut rng = Rng::new(m as u64 + 3);
            for i in 0..m {
                for j in 0..=i {
                    let v = rng.unit() - 0.5;
                    a[i * m + j] = v;
                    a[j * m + i] = v;
                }
            }
            let (vals, vecs) = eigh(a.clone(), m);
            for col in 0..m {
                let x: Vec<f64> = (0..m).map(|i| vecs[i * m + col]).collect();
                let norm: f64 = x.iter().map(|v| v * v).sum();
                assert!((norm - 1.0).abs() < 1e-9);
                for i in 0..m {
                    let ax: f64 = (0..m).map(|j| a[i * m + j] * x[j]).sum();
                    assert!((ax - vals[col] * x[i]).abs() < 1e-9, "m {m} col {col}");
                }
            }
            let (mut want, _) = jacobi(a, m);
            let mut got = vals.clone();
            want.sort_by(f64::total_cmp);
            got.sort_by(f64::total_cmp);
            for (g, w) in got.iter().zip(&want) {
                assert!((g - w).abs() < 1e-9);
            }
        }
    }
}
