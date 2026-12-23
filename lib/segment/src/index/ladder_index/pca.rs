//! Mean and principal directions of a sample of the base (prototype: `tools/prep.py`, 300,000
//! rows, `numpy.linalg.eigh`). The codes along principal directions need every direction and its
//! variance (prototype: `ladder_pca::schedule`), so the whole covariance is decomposed: Householder
//! reduction to tridiagonal form and the implicit QL algorithm (EISPACK `tred2` / `tql2`).

use rayon::prelude::*;

use super::rng::Rng;

pub struct Pca {
    pub mean: Vec<f32>,
    /// All `dim` unit directions, `dim x dim`, by descending variance.
    pub dirs: Vec<f32>,
    /// Their variances over the sample.
    pub eig: Vec<f64>,
}

/// Rows of a sample block for the covariance.
const BLOCK: usize = 256;

/// Dot product. Sixteen independent accumulators so the compiler vectorizes the loop.
pub fn dot(a: &[f32], b: &[f32]) -> f32 {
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

/// Mean and principal directions of a sample of `sample` of the `count` vectors of `dim`
/// components; `vector(i, out)` writes vector `i` to `out`.
pub fn pca(
    dim: usize,
    count: usize,
    vector: &(impl Fn(usize, &mut [f32]) + Sync),
    sample: usize,
    seed: u64,
) -> Pca {
    let ids = sample_ids(count, sample, seed);
    let m = ids.len();
    // mean
    let sums: Vec<f64> = ids
        .par_chunks(BLOCK)
        .fold(
            || vec![0f64; dim],
            |mut acc, chunk| {
                let mut v = vec![0f32; dim];
                for &id in chunk {
                    vector(id as usize, &mut v);
                    acc.iter_mut()
                        .zip(&v)
                        .for_each(|(a, &x)| *a += f64::from(x));
                }
                acc
            },
        )
        .reduce(
            || vec![0f64; dim],
            |mut a, b| {
                a.iter_mut().zip(&b).for_each(|(x, y)| *x += y);
                a
            },
        );
    let mean: Vec<f32> = sums.iter().map(|s| (s / m as f64) as f32).collect();
    // covariance, lower triangle: per block, columns of the centered block, dot products of pairs
    let cov: Vec<f64> = ids
        .par_chunks(BLOCK)
        .fold(
            || vec![0f64; dim * dim],
            |mut acc, chunk| {
                let rows = chunk.len();
                let mut cols = vec![0f32; dim * rows];
                let mut v = vec![0f32; dim];
                for (r, &id) in chunk.iter().enumerate() {
                    vector(id as usize, &mut v);
                    for c in 0..dim {
                        cols[c * rows + r] = v[c] - mean[c];
                    }
                }
                for i in 0..dim {
                    let ci = &cols[i * rows..(i + 1) * rows];
                    for j in 0..=i {
                        acc[i * dim + j] += f64::from(dot(ci, &cols[j * rows..(j + 1) * rows]));
                    }
                }
                acc
            },
        )
        .reduce(
            || vec![0f64; dim * dim],
            |mut a, b| {
                a.iter_mut().zip(&b).for_each(|(x, y)| *x += y);
                a
            },
        );
    let mut c = vec![0f64; dim * dim];
    for i in 0..dim {
        for j in 0..=i {
            let v = cov[i * dim + j] / m as f64;
            c[i * dim + j] = v;
            c[j * dim + i] = v;
        }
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
        eig.push(vals[col].max(0.0));
    }
    Pca { mean, dirs, eig }
}

/// Eigen-decomposition of a symmetric `m x m` matrix by cyclic Jacobi: (eigenvalues, eigenvectors
/// as the columns of a row-major `m x m` matrix).
pub fn jacobi(mut a: Vec<f64>, m: usize) -> (Vec<f64>, Vec<f64>) {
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

/// Eigen-decomposition of a symmetric `n x n` matrix (row-major, consumed): (eigenvalues,
/// eigenvectors as the columns of a row-major `n x n` matrix), in no particular order. EISPACK's
/// `tred2` and `tql2` as in JAMA.
#[allow(clippy::needless_range_loop)] // index form of the EISPACK code
pub fn eigh(a: Vec<f64>, n: usize) -> (Vec<f64>, Vec<f64>) {
    assert_eq!(a.len(), n * n);
    if n == 0 {
        return (Vec::new(), Vec::new());
    }
    let mut v = a;
    let mut d = vec![0f64; n];
    let mut e = vec![0f64; n];
    // tred2: Householder reduction to tridiagonal form
    for j in 0..n {
        d[j] = v[(n - 1) * n + j];
    }
    for i in (1..n).rev() {
        let mut scale = 0f64;
        let mut h = 0f64;
        for k in 0..i {
            scale += d[k].abs();
        }
        if scale == 0.0 {
            e[i] = d[i - 1];
            for j in 0..i {
                d[j] = v[(i - 1) * n + j];
                v[i * n + j] = 0.0;
                v[j * n + i] = 0.0;
            }
        } else {
            for k in 0..i {
                d[k] /= scale;
                h += d[k] * d[k];
            }
            let mut f = d[i - 1];
            let mut g = h.sqrt();
            if f > 0.0 {
                g = -g;
            }
            e[i] = scale * g;
            h -= f * g;
            d[i - 1] = f - g;
            for x in e.iter_mut().take(i) {
                *x = 0.0;
            }
            for j in 0..i {
                f = d[j];
                v[j * n + i] = f;
                g = e[j] + v[j * n + j] * f;
                for k in j + 1..i {
                    g += v[k * n + j] * d[k];
                    e[k] += v[k * n + j] * f;
                }
                e[j] = g;
            }
            f = 0.0;
            for j in 0..i {
                e[j] /= h;
                f += e[j] * d[j];
            }
            let hh = f / (h + h);
            for j in 0..i {
                e[j] -= hh * d[j];
            }
            for j in 0..i {
                f = d[j];
                g = e[j];
                for k in j..i {
                    v[k * n + j] -= f * e[k] + g * d[k];
                }
                d[j] = v[(i - 1) * n + j];
                v[i * n + j] = 0.0;
            }
        }
        d[i] = h;
    }
    for i in 0..n - 1 {
        v[(n - 1) * n + i] = v[i * n + i];
        v[i * n + i] = 1.0;
        let h = d[i + 1];
        if h != 0.0 {
            for k in 0..=i {
                d[k] = v[k * n + i + 1] / h;
            }
            for j in 0..=i {
                let mut g = 0f64;
                for k in 0..=i {
                    g += v[k * n + i + 1] * v[k * n + j];
                }
                for k in 0..=i {
                    v[k * n + j] -= g * d[k];
                }
            }
        }
        for k in 0..=i {
            v[k * n + i + 1] = 0.0;
        }
    }
    for j in 0..n {
        d[j] = v[(n - 1) * n + j];
        v[(n - 1) * n + j] = 0.0;
    }
    v[(n - 1) * n + n - 1] = 1.0;
    e[0] = 0.0;

    // tql2: implicit QL on the tridiagonal matrix; the rotations act on the columns of `v`, so they
    // run on its transpose `w` (row `i` = column `i`), contiguous in memory
    let mut w = vec![0f64; n * n];
    for i in 0..n {
        for k in 0..n {
            w[i * n + k] = v[k * n + i];
        }
    }
    drop(v);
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
    use super::*;

    fn gaussian(rng: &mut Rng) -> f32 {
        let (u, v) = (rng.unit(), rng.unit());
        ((-2.0 * u.ln()).sqrt() * (2.0 * std::f64::consts::PI * v).cos()) as f32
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
        let center: Vec<f32> = (0..dim).map(|_| gaussian(&mut rng)).collect();
        let sd: Vec<f32> = (0..dim).map(|c| 1.0 / (1.0 + c as f32)).collect();
        let data: Vec<f32> = (0..count * dim)
            .map(|j| center[j % dim] + sd[j % dim] * gaussian(&mut rng))
            .collect();
        let vector = |i: usize, out: &mut [f32]| out.copy_from_slice(&data[i * dim..(i + 1) * dim]);
        for sample in [count, 1500] {
            let found = pca(dim, count, &vector, sample, 3);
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
