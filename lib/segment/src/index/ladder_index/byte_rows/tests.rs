use super::super::pca::dot;
use super::super::rng::Rng;
use super::*;

fn unit_rows(rng: &mut Rng, count: usize, dim: usize) -> Vec<f32> {
    let mut rows: Vec<f32> = (0..count * dim)
        .map(|_| (0..4).map(|_| rng.unit() as f32 - 0.5).sum())
        .collect();
    for row in rows.chunks_exact_mut(dim) {
        let length = dot(row, row).sqrt();
        row.iter_mut().for_each(|x| *x /= length);
    }
    rows
}

#[test]
fn every_kernel_gives_the_same_integers_and_they_are_close_to_f32() {
    let mut rng = Rng::new(3);
    for dim in [7, 64, 384, 520, 1024] {
        let (na, nb) = (5, 21);
        let rows_a = unit_rows(&mut rng, na, dim);
        let rows_b = unit_rows(&mut rng, nb, dim);
        let (a, b) = (ByteRows::of(&rows_a, dim), ByteRows::of(&rows_b, dim));
        let ids: Vec<u32> = (0..nb as u32).rev().collect();
        let mut want = vec![0f32; na * nb];
        dots_on(
            Kernel::Portable,
            &a,
            Rows::All,
            &b,
            Rows::Of(&ids),
            &mut want,
        );
        for kernel in kernels() {
            let mut got = vec![0f32; na * nb];
            dots_on(kernel, &a, Rows::All, &b, Rows::Of(&ids), &mut got);
            assert_eq!(got, want, "{kernel:?} {dim}");
        }
        for i in 0..na {
            for (j, &r) in ids.iter().enumerate() {
                let r = r as usize;
                let exact = dot(
                    &rows_a[i * dim..(i + 1) * dim],
                    &rows_b[r * dim..(r + 1) * dim],
                );
                let got = want[i * nb + j];
                assert!((got - exact).abs() < 0.01, "{dim}: {got} for {exact}");
            }
        }
    }
}

#[test]
fn extreme_bytes_do_not_overflow() {
    let dim = 1024;
    let rows: Vec<f32> = (0..9 * dim)
        .map(|i| if (i / dim + i) % 2 == 0 { 1.0 } else { -1.0 })
        .collect();
    let b = ByteRows::of(&rows, dim);
    for kernel in kernels() {
        let mut got = vec![0f32; 81];
        dots_on(kernel, &b, Rows::All, &b, Rows::All, &mut got);
        for (at, got) in got.iter().enumerate() {
            let want = if (at / 9 + at % 9) % 2 == 0 {
                1024.0
            } else {
                -1024.0
            };
            assert!((got - want).abs() < 0.1, "{kernel:?}: {got} for {want}");
        }
    }
}

/// Lengths of any size keep their dot products and squared lengths.
#[test]
fn rows_of_any_length() {
    let mut rng = Rng::new(5);
    let dim = 256;
    let unit = unit_rows(&mut rng, 4, dim);
    let lengths = [1e-3f32, 0.5, 30.0, 2e4];
    let rows: Vec<f32> = unit
        .chunks_exact(dim)
        .zip(lengths)
        .flat_map(|(row, length)| row.iter().map(move |x| x * length))
        .collect();
    let b = ByteRows::of(&rows, dim);
    let mut got = vec![0f32; 16];
    dots(&b, Rows::All, &b, Rows::All, &mut got);
    for i in 0..4 {
        let norm = lengths[i] * lengths[i];
        assert!((b.norm(i) - norm).abs() < 0.01 * norm);
        // The same integers, scaled in another order
        assert!((got[i * 4 + i] - b.norm(i)).abs() < 1e-6 * norm);
        for j in 0..4 {
            let exact = dot(&rows[i * dim..(i + 1) * dim], &rows[j * dim..(j + 1) * dim]);
            let bound = 0.01 * lengths[i] * lengths[j];
            assert!((got[i * 4 + j] - exact).abs() < bound);
        }
    }
}

/// Values a storage should not hold do not spoil the other rows.
#[test]
fn broken_values_become_zeros() {
    let dim = 40;
    let mut rows = vec![0.5f32; 4 * dim];
    rows[3] = f32::NAN;
    rows[dim + 3] = f32::INFINITY;
    rows[2 * dim..3 * dim].fill(0.0);
    let b = ByteRows::of(&rows, dim);
    let mut got = vec![0f32; 16];
    dots(&b, Rows::All, &b, Rows::All, &mut got);
    assert!(got.iter().all(|x| x.is_finite()));
    assert!((got[3] - 0.25 * (dim - 1) as f32).abs() < 1e-3);
    assert_eq!((got[7], got[11]), (0.0, 0.0));
}

#[test]
fn sums_of_rows_are_close_to_f32() {
    let mut rng = Rng::new(9);
    let dim = 1024;
    let rows = unit_rows(&mut rng, 10, dim);
    let b = ByteRows::of(&rows, dim);
    let mut acc = vec![0f32; dim];
    (0..10).for_each(|r| b.add_to(r, &mut acc));
    for d in 0..dim {
        let exact: f32 = (0..10).map(|r| rows[r * dim + d]).sum();
        assert!((acc[d] - exact).abs() < 0.01);
    }
}

#[test]
fn argmin_is_the_first_smallest() {
    let mut v: Vec<f32> = (0..100).map(|i| (i as f32 - 60.0).abs()).collect();
    assert_eq!(argmin(&v), (60, 0.0));
    v[7] = 0.0;
    assert_eq!(argmin(&v), (7, 0.0));
    assert_eq!(argmin(&v[..5]), (4, 56.0));
}

#[test]
fn nearest_is_the_argmin_of_the_costs() {
    let mut rng = Rng::new(6);
    let dim = 128;
    let a = ByteRows::of(&unit_rows(&mut rng, 30, dim), dim);
    let b = ByteRows::of(&unit_rows(&mut rng, 45, dim), dim);
    let ids: Vec<u32> = (0..45).rev().step_by(2).collect();
    let bias: Vec<f32> = ids.iter().map(|_| rng.unit() as f32 * 0.1).collect();
    let mut scores = vec![0f32; 30 * ids.len()];
    dots(&a, Rows::All, &b, Rows::Of(&ids), &mut scores);
    let mut best = Vec::new();
    nearest(
        &a,
        Rows::All,
        &b,
        Rows::Of(&ids),
        &bias,
        &mut Vec::new(),
        &mut best,
    );
    for (scores, best) in scores.chunks_exact(ids.len()).zip(&best) {
        let costs: Vec<f32> = scores.iter().zip(&bias).map(|(s, b)| b - 2.0 * s).collect();
        assert_eq!((best.at as usize, best.cost), argmin(&costs));
    }
}
