//! Many vectors along many directions at once.

use super::widest::widest;

/// Components taken together: with fewer the sums are loaded and stored more often, with more the
/// rows of the matrix do not fit L1.
const TOGETHER: usize = 8;

/// The directions `d` of a projection `x . d`, component by component.
///
/// A dot product per direction waits for its own additions. This form adds the products of a few
/// components to the sums of all directions, a register of independent sums after the other, and
/// takes half the time.
pub struct Projection {
    /// `dim x count`: row `i` holds component `i` of every direction.
    components: Vec<f32>,
    dim: usize,
    count: usize,
}

impl Projection {
    /// `directions` holds a direction of `dim` components per row.
    pub fn new(directions: &[f32], dim: usize) -> Self {
        let count = directions.len() / dim;
        let mut components = vec![0f32; dim * count];
        for (d, direction) in directions.chunks_exact(dim).enumerate() {
            for (i, &x) in direction.iter().enumerate() {
                components[i * count + d] = x;
            }
        }
        Self {
            components,
            dim,
            count,
        }
    }

    /// Writes `x . d` of every vector `x` of `vectors` along every direction `d` to `out[x * count +
    /// d]`. The matrix is several megabytes and passes once for all the vectors: a few dozen of
    /// them at a time read it from memory less often.
    pub fn project(&self, vectors: &[f32], out: &mut [f32]) {
        assert_eq!(out.len(), vectors.len() / self.dim * self.count);
        out.fill(0.0);
        add_products(vectors, &self.components, self.dim, self.count, out);
    }
}

widest! {
    fn add_products(
        vectors: &[f32],
        components: &[f32],
        dim: usize,
        count: usize,
        out: &mut [f32],
    ) = add_products_body
}

#[inline(always)]
fn add_products_body(
    vectors: &[f32],
    components: &[f32],
    dim: usize,
    count: usize,
    out: &mut [f32],
) {
    for (block, rows) in components.chunks(TOGETHER * count).enumerate() {
        let first = block * TOGETHER;
        for (x, out) in vectors.chunks_exact(dim).zip(out.chunks_exact_mut(count)) {
            if rows.len() == TOGETHER * count {
                let y: [&[f32]; TOGETHER] =
                    std::array::from_fn(|k| &rows[k * count..(k + 1) * count]);
                let x: [f32; TOGETHER] = std::array::from_fn(|k| x[first + k]);
                add_eight(x, y, out);
            } else {
                for (&x, y) in x[first..].iter().zip(rows.chunks_exact(count)) {
                    out.iter_mut().zip(y).for_each(|(o, y)| *o += x * y);
                }
            }
        }
    }
}

#[inline(always)]
fn add_eight(x: [f32; TOGETHER], y: [&[f32]; TOGETHER], out: &mut [f32]) {
    // Zipped slices and not a loop over `k`: the compiler vectorizes only this form
    let [y0, y1, y2, y3, y4, y5, y6, y7] = y;
    let first = y0.iter().zip(y1).zip(y2).zip(y3);
    let second = y4.iter().zip(y5).zip(y6).zip(y7);
    for ((o, (((a, b), c), d)), (((e, f), g), h)) in out.iter_mut().zip(first).zip(second) {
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
}

#[cfg(test)]
mod tests {
    use super::super::pca::dot;
    use super::super::rng::Rng;
    use super::*;

    #[test]
    fn projections_are_the_dot_products() {
        let mut rng = Rng::new(5);
        for (dim, count, vectors) in [(3, 3, 2), (43, 7, 5), (128, 128, 9)] {
            let mut matrix = |rows: usize| -> Vec<f32> {
                (0..rows * dim).map(|_| rng.unit() as f32 - 0.5).collect()
            };
            let (x, directions) = (matrix(vectors), matrix(count));
            let mut got = vec![1f32; vectors * count];
            Projection::new(&directions, dim).project(&x, &mut got);
            for (x, got) in x.chunks_exact(dim).zip(got.chunks_exact(count)) {
                for (direction, got) in directions.chunks_exact(dim).zip(got) {
                    assert!((got - dot(x, direction)).abs() < 1e-5);
                }
            }
        }
    }
}
