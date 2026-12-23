use super::super::byte_rows::{BLOCK, Scores};

/// For every point the `keep` smallest of a stream of numbers, with their names. All points share
/// one buffer: a list of its own per point costs more in allocations than the scores do.
#[derive(Default)]
pub struct Smallest {
    keep: usize,
    /// Slots per point: up to `2 keep` numbers wait for a cut, and a block more.
    slots: usize,
    kept: Vec<(f32, u32)>,
    len: Vec<u32>,
    /// Per point: nothing above it is among the smallest.
    limit: Vec<f32>,
}

impl Smallest {
    /// Empty lists of `keep >= 1` numbers for `points` points.
    pub fn reset(&mut self, points: usize, keep: usize) {
        self.keep = keep;
        self.slots = 2 * keep + BLOCK;
        self.kept
            .resize(self.kept.len().max(points * self.slots), (0.0, 0));
        self.len.clear();
        self.len.resize(points, 0);
        self.limit.clear();
        self.limit.resize(points, f32::INFINITY);
    }

    /// Numbers of point `p`; an infinite one is not kept.
    #[inline]
    pub fn offer(&mut self, p: usize, numbers: &Scores, names: &[u32; BLOCK]) {
        let limit = self.limit[p];
        let mut any = false;
        for &x in numbers {
            any |= x < limit;
        }
        if !any {
            return;
        }
        let kept = &mut self.kept[p * self.slots..(p + 1) * self.slots];
        let mut len = self.len[p] as usize;
        for (&x, &name) in numbers.iter().zip(names) {
            // Written always, counted when it is below the limit: no branch to miss
            kept[len] = (x, name);
            len += usize::from(x < limit);
        }
        self.len[p] = len as u32;
        if len >= 2 * self.keep {
            self.cut(p);
        }
    }

    fn cut(&mut self, p: usize) {
        let kept = &mut self.kept[p * self.slots..][..self.len[p] as usize];
        if kept.len() > self.keep {
            kept.select_nth_unstable_by(self.keep - 1, |a, b| {
                a.0.total_cmp(&b.0).then(a.1.cmp(&b.1))
            });
            self.limit[p] = kept[self.keep - 1].0;
            self.len[p] = self.keep as u32;
        }
    }

    /// The smallest numbers of point `p`, in no order.
    pub fn finish(&mut self, p: usize) -> &[(f32, u32)] {
        self.cut(p);
        &self.kept[p * self.slots..][..self.len[p] as usize]
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::rng::Rng;
    use super::*;

    #[test]
    fn a_stream_keeps_its_smallest() {
        let mut rng = Rng::new(12);
        let numbers: Vec<f32> = (0..1000).map(|_| rng.unit() as f32).collect();
        let mut lists = Smallest::default();
        for _ in 0..2 {
            lists.reset(2, 20);
            for (b, block) in numbers.as_chunks::<BLOCK>().0.iter().enumerate() {
                let names = std::array::from_fn(|r| (b * BLOCK + r) as u32);
                lists.offer(1, block, &names);
            }
        }
        let by_number = |a: &(f32, u32), b: &(f32, u32)| a.0.total_cmp(&b.0);
        let mut want: Vec<(f32, u32)> = (0u32..).zip(&numbers).map(|(i, &x)| (x, i)).collect();
        want.sort_by(by_number);
        let mut got = lists.finish(1).to_vec();
        got.sort_by(by_number);
        assert_eq!(got, want[..20]);
        assert!(lists.finish(0).is_empty());
    }
}
