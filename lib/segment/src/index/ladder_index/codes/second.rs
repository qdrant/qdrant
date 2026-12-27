use super::{Coder, Field, QueryCodes, cent_offset};

const BYTE_VALUES: usize = 256;

/// The estimates a query gives to points by their codes of both stages.
///
/// The value of a direction depends on its bits in both records. For most directions it is a sum of
/// a part for each: for those with bits in one record alone, and for those with one bit in each, as
/// the codebook is symmetric. These parts are summed by the byte. The other directions are looked up
/// one by one.
pub struct SecondStage {
    base: f32,
    /// Per record and byte of it, the sum of the parts for every value of the byte.
    tables: [Vec<[f32; BYTE_VALUES]>; 2],
    joint: Vec<Joint>,
    /// The values of the directions of `joint`.
    values: Vec<f32>,
}

/// A direction whose bits tell its value together.
struct Joint {
    /// Its bits in the two records.
    fields: [Field; 2],
    /// The place of its first value in [`SecondStage::values`].
    values: u32,
}

impl Coder {
    /// The estimates of a query by the codes of both stages.
    pub fn second_stage(&self, query: &QueryCodes) -> SecondStage {
        let mut fields: Vec<[Field; 2]> = (0..self.coded())
            .map(|dir| {
                let nothing = Field {
                    dir: dir as u16,
                    bit: 0,
                    bits: 0,
                };
                [nothing; 2]
            })
            .collect();
        for (record, stage) in self.stages.iter().enumerate() {
            for field in &stage.fields {
                fields[usize::from(field.dir)][record] = *field;
            }
        }
        let mut tables = [0, 1].map(|record| vec![[0f32; BYTE_VALUES]; self.bytes(record)]);
        let mut base = query.qmu;
        let (mut joint, mut joint_values) = (Vec::new(), Vec::new());
        for (&level, fields) in self.levels[1].iter().zip(fields) {
            if level == 0 {
                continue;
            }
            let [first, second] = fields;
            let weight = query.w[usize::from(first.dir)];
            let values: Vec<f32> = self.cents[cent_offset(usize::from(level))..][..1 << level]
                .iter()
                .map(|cent| weight * cent)
                .collect();
            // The parts: the value with no bit set in the second record, and what its bits add
            let rest = 1 << second.bits;
            let by_first: Vec<f32> = values.iter().step_by(rest).copied().collect();
            let by_second: Vec<f32> = values[..rest].iter().map(|x| x - values[0]).collect();
            let is_sum = values.iter().enumerate().all(|(cell, value)| {
                let sum = by_first[cell / rest] + by_second[cell % rest];
                (value - sum).abs() <= 1e-5 * weight.abs()
            });
            let within_byte = second.bit % 8 + u16::from(second.bits) <= 8;
            if !(is_sum && within_byte) {
                joint.push(Joint {
                    fields,
                    values: joint_values.len() as u32,
                });
                joint_values.extend(values);
                continue;
            }
            for ((field, parts), table) in [(first, by_first), (second, by_second)]
                .iter()
                .zip(&mut tables)
            {
                if field.bits == 0 {
                    base += parts[0];
                    continue;
                }
                let shift = usize::from(field.bit % 8);
                for (byte, sum) in table[usize::from(field.bit / 8)].iter_mut().enumerate() {
                    *sum += parts[(byte >> shift) % parts.len()];
                }
            }
        }
        SecondStage {
            base,
            tables,
            joint,
            values: joint_values,
        }
    }
}

impl SecondStage {
    /// The estimate of a point from its records of the first and the second stage. Four running
    /// sums, what is added dealt to them in turn.
    #[inline]
    pub fn estimate(&self, first: &[u8], second: &[u8]) -> f32 {
        let Self {
            base,
            tables,
            joint,
            values,
        } = self;
        let mut acc = [0f32; 4];
        for (table, record) in tables.iter().zip([first, second]) {
            let (rows, last_rows) = table.as_chunks::<4>();
            let (quads, last_bytes) = record.as_chunks::<4>();
            for (row, quad) in rows.iter().zip(quads) {
                for i in 0..4 {
                    acc[i] += row[i][usize::from(quad[i])];
                }
            }
            for ((sum, row), &byte) in acc.iter_mut().zip(last_rows).zip(last_bytes) {
                *sum += row[usize::from(byte)];
            }
        }
        for (i, direction) in joint.iter().enumerate() {
            let Joint {
                fields: [high, low],
                values: from,
            } = direction;
            let cell = usize::from(high.get(first)) << low.bits | usize::from(low.get(second));
            acc[i % 4] += values[*from as usize + cell];
        }
        base + (acc[0] + acc[1]) + (acc[2] + acc[3])
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::rng::{Rng, gaussian};
    use super::super::tests::estimate_by_cells;
    use super::*;

    /// With so few directions all bits are in the first record, and the second one is empty.
    #[test]
    fn a_query_that_is_not_finite_gets_estimates() {
        let dim = 32;
        let mut dirs = vec![0f32; dim * dim];
        (0..dim).for_each(|i| dirs[i * dim + i] = 1.0);
        let coder = Coder::new(vec![0.0; dim], &dirs, &vec![1.0; dim]);
        assert_eq!(coder.bytes(1), 0);
        let query = vec![f32::INFINITY; dim];
        let dots = coder.dots(&query, coder.coded());
        let second = coder.second_stage(&coder.query(&query, &dots));
        assert!(!second.estimate(&vec![7; coder.bytes(0)], &[]).is_finite());
    }

    #[test]
    fn the_estimates_are_those_by_the_cells() {
        let mut rng = Rng::new(23);
        // From directions of about the same variance to a few that take most of the bits
        for decay in [1e-4, 0.05, 0.4] {
            for dim in [256usize, 300] {
                let eig: Vec<f64> = (0..dim).map(|i| 0.01 / (1.0 + i as f64 * decay)).collect();
                let mut dirs = vec![0f32; dim * dim];
                for i in 0..dim {
                    dirs[i * dim + i] = 1.0;
                }
                let coder = Coder::new(vec![0.01; dim], &dirs, &eig);
                let query: Vec<f32> = (0..dim).map(|_| gaussian(&mut rng) as f32).collect();
                let dots = coder.dots(&query, coder.coded());
                let codes = coder.query(&query, &dots);
                let second = coder.second_stage(&codes);
                for _ in 0..100 {
                    let records = [0, 1].map(|stage| -> Vec<u8> {
                        (0..coder.bytes(stage))
                            .map(|_| rng.below(256) as u8)
                            .collect()
                    });
                    let expected = estimate_by_cells(&coder, &codes, &[&records[0], &records[1]]);
                    let estimate = second.estimate(&records[0], &records[1]);
                    assert!((estimate - expected).abs() < 1e-4, "{estimate}, {expected}");
                }
            }
        }
    }
}
