//! Exact results by a scan, chunk of rows after chunk, for every case and query at once.

use rayon::prelude::*;
use serde::{Deserialize, Serialize};

use super::payload::{Case, Columns, Pred};

pub fn dot(a: &[f32], b: &[f32]) -> f32 {
    let mut acc = [0f32; 16];
    let (chunks_a, rest_a) = a.as_chunks::<16>();
    let (chunks_b, rest_b) = b.as_chunks::<16>();
    for (x, y) in chunks_a.iter().zip(chunks_b) {
        for i in 0..16 {
            acc[i] += x[i] * y[i];
        }
    }
    acc.iter().sum::<f32>() + rest_a.iter().zip(rest_b).map(|(x, y)| x * y).sum::<f32>()
}

/// The exact answer of one query of one case.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Exact {
    /// Rows with the best scores, best first, at most the largest top.
    pub rows: Vec<u32>,
    /// Rows matching the condition (all rows without one).
    pub matches: u64,
}

/// Per case, per query of the case in its order.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Truth {
    pub key: String,
    pub cases: Vec<Vec<Exact>>,
}

struct Slot {
    case: usize,
    /// Position among the queries of the case.
    position: usize,
    /// Index into the distinct conditions; `None`: every row matches.
    pred: Option<usize>,
    best: Vec<(f32, u32)>,
    threshold: f32,
    matches: u64,
}

impl Slot {
    fn offer(&mut self, score: f32, row: u32, top: usize) {
        if score > self.threshold || self.best.len() < top {
            self.best.push((score, row));
            if self.best.len() >= top * 4 {
                self.shrink(top);
            }
        }
    }

    fn shrink(&mut self, top: usize) {
        if self.best.len() > top {
            self.best
                .select_nth_unstable_by(top - 1, |a, b| b.0.total_cmp(&a.0));
            self.best.truncate(top);
            self.threshold = self.best[top - 1].0;
        }
    }
}

pub struct Scan<'a> {
    dim: usize,
    top: usize,
    cosine: bool,
    queries: &'a [Vec<f32>],
    preds: Vec<Pred>,
    /// Per query: its slots in every case.
    slots: Vec<Vec<Slot>>,
    case_sizes: Vec<usize>,
}

impl<'a> Scan<'a> {
    pub fn new(
        queries: &'a [Vec<f32>],
        cases: &[Case],
        columns: &Columns,
        dim: usize,
        top: usize,
        cosine: bool,
    ) -> Self {
        let mut preds: Vec<Pred> = Vec::new();
        let mut keys: Vec<String> = Vec::new();
        let mut slots: Vec<Vec<Slot>> = queries.iter().map(|_| Vec::new()).collect();
        for (case_index, case) in cases.iter().enumerate() {
            for (position, (query, pred)) in case.queries.iter().enumerate() {
                let pred = pred.as_ref().map(|pred| {
                    let key = pred.filter_json(columns).to_string();
                    match keys.iter().position(|k| *k == key) {
                        Some(index) => index,
                        None => {
                            keys.push(key);
                            preds.push(pred.clone());
                            preds.len() - 1
                        }
                    }
                });
                slots[*query].push(Slot {
                    case: case_index,
                    position,
                    pred,
                    best: Vec::new(),
                    threshold: f32::NEG_INFINITY,
                    matches: 0,
                });
            }
        }
        Self {
            dim,
            top,
            cosine,
            queries,
            preds,
            slots,
            case_sizes: cases.iter().map(|case| case.queries.len()).collect(),
        }
    }

    /// Rows `start..` holding `data`, row after row.
    pub fn chunk(&mut self, start: usize, data: &[f32], columns: &Columns) {
        let dim = self.dim;
        let top = self.top;
        let rows = data.len() / dim;
        let inverse_norms: Option<Vec<f32>> = self.cosine.then(|| {
            data.par_chunks_exact(dim)
                .map(|vector| {
                    let norm = dot(vector, vector).sqrt();
                    if norm > 0.0 { 1.0 / norm } else { 0.0 }
                })
                .collect()
        });
        let masks: Vec<Vec<bool>> = self
            .preds
            .par_iter()
            .map(|pred| {
                (0..rows)
                    .map(|i| pred.matches(columns, start + i))
                    .collect()
            })
            .collect();
        self.slots
            .par_iter_mut()
            .zip(self.queries.par_iter())
            .for_each(|(slots, query)| {
                if slots.is_empty() {
                    return;
                }
                let mut scores: Vec<f32> = data
                    .chunks_exact(dim)
                    .map(|vector| dot(query, vector))
                    .collect();
                if let Some(inverse_norms) = &inverse_norms {
                    for (score, inverse) in scores.iter_mut().zip(inverse_norms) {
                        *score *= inverse;
                    }
                }
                for slot in slots {
                    match slot.pred {
                        None => {
                            slot.matches += rows as u64;
                            for (i, &score) in scores.iter().enumerate() {
                                slot.offer(score, (start + i) as u32, top);
                            }
                        }
                        Some(pred) => {
                            let mask = &masks[pred];
                            for (i, &score) in scores.iter().enumerate() {
                                if mask[i] {
                                    slot.matches += 1;
                                    slot.offer(score, (start + i) as u32, top);
                                }
                            }
                        }
                    }
                }
            });
    }

    pub fn finish(self, key: String) -> Truth {
        let top = self.top;
        let mut cases: Vec<Vec<Exact>> = self
            .case_sizes
            .iter()
            .map(|&size| vec![Exact::default(); size])
            .collect();
        for mut slot in self.slots.into_iter().flatten() {
            slot.best.sort_unstable_by(|a, b| b.0.total_cmp(&a.0));
            slot.best.truncate(top);
            cases[slot.case][slot.position] = Exact {
                rows: slot.best.iter().map(|&(_, row)| row).collect(),
                matches: slot.matches,
            };
        }
        Truth { key, cases }
    }
}
