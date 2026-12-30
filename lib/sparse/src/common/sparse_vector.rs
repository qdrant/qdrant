use std::borrow::Cow;
use std::hash::Hash;

use blobstore::Blob;
use blobstore::error::BlobstoreError;
use common::types::ScoreType;
use itertools::Itertools;
use ordered_float::OrderedFloat;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use validator::{Validate, ValidationError, ValidationErrors};

use crate::common::types::{DimId, DimOffset, DimWeight};

/// Sparse vector structure
#[derive(Debug, PartialEq, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub struct SparseVector {
    /// Indices must be unique
    pub indices: Vec<DimId>,
    /// Values and indices must be the same length
    pub values: Vec<DimWeight>,
}

impl Hash for SparseVector {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        let Self { indices, values } = self;
        indices.hash(state);
        for &value in values {
            OrderedFloat(value).hash(state);
        }
    }
}

/// Same as `SparseVector` but with `DimOffset` indices.
/// Meaning that is uses internal segment-specific indices.
#[derive(Debug, PartialEq, Clone, Default, Serialize, Deserialize)]
pub struct RemappedSparseVector {
    /// indices must be unique
    pub indices: Vec<DimOffset>,
    /// values and indices must be the same length
    pub values: Vec<DimWeight>,
}

/// Sort two arrays by the first array.
pub fn double_sort<T: Ord + Copy, V: Copy>(indices: &mut [T], values: &mut [V]) {
    // Check if the indices are already sorted
    if indices.array_windows().all(|[a, b]| a < b) {
        return;
    }

    let mut indexed_values: Vec<(T, V)> = indices
        .iter()
        .zip(values.iter())
        .map(|(&i, &v)| (i, v))
        .collect();

    // Sort the vector of tuples by indices
    indexed_values.sort_unstable_by_key(|&(i, _)| i);

    for (i, (index, value)) in indexed_values.into_iter().enumerate() {
        indices[i] = index;
        values[i] = value;
    }
}

/// Dot product of two sparse vectors sorted by indices, `None` if they share no index.
pub fn score_vectors<T: Ord + Copy>(
    self_indices: &[T],
    self_values: &[DimWeight],
    other_indices: &[T],
    other_values: &[DimWeight],
) -> Option<ScoreType> {
    let (shorter, longer) = if self_indices.len() <= other_indices.len() {
        (self_indices.len(), other_indices.len())
    } else {
        (other_indices.len(), self_indices.len())
    };
    // On lists of similar length, which side advances next is a coin flip, a badly predicted
    // branch on every step. A much longer list mostly advances itself, which predicts well.
    if longer <= shorter.saturating_mul(BRANCHLESS_MERGE_MAX_RATIO) {
        score_vectors_branchless(self_indices, self_values, other_indices, other_values)
    } else {
        score_vectors_branchy(self_indices, self_values, other_indices, other_values)
    }
}

/// Above this ratio of lengths, [`score_vectors`] merges with branches.
const BRANCHLESS_MERGE_MAX_RATIO: usize = 4;

/// Matching value pairs gathered per pass of [`score_vectors_branchless`].
const MATCH_BUFFER: usize = 64;

/// The merge without data-dependent branches. The matching pairs are gathered first and summed
/// afterwards in the same order as [`score_vectors_branchy`], so the score is bit-identical, and
/// the merge does not wait on the latency of the additions.
fn score_vectors_branchless<T: Ord + Copy>(
    self_indices: &[T],
    self_values: &[DimWeight],
    other_indices: &[T],
    other_values: &[DimWeight],
) -> Option<ScoreType> {
    debug_assert_eq!(self_indices.len(), self_values.len());
    debug_assert_eq!(other_indices.len(), other_values.len());
    let (self_len, other_len) = (self_indices.len(), other_indices.len());
    let mut pairs = [(0.0, 0.0); MATCH_BUFFER];
    let mut score = 0.0;
    let mut overlap = false;
    let mut i = 0;
    let mut j = 0;
    loop {
        let mut matched = 0;
        while i < self_len && j < other_len && matched < MATCH_BUFFER {
            let (a, b) = (self_indices[i], other_indices[j]);
            // Always written, only kept when the indices match.
            pairs[matched] = (self_values[i], other_values[j]);
            matched += usize::from(a == b);
            i += usize::from(a <= b);
            j += usize::from(b <= a);
        }
        overlap |= matched != 0;
        for &(a, b) in &pairs[..matched] {
            score += a * b;
        }
        if matched < MATCH_BUFFER {
            break;
        }
    }
    overlap.then_some(score)
}

fn score_vectors_branchy<T: Ord>(
    self_indices: &[T],
    self_values: &[DimWeight],
    other_indices: &[T],
    other_values: &[DimWeight],
) -> Option<ScoreType> {
    let mut score = 0.0;
    // track whether there is any overlap
    let mut overlap = false;
    let mut i = 0;
    let mut j = 0;
    while i < self_indices.len() && j < other_indices.len() {
        match self_indices[i].cmp(&other_indices[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                overlap = true;
                score += self_values[i] * other_values[j];
                i += 1;
                j += 1;
            }
        }
    }
    overlap.then_some(score)
}

impl RemappedSparseVector {
    pub fn new(indices: Vec<DimId>, values: Vec<DimWeight>) -> Result<Self, ValidationErrors> {
        let vector = Self { indices, values };
        vector.validate()?;
        Ok(vector)
    }

    pub fn sort_by_indices(&mut self) {
        double_sort(&mut self.indices, &mut self.values);
    }

    /// Check if this vector is sorted by indices.
    pub fn is_sorted(&self) -> bool {
        self.indices.array_windows().all(|[a, b]| a < b)
    }

    /// Score this vector against another vector using dot product.
    /// Warning: Expects both vectors to be sorted by indices.
    ///
    /// Return None if the vectors do not overlap.
    pub fn score(&self, other: &RemappedSparseVector) -> Option<ScoreType> {
        debug_assert!(self.is_sorted());
        debug_assert!(other.is_sorted());
        score_vectors(&self.indices, &self.values, &other.indices, &other.values)
    }

    /// Returns the number of elements in the vector.
    pub fn len(&self) -> usize {
        self.indices.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl SparseVector {
    pub fn new(indices: Vec<DimId>, values: Vec<DimWeight>) -> Result<Self, ValidationErrors> {
        let vector = SparseVector { indices, values };
        vector.validate()?;
        Ok(vector)
    }

    #[cfg(feature = "testing")]
    pub fn new_unchecked(indices: Vec<DimId>, values: Vec<DimWeight>) -> Self {
        SparseVector { indices, values }
    }

    /// Sort this vector by indices.
    ///
    /// Sorting is required for scoring and overlap checks.
    pub fn sort_by_indices(&mut self) {
        double_sort(&mut self.indices, &mut self.values);
    }

    /// Check if this vector is sorted by indices.
    pub fn is_sorted(&self) -> bool {
        self.indices.windows(2).all(|w| w[0] < w[1])
    }

    /// Cut the vector to its top N dimensions, selected by absolute weight (largest to smallest).
    /// The vector is then re-sorted by indices.
    pub fn cut(&mut self, top_dims: usize) {
        // top_dims should be already validated by the API
        // spec to make sure is >= 1
        debug_assert!(top_dims >= 1);
        if top_dims >= self.len() {
            return;
        }
        let mut idx = (0..self.len()).collect::<Vec<usize>>();
        idx.select_nth_unstable_by(top_dims, |&a, &b| {
            self.values[b]
                .abs()
                .total_cmp(&self.values[a].abs())
                .then_with(|| self.indices[a].cmp(&self.indices[b]))
        });
        idx.truncate(top_dims);
        self.indices = idx.iter().map(|&i| self.indices[i]).collect();
        self.values = idx.iter().map(|&i| self.values[i]).collect();
        self.sort_by_indices();
    }

    /// Check if this vector is empty.
    pub fn is_empty(&self) -> bool {
        self.indices.is_empty() && self.values.is_empty()
    }

    /// Returns the number of elements in the vector.
    pub fn len(&self) -> usize {
        self.indices.len()
    }

    /// Score this vector against another vector using dot product.
    /// Warning: Expects both vectors to be sorted by indices.
    ///
    /// Return None if the vectors do not overlap.
    pub fn score(&self, other: &SparseVector) -> Option<ScoreType> {
        debug_assert!(self.is_sorted());
        debug_assert!(other.is_sorted());
        score_vectors(&self.indices, &self.values, &other.indices, &other.values)
    }

    /// Construct a new vector that is the result of performing all indices-wise operations.
    /// Automatically sort input vectors if necessary.
    pub fn combine_aggregate(
        &self,
        other: &SparseVector,
        op: impl Fn(DimWeight, DimWeight) -> DimWeight,
    ) -> Self {
        // Copy and sort `self` vector if not already sorted
        let this: Cow<SparseVector> = if !self.is_sorted() {
            let mut this = self.clone();
            this.sort_by_indices();
            Cow::Owned(this)
        } else {
            Cow::Borrowed(self)
        };
        assert!(this.is_sorted());

        // Copy and sort `other` vector if not already sorted
        let cow_other: Cow<SparseVector> = if !other.is_sorted() {
            let mut other = other.clone();
            other.sort_by_indices();
            Cow::Owned(other)
        } else {
            Cow::Borrowed(other)
        };
        let other = &cow_other;
        assert!(other.is_sorted());

        let mut result = SparseVector::default();
        let mut i = 0;
        let mut j = 0;
        while i < this.indices.len() && j < other.indices.len() {
            match this.indices[i].cmp(&other.indices[j]) {
                std::cmp::Ordering::Less => {
                    result.indices.push(this.indices[i]);
                    result.values.push(op(this.values[i], 0.0));
                    i += 1;
                }
                std::cmp::Ordering::Greater => {
                    result.indices.push(other.indices[j]);
                    result.values.push(op(0.0, other.values[j]));
                    j += 1;
                }
                std::cmp::Ordering::Equal => {
                    result.indices.push(this.indices[i]);
                    result.values.push(op(this.values[i], other.values[j]));
                    i += 1;
                    j += 1;
                }
            }
        }
        while i < this.indices.len() {
            result.indices.push(this.indices[i]);
            result.values.push(op(this.values[i], 0.0));
            i += 1;
        }
        while j < other.indices.len() {
            result.indices.push(other.indices[j]);
            result.values.push(op(0.0, other.values[j]));
            j += 1;
        }
        debug_assert!(result.is_sorted());
        debug_assert!(result.validate().is_ok());
        result
    }

    /// Create [RemappedSparseVector] from this vector in a naive way. Only suitable for testing.
    #[cfg(feature = "testing")]
    pub fn into_remapped(self) -> RemappedSparseVector {
        RemappedSparseVector {
            indices: self.indices,
            values: self.values,
        }
    }
}

impl TryFrom<Vec<(u32, f32)>> for RemappedSparseVector {
    type Error = ValidationErrors;

    fn try_from(tuples: Vec<(u32, f32)>) -> Result<Self, Self::Error> {
        let (indices, values): (Vec<_>, Vec<_>) = tuples.into_iter().unzip();
        RemappedSparseVector::new(indices, values)
    }
}

impl TryFrom<Vec<(u32, f32)>> for SparseVector {
    type Error = ValidationErrors;

    fn try_from(tuples: Vec<(u32, f32)>) -> Result<Self, Self::Error> {
        let (indices, values): (Vec<_>, Vec<_>) = tuples.into_iter().unzip();
        SparseVector::new(indices, values)
    }
}

impl Blob for SparseVector {
    fn to_bytes(&self) -> Vec<u8> {
        bincode::serialize(&self).expect("Sparse vector serialization should not fail")
    }

    fn from_bytes(data: &[u8]) -> Result<Self, BlobstoreError> {
        bincode::deserialize(data).map_err(|err| {
            BlobstoreError::decode_error(format!("Failed to deserialize sparse vector: {err}"))
        })
    }
}

#[cfg(test)]
impl<const N: usize> From<[(u32, f32); N]> for SparseVector {
    fn from(value: [(u32, f32); N]) -> Self {
        value.to_vec().try_into().unwrap()
    }
}

#[cfg(test)]
impl<const N: usize> From<[(u32, f32); N]> for RemappedSparseVector {
    fn from(value: [(u32, f32); N]) -> Self {
        value.to_vec().try_into().unwrap()
    }
}

impl Validate for SparseVector {
    fn validate(&self) -> Result<(), ValidationErrors> {
        validate_sparse_vector_impl(&self.indices, &self.values)
    }
}

impl Validate for RemappedSparseVector {
    fn validate(&self) -> Result<(), ValidationErrors> {
        validate_sparse_vector_impl(&self.indices, &self.values)
    }
}

pub fn validate_sparse_vector_impl<T: Clone + Eq + Hash>(
    indices: &[T],
    values: &[DimWeight],
) -> Result<(), ValidationErrors> {
    let mut errors = ValidationErrors::default();

    if indices.len() != values.len() {
        errors.add(
            "values",
            ValidationError::new("must be the same length as indices"),
        );
    }
    if indices.iter().unique().count() != indices.len() {
        errors.add("indices", ValidationError::new("must be unique"));
    }

    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

#[cfg(test)]
mod tests {
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::*;

    #[test]
    fn test_score_aligned_same_size() {
        let v1 = RemappedSparseVector::new(vec![1, 2, 3], vec![1.0, 2.0, 3.0]).unwrap();
        let v2 = RemappedSparseVector::new(vec![1, 2, 3], vec![1.0, 2.0, 3.0]).unwrap();
        assert_eq!(v1.score(&v2), Some(14.0));
    }

    #[test]
    fn test_score_not_aligned_same_size() {
        let v1 = RemappedSparseVector::new(vec![1, 2, 3], vec![1.0, 2.0, 3.0]).unwrap();
        let v2 = RemappedSparseVector::new(vec![2, 3, 4], vec![2.0, 3.0, 4.0]).unwrap();
        assert_eq!(v1.score(&v2), Some(13.0));
    }

    #[test]
    fn test_score_aligned_different_size() {
        let v1 = RemappedSparseVector::new(vec![1, 2, 3], vec![1.0, 2.0, 3.0]).unwrap();
        let v2 = RemappedSparseVector::new(vec![1, 2, 3, 4], vec![1.0, 2.0, 3.0, 4.0]).unwrap();
        assert_eq!(v1.score(&v2), Some(14.0));
    }

    #[test]
    fn test_score_not_aligned_different_size() {
        let v1 = RemappedSparseVector::new(vec![1, 2, 3], vec![1.0, 2.0, 3.0]).unwrap();
        let v2 = RemappedSparseVector::new(vec![2, 3, 4, 5], vec![2.0, 3.0, 4.0, 5.0]).unwrap();
        assert_eq!(v1.score(&v2), Some(13.0));
    }

    #[test]
    fn test_score_no_overlap() {
        let v1 = RemappedSparseVector::new(vec![1, 2, 3], vec![1.0, 2.0, 3.0]).unwrap();
        let v2 = RemappedSparseVector::new(vec![4, 5, 6], vec![2.0, 3.0, 4.0]).unwrap();
        assert!(v1.score(&v2).is_none());
    }

    #[test]
    fn validation_test() {
        let fully_empty = SparseVector::new(vec![], vec![]);
        assert!(fully_empty.is_ok());
        assert!(fully_empty.unwrap().is_empty());

        let different_length = SparseVector::new(vec![1, 2, 3], vec![1.0, 2.0]);
        assert!(different_length.is_err());

        let not_sorted = SparseVector::new(vec![1, 3, 2], vec![1.0, 2.0, 3.0]);
        assert!(not_sorted.is_ok());

        let not_unique = SparseVector::new(vec![1, 2, 3, 2], vec![1.0, 2.0, 3.0, 4.0]);
        assert!(not_unique.is_err());
    }

    #[test]
    fn sorting_test() {
        let mut not_sorted = SparseVector::new(vec![1, 3, 2], vec![1.0, 2.0, 3.0]).unwrap();
        assert!(!not_sorted.is_sorted());
        not_sorted.sort_by_indices();
        assert!(not_sorted.is_sorted());
    }

    #[test]
    fn combine_aggregate_test() {
        // Test with missing index
        let a = SparseVector::new(vec![1, 2, 3], vec![0.1, 0.2, 0.3]).unwrap();
        let b = SparseVector::new(vec![2, 3, 4], vec![2.0, 3.0, 4.0]).unwrap();
        let sum = a.combine_aggregate(&b, |x, y| x + 2.0 * y);
        assert_eq!(sum.indices, vec![1, 2, 3, 4]);
        assert_eq!(sum.values, vec![0.1, 4.2, 6.3, 8.0]);

        // reverse arguments
        let sum = b.combine_aggregate(&a, |x, y| x + 2.0 * y);
        assert_eq!(sum.indices, vec![1, 2, 3, 4]);
        assert_eq!(sum.values, vec![0.2, 2.4, 3.6, 4.0]);

        // Test with non-sorted input
        let a = SparseVector::new(vec![1, 2, 3], vec![0.1, 0.2, 0.3]).unwrap();
        let b = SparseVector::new(vec![4, 2, 3], vec![4.0, 2.0, 3.0]).unwrap();
        let sum = a.combine_aggregate(&b, |x, y| x + 2.0 * y);
        assert_eq!(sum.indices, vec![1, 2, 3, 4]);
        assert_eq!(sum.values, vec![0.1, 4.2, 6.3, 8.0]);
    }

    /// Compare `cut` against a naive reference on random vectors.
    ///
    /// Weights are drawn from a small pool of magnitudes with random signs, so that ties
    /// (including `+x` vs `-x`) are frequent, which the fixture's continuous values never produce.
    #[test]
    fn cut_matches_reference() {
        const MAGNITUDES: [f32; 6] = [0.5, 1.0, 1.5, 2.0, 2.5, 3.0];

        let mut rnd_gen = StdRng::seed_from_u64(42);

        for _ in 0..500 {
            let mut indices: Vec<DimId> = (0..100).filter(|_| rnd_gen.random_bool(0.3)).collect();
            if indices.is_empty() {
                indices.push(rnd_gen.random_range(0..100));
            }
            let values: Vec<DimWeight> = indices
                .iter()
                .map(|_| {
                    let magnitude = MAGNITUDES[rnd_gen.random_range(0..MAGNITUDES.len())];
                    if rnd_gen.random_bool(0.5) {
                        magnitude
                    } else {
                        -magnitude
                    }
                })
                .collect();
            let original = SparseVector::new(indices, values).unwrap();

            // include values at and beyond the length to cover the no-op path
            let top_dims = rnd_gen.random_range(1..=original.len() + 2);

            // reference: rank by (abs weight desc, index asc), keep the top, restore index order
            let mut expected: Vec<(DimId, DimWeight)> = original
                .indices
                .iter()
                .copied()
                .zip(original.values.iter().copied())
                .collect();
            expected.sort_by(|&(i1, v1), &(i2, v2)| {
                v2.abs().total_cmp(&v1.abs()).then_with(|| i1.cmp(&i2))
            });
            expected.truncate(top_dims);
            expected.sort_by_key(|&(index, _)| index);
            let (expected_indices, expected_values): (Vec<_>, Vec<_>) =
                expected.into_iter().unzip();

            let mut cut = original.clone();
            cut.cut(top_dims);

            assert!(cut.is_sorted(), "cut result must stay sorted by index");
            assert_eq!(
                cut.indices, expected_indices,
                "top_dims = {top_dims}, input = {original:?}"
            );
            assert_eq!(
                cut.values, expected_values,
                "top_dims = {top_dims}, input = {original:?}"
            );
        }
    }

    /// The hybrid merge returns bit-identical scores to the branchy merge, on both sides of the
    /// length ratio, across the gather buffer boundary, and with no or full overlap.
    #[test]
    fn test_score_vectors_matches_branchy() {
        let mut rng = StdRng::seed_from_u64(42);
        let mut random = |len: usize, dim: u32| {
            let mut indices: Vec<u32> = (0..len).map(|_| rng.random_range(0..dim)).collect();
            indices.sort_unstable();
            indices.dedup();
            let values: Vec<f32> = indices
                .iter()
                .map(|_| rng.random_range(-10.0..10.0))
                .collect();
            (indices, values)
        };
        let check = |a: &(Vec<u32>, Vec<f32>), b: &(Vec<u32>, Vec<f32>)| {
            for (x, y) in [(a, b), (b, a)] {
                let expected = score_vectors_branchy(&x.0, &x.1, &y.0, &y.1);
                for actual in [
                    score_vectors(&x.0, &x.1, &y.0, &y.1),
                    score_vectors_branchless(&x.0, &x.1, &y.0, &y.1),
                ] {
                    assert_eq!(
                        actual.map(f32::to_bits),
                        expected.map(f32::to_bits),
                        "{x:?} {y:?}"
                    );
                }
            }
        };
        let empty = (vec![], vec![]);
        for len_a in [0, 1, 2, 7, 63, 64, 65, 200] {
            for len_b in [0, 1, 3, 64, 129, 300, 1000] {
                for dim in [4, 100, 300, 100_000] {
                    let a = random(len_a, dim);
                    let b = random(len_b, dim);
                    check(&a, &b);
                    check(&a, &a);
                    check(&a, &empty);
                }
            }
        }
        // More than one full buffer of matches.
        let all: Vec<u32> = (0..300).collect();
        let ones = vec![1.0; 300];
        assert_eq!(
            score_vectors_branchless(&all, &ones, &all, &ones),
            Some(300.0)
        );
        // Disjoint, interleaved.
        let even: Vec<u32> = (0..100).map(|i| i * 2).collect();
        let odd: Vec<u32> = (0..100).map(|i| i * 2 + 1).collect();
        assert_eq!(score_vectors(&even, &ones[..100], &odd, &ones[..100]), None);
    }
}
