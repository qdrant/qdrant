use std::collections::HashMap;

use ahash::AHashMap;

use super::facets::{FacetValue, FacetValueRef};

/// Counts occurrences of borrowed facet values, for a loop over points.
///
/// A keyword is copied only the first time it is seen, not once per occurrence.
#[derive(Default)]
pub struct FacetCounter {
    /// Apart from `others`, so that it can be looked up by `&str`.
    keywords: AHashMap<String, usize>,
    others: AHashMap<FacetValue, usize>,
}

impl FacetCounter {
    /// Count one more occurrence of `value`. Returns `true` if it is the first one.
    pub fn add(&mut self, value: &FacetValueRef<'_>) -> bool {
        let keyword = match value {
            FacetValueRef::Keyword(keyword) => keyword.as_ref(),
            FacetValueRef::Int(_) | FacetValueRef::Uuid(_) | FacetValueRef::Bool(_) => {
                // No heap data to copy
                let count = self.others.entry(value.to_owned()).or_insert(0);
                *count += 1;
                return *count == 1;
            }
        };
        if let Some(count) = self.keywords.get_mut(keyword) {
            *count += 1;
            return false;
        }
        self.keywords.insert(keyword.to_owned(), 1);
        true
    }

    pub fn into_counts(self) -> HashMap<FacetValue, usize> {
        let Self { keywords, others } = self;
        let keywords = keywords
            .into_iter()
            .map(|(keyword, count)| (FacetValue::Keyword(keyword), count));
        keywords.chain(others).collect()
    }

    /// The distinct values counted, in no particular order.
    pub fn into_values(self) -> impl Iterator<Item = FacetValue> {
        let Self { keywords, others } = self;
        keywords
            .into_keys()
            .map(FacetValue::Keyword)
            .chain(others.into_keys())
    }
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use super::*;

    #[test]
    fn counts_every_kind_of_value() {
        let values = [
            FacetValueRef::Keyword(Cow::Borrowed("a")),
            FacetValueRef::Int(1),
            FacetValueRef::Keyword(Cow::Owned("a".to_string())),
            FacetValueRef::Uuid(1),
            FacetValueRef::Bool(true),
            FacetValueRef::Keyword(Cow::Borrowed("b")),
            FacetValueRef::Int(1),
        ];

        let mut counter = FacetCounter::default();
        let mut expected: HashMap<FacetValue, usize> = HashMap::new();
        for value in &values {
            let count = expected.entry(value.to_owned()).or_insert(0);
            *count += 1;
            assert_eq!(counter.add(value), *count == 1);
        }
        assert_eq!(counter.into_counts(), expected);
    }
}
