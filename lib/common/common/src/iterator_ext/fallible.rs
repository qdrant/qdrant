//! Utilities for iterators over `Result`.

use std::collections::hash_map::Entry;
use std::hash::Hash;

use ahash::AHashMap;

pub trait FallibleIteratorExt: Iterator + Sized {
    /// Like [`itertools::Itertools::unique`], but for iterators over [`Result`].
    fn unique_ok<T, E>(self) -> impl Iterator<Item = Result<T, E>>
    where
        Self: Iterator<Item = Result<T, E>>,
        T: Clone + Eq + Hash + 'static;

    /// Like [`IteratorExt::try_filter`](super::IteratorExt::try_filter), but for iterators over
    /// [`Result`].
    fn try_filter_ok<T, E, F>(self, f: F) -> impl Iterator<Item = Result<T, E>>
    where
        Self: Iterator<Item = Result<T, E>>,
        F: FnMut(&T) -> Result<bool, E>;
}

impl<I: Iterator + Sized> FallibleIteratorExt for I {
    fn unique_ok<T, E>(mut self) -> impl Iterator<Item = Result<T, E>>
    where
        Self: Iterator<Item = Result<T, E>>,
        T: Clone + Eq + Hash + 'static,
    {
        let mut used = AHashMap::new();
        std::iter::from_fn(move || {
            self.find_map(|v| match v {
                Ok(v) => match used.entry(v) {
                    Entry::Occupied(_) => None,
                    Entry::Vacant(entry) => {
                        let elt = entry.key().clone();
                        entry.insert(());
                        Some(Ok(elt))
                    }
                },
                Err(v) => Some(Err(v)),
            })
        })
    }

    fn try_filter_ok<T, E, F>(self, mut f: F) -> impl Iterator<Item = Result<T, E>>
    where
        Self: Iterator<Item = Result<T, E>>,
        F: FnMut(&T) -> Result<bool, E>,
    {
        self.filter_map(move |item| item.and_then(|v| Ok(f(&v)?.then_some(v))).transpose())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_unique_ok() {
        let a = [Ok(1), Err('a'), Ok(2), Err('b'), Ok(3), Ok(1), Err('a')];
        let b = [Ok(1), Err('a'), Ok(2), Err('b'), Ok(3), Err('a')];
        let output = a.into_iter().unique_ok().collect::<Vec<_>>();
        assert_eq!(output, b);
    }

    #[test]
    fn test_try_filter_ok() {
        let a = [Ok(1), Err('a'), Ok(2), Ok(3), Ok(4)];
        let is_even = |&v: &i32| if v == 3 { Err('b') } else { Ok(v % 2 == 0) };
        let output = a.into_iter().try_filter_ok(is_even).collect::<Vec<_>>();
        assert_eq!(output, [Err('a'), Ok(2), Err('b'), Ok(4)]);
    }
}
