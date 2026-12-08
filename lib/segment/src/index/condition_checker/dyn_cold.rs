use common::condition_checker::{CheckItem, ConditionChecker, Rest, Select};
use common::types::PointOffsetType;

use crate::common::operation_error::{OperationError, OperationResult};

pub struct ConditionCheckerDynCold<'a>(Box<dyn ConditionCheckerErased + 'a>);

impl<'a> ConditionCheckerDynCold<'a> {
    pub fn new<C: ConditionChecker<Error = OperationError> + 'a>(checker: C) -> Self {
        Self(Box::new(checker))
    }
}

impl ConditionChecker for ConditionCheckerDynCold<'_> {
    type Error = OperationError;

    fn check(&self, point_id: PointOffsetType) -> OperationResult<bool> {
        self.0.check(point_id)
    }

    fn check_infallible(&self, point_id: PointOffsetType) -> bool {
        self.0.check_infallible(point_id)
    }

    fn check_batched<K: CheckItem>(
        &self,
        ids: &mut [K],
        select: Select,
        _rest: Rest,
    ) -> OperationResult<usize> {
        let mut erased = ids
            .iter()
            .enumerate()
            .map(|(pos, k)| Item {
                id: k.point_id(),
                pos,
            })
            .collect::<Vec<_>>();
        let split = self.0.check_batched_erased(&mut erased, select)?;
        let left = &mut erased[..split];
        // Ascending, so every swap takes an item that is still in its original slot.
        left.sort_unstable_by_key(|item| item.pos);
        for (dst, item) in left.iter().enumerate() {
            ids.swap(dst, item.pos);
        }
        Ok(split)
    }
}

trait ConditionCheckerErased: ConditionChecker<Error = OperationError> {
    /// Dyn-compatible non-generic variation of [`ConditionChecker::check_batched`].
    fn check_batched_erased(&self, items: &mut [Item], select: Select) -> OperationResult<usize>;
}

impl<C: ConditionChecker<Error = OperationError>> ConditionCheckerErased for C {
    fn check_batched_erased(&self, items: &mut [Item], select: Select) -> OperationResult<usize> {
        self.check_batched(items, select, Rest::Discard)
    }
}

#[derive(Clone, Copy, Debug)]
struct Item {
    id: PointOffsetType,
    pos: usize,
}

impl CheckItem for Item {
    fn point_id(self) -> PointOffsetType {
        self.id
    }
}

#[cfg(test)]
mod tests {
    use common::condition_checker::assert_congruence;
    use rand::SeedableRng as _;
    use rand::rngs::StdRng;

    use super::*;

    #[test]
    fn dyn_cold() {
        let checker = ConditionCheckerDynCold::new(super::super::TestBitOfId(0));
        assert_congruence(&checker, 64, &mut StdRng::seed_from_u64(0));
    }
}
