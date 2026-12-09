//! CPUs a task takes for serving its vectors encoded: the build lends all but one of its CPUs
//! while the indexer works, so encoding takes what is free from the budget for the upload.

use common::budget::{ResourceBudget, ResourcePermit};
use parking_lot::Mutex;

/// The CPUs one task holds while the indexer reads its vectors, besides the one the build
/// keeps. Taken from the budget when free, never waiting for them, and kept until the last
/// vector is served or the task is revoked: an optimization that starts meanwhile doesn't
/// slow down the upload.
pub(crate) struct UploadCpus {
    budget: ResourceBudget,
    /// CPUs to hold at most.
    wanted: usize,
    state: Mutex<UploadState>,
}

enum UploadState {
    /// The indexer reads: hold `held`, and take more if fewer than wanted.
    Reading { held: Option<ResourcePermit> },
    /// The last vector was served, or the task revoked: nothing held, nothing taken.
    Done,
}

impl UploadCpus {
    /// Up to `wanted` CPUs from `budget`.
    pub fn new(budget: ResourceBudget, wanted: usize) -> Self {
        Self {
            budget,
            wanted,
            state: Mutex::new(UploadState::Reading { held: None }),
        }
    }

    /// Before encoding a range: take free CPUs up to the wanted number. Returns the number of
    /// CPUs held.
    #[must_use]
    pub fn take(&self) -> usize {
        let mut state = self.state.lock();
        let held = match &mut *state {
            UploadState::Reading { held } => held,
            UploadState::Done => return 0,
        };
        let num_held = held.as_ref().map_or(0, |permit| permit.num_cpus as usize);
        // The budget grants at least half of a request or nothing: ask for less until it
        // grants something, so that whatever is free is taken
        let mut missing = self.wanted.saturating_sub(num_held);
        while missing > 0 {
            if let Some(more) = self.budget.try_acquire(missing, 0) {
                match held {
                    Some(permit) => permit.merge(more),
                    None => *held = Some(more),
                }
                break;
            }
            missing /= 2;
        }
        held.as_ref().map_or(0, |permit| permit.num_cpus as usize)
    }

    /// The upload is over: give the CPUs back, and take none from now on.
    pub fn release(&self) {
        // Dropping the permit gives its CPUs back
        *self.state.lock() = UploadState::Done;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn takes_free_cpus_until_released() {
        let budget = ResourceBudget::new(4, 4);
        let other = budget.try_acquire(2, 0).unwrap();
        let upload = UploadCpus::new(budget.clone(), 3);

        // Only 2 are free: it takes them, and the rest once they are free
        assert_eq!(upload.take(), 2);
        assert!(!budget.has_budget_exact(1, 0));
        drop(other);
        assert_eq!(upload.take(), 3);
        assert!(budget.has_budget_exact(1, 0));
        assert!(!budget.has_budget_exact(2, 0));

        upload.release();
        assert!(budget.has_budget_exact(4, 0));
        assert_eq!(upload.take(), 0);
        assert!(budget.has_budget_exact(4, 0));
    }

    /// Fewer free CPUs than half of those missing are taken too.
    #[test]
    fn takes_what_is_free() {
        let budget = ResourceBudget::new(8, 8);
        let other = budget.try_acquire(5, 0).unwrap();
        let upload = UploadCpus::new(budget.clone(), 7);

        assert_eq!(upload.take(), 3);
        assert!(!budget.has_budget_exact(1, 0));
        drop(other);
        assert_eq!(upload.take(), 7);
    }
}
