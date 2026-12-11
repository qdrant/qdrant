use super::PrimaryCondition;

/// A condition that can make a primary point selection, with how many points it selects.
#[derive(Debug, Clone, PartialEq)]
pub struct PrimaryClause {
    pub condition: PrimaryCondition,
    /// Expected number of points the condition selects on its own: the `exp` of its own
    /// estimation, before it is combined with other conditions. Planners count candidates
    /// with it instead of estimating the condition again.
    pub exp: usize,
}
