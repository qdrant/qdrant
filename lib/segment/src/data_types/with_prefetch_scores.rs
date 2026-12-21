use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Options for returning the score of each point in every prefetch of the request.
// Currently only a boolean. Kept as an untagged enum, like `WithVector`, so that options
// (e.g. how to fill scores of points missing from a prefetch) can be added later as new
// variants without breaking the API.
#[derive(Debug, Deserialize, Serialize, JsonSchema, Clone, PartialEq, Eq, Hash)]
#[serde(untagged, rename_all = "snake_case")]
#[serde(expecting = "Expected a boolean")]
pub enum WithPrefetchScores {
    /// If `true` - return the scores of each prefetch,
    /// If `false` - do not return them
    Bool(bool),
}

impl WithPrefetchScores {
    pub const DISABLED: Self = WithPrefetchScores::Bool(false);

    pub fn is_enabled(&self) -> bool {
        match self {
            WithPrefetchScores::Bool(enabled) => *enabled,
        }
    }
}

impl From<bool> for WithPrefetchScores {
    fn from(enabled: bool) -> Self {
        WithPrefetchScores::Bool(enabled)
    }
}
