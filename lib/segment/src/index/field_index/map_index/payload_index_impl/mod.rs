mod int;
mod str;
mod uuid;

use crate::types::{FieldCondition, Match};

/// Whether `condition` is a `match: except`, the only condition
/// [`PayloadFieldIndexRead::except_checker`](crate::index::field_index::PayloadFieldIndexRead::except_checker)
/// serves.
fn is_except(condition: &FieldCondition) -> bool {
    match &condition.r#match {
        Some(Match::Except(_)) => true,
        Some(
            Match::Value(_)
            | Match::Text(_)
            | Match::TextAny(_)
            | Match::Phrase(_)
            | Match::Any(_)
            | Match::Prefix(_)
            | Match::Substring(_),
        )
        | None => false,
    }
}
