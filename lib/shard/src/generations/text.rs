//! Compact text form of [`ShardGenerations`], for a URL query parameter.
//!
//! Generations as `<id>:<start>`, separated by commas, oldest first. An empty string is an empty
//! list. At most [`MAX_GENERATIONS`](super::MAX_GENERATIONS) of them fit in about 700 bytes.

use std::fmt;
use std::str::FromStr;

use segment::types::SeqNumberType;
use uuid::Uuid;

use super::{Generation, GenerationId, ShardGenerations};

impl fmt::Display for ShardGenerations {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, Generation { id, start }) in self.generations.iter().enumerate() {
            if index > 0 {
                f.write_str(",")?;
            }
            write!(f, "{}:{start}", id.as_uuid())?;
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("invalid shard generations {text:?}: {reason}")]
pub struct ParseGenerationsError {
    text: String,
    reason: String,
}

impl FromStr for ShardGenerations {
    type Err = ParseGenerationsError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let error = |reason: String| ParseGenerationsError {
            text: text.to_string(),
            reason,
        };

        if text.is_empty() {
            return Ok(Self::default());
        }

        let generations = text
            .split(',')
            .map(|generation| {
                let (id, start) = generation
                    .split_once(':')
                    .ok_or_else(|| error(format!("expected <id>:<start>, got {generation:?}")))?;
                let id = Uuid::from_str(id).map_err(|err| error(format!("id {id:?}: {err}")))?;
                let start = SeqNumberType::from_str(start)
                    .map_err(|err| error(format!("start {start:?}: {err}")))?;
                Ok(Generation {
                    id: GenerationId::from(id),
                    start,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;

        Self::try_from(generations).map_err(error)
    }
}
