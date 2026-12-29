use segment::json_path::JsonPath;
use segment::types::{Condition, FieldCondition, Filter, Match, ValueVariants};
use serde::{Deserialize, Deserializer, Serialize};
use storage::rbac::Access;
use validator::{Validate, ValidationErrors};

#[derive(Serialize, Deserialize, PartialEq, Clone, Debug)]
pub struct Claims {
    /// The subject ID; can be a subscription ID, cluster ID, or user ID.
    /// Recorded as the audit log subject.
    pub sub: Option<String>,

    /// Expiration time (seconds since UNIX epoch)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exp: Option<u64>,

    /// Access level of the token.
    /// Without it the token gets manage access, unless `service.jwt_require_access_claim` is set.
    #[serde(
        default,
        deserialize_with = "deserialize_present_access",
        skip_serializing_if = "Option::is_none"
    )]
    pub access: Option<Access>,

    /// Validate this token by looking for a value inside a collection.
    pub value_exists: Option<ValueExists>,

    /// Legacy subject claim used for audit logging when `sub` is absent.
    /// Prefer the standard `sub` claim. When both `sub` and `subject` are set
    /// to different values, audit logs record `sub`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
}

#[derive(Serialize, Deserialize, PartialEq, Clone, Debug)]
pub struct KeyValuePair {
    key: JsonPath,
    value: ValueVariants,
}

impl KeyValuePair {
    pub fn to_condition(&self) -> Condition {
        Condition::Field(FieldCondition::new_match(
            self.key.clone(),
            Match::new_value(self.value.clone()),
        ))
    }
}

#[derive(Serialize, Deserialize, PartialEq, Clone, Debug)]
pub struct ValueExists {
    collection: String,
    matches: Vec<KeyValuePair>,
}

/// Only an absent `access` claim is `None`: `"access": null` fails like any other invalid value.
fn deserialize_present_access<'de, D>(deserializer: D) -> Result<Option<Access>, D::Error>
where
    D: Deserializer<'de>,
{
    Access::deserialize(deserializer).map(Some)
}

impl ValueExists {
    pub fn get_collection(&self) -> &str {
        &self.collection
    }

    pub fn to_filter(&self) -> Filter {
        let conditions = self
            .matches
            .iter()
            .map(|pair| pair.to_condition())
            .collect();

        Filter {
            should: None,
            min_should: None,
            must: Some(conditions),
            must_not: None,
        }
    }
}

impl Validate for Claims {
    fn validate(&self) -> Result<(), ValidationErrors> {
        match &self.access {
            Some(access) => ValidationErrors::merge_all(Ok(()), "access", access.validate()),
            None => Ok(()),
        }
    }
}
