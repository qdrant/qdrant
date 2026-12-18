use std::fmt;

use crate::common::auth::jwt_parser::JwtParser;
use crate::common::strings::ct_eq;
use crate::settings::ServiceConfig;

/// An API key, with the name it is known by in logs, the audit log and telemetry.
#[derive(Clone, PartialEq, Eq)]
pub struct NamedKey {
    pub name: String,
    pub value: String,
}

impl fmt::Debug for NamedKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Never print the key itself
        f.debug_struct("NamedKey")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// Which secrets verify JWTs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JwtRbac {
    /// JWT RBAC is disabled
    Disabled,

    /// JWTs are signed with the read-write keys
    ReadWriteKeys,

    /// JWTs are signed with `service.jwt_secret` or `service.alt_jwt_secret`, the read-write
    /// keys don't verify them
    SeparateSecrets(Vec<NamedKey>),
}

impl JwtRbac {
    pub fn from_config(service_config: &ServiceConfig) -> Self {
        if !service_config.jwt_rbac.unwrap_or_default() {
            return Self::Disabled;
        }

        if !service_config.has_separate_jwt_secret() {
            return Self::ReadWriteKeys;
        }

        let secrets = service_config
            .jwt_secrets()
            .into_iter()
            .filter_map(|(name, secret)| {
                secret.map(|value| NamedKey {
                    name: name.to_string(),
                    value: value.to_string(),
                })
            })
            .collect();
        Self::SeparateSecrets(secrets)
    }
}

/// The API keys this node accepts at one point in time.
pub struct ApiKeySet {
    /// Keys allowing read and write operations. The only keys accepted on the internal API.
    read_write: Vec<NamedKey>,

    /// Keys allowing read operations.
    read_only: Vec<NamedKey>,

    /// One JWT parser per JWT secret, if JWT RBAC is enabled.
    jwt_parsers: Vec<JwtParser>,
}

impl ApiKeySet {
    /// # Errors
    ///
    /// If JWT RBAC is enabled and a JWT secret is rejected, so a misconfigured secret is
    /// refused instead of silently disabling JWT RBAC.
    pub fn new(
        read_write: Vec<NamedKey>,
        read_only: Vec<NamedKey>,
        jwt_rbac: &JwtRbac,
    ) -> Result<Self, String> {
        let jwt_parsers = match jwt_rbac {
            JwtRbac::Disabled => Vec::new(),
            JwtRbac::ReadWriteKeys => new_jwt_parsers(&read_write, "API key")?,
            JwtRbac::SeparateSecrets(secrets) => new_jwt_parsers(secrets, "JWT secret")?,
        };

        Ok(Self {
            read_write,
            read_only,
            jwt_parsers,
        })
    }

    /// The keys from `service.api_key`, `service.alt_api_key` and `service.read_only_api_key`,
    /// named after their config field. Empty keys are treated as unset.
    ///
    /// Returns `None` if none is set.
    pub fn from_static_config(service_config: &ServiceConfig) -> Result<Option<Self>, String> {
        let named = |name: &str, value: &Option<String>| {
            value
                .as_ref()
                .filter(|value| !value.is_empty())
                .map(|value| NamedKey {
                    name: name.to_string(),
                    value: value.clone(),
                })
        };

        let read_write: Vec<_> = [
            named("api_key", &service_config.api_key),
            named("alt_api_key", &service_config.alt_api_key),
        ]
        .into_iter()
        .flatten()
        .collect();
        let read_only: Vec<_> = named("read_only_api_key", &service_config.read_only_api_key)
            .into_iter()
            .collect();

        if read_write.is_empty() && read_only.is_empty() {
            return Ok(None);
        }

        Self::new(read_write, read_only, &JwtRbac::from_config(service_config)).map(Some)
    }

    /// Name of the read-write key equal to `key`, if any.
    pub fn match_read_write(&self, key: &str) -> Option<&str> {
        find_key(&self.read_write, key)
    }

    /// Name of the read-only key equal to `key`, if any.
    pub fn match_read_only(&self, key: &str) -> Option<&str> {
        find_key(&self.read_only, key)
    }

    pub fn jwt_parsers(&self) -> &[JwtParser] {
        &self.jwt_parsers
    }

    pub fn read_write(&self) -> &[NamedKey] {
        &self.read_write
    }

    pub fn read_only(&self) -> &[NamedKey] {
        &self.read_only
    }
}

/// One JWT parser per secret. `kind` names the secrets in the error.
fn new_jwt_parsers(secrets: &[NamedKey], kind: &str) -> Result<Vec<JwtParser>, String> {
    secrets
        .iter()
        .map(|secret| {
            JwtParser::new(&secret.value)
                .map_err(|err| format!("{kind} `{}` is invalid for JWT RBAC: {err}", secret.name))
        })
        .collect()
}

/// Name of the key in `keys` equal to `key`, if any.
///
/// Every key is compared, so the time taken does not depend on which one matches.
fn find_key<'a>(keys: &'a [NamedKey], key: &str) -> Option<&'a str> {
    keys.iter().fold(None, |found, candidate| {
        let is_match = ct_eq(&candidate.value, key);
        found.or_else(|| is_match.then_some(candidate.name.as_str()))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(name: &str, value: &str) -> NamedKey {
        NamedKey {
            name: name.to_string(),
            value: value.to_string(),
        }
    }

    #[test]
    fn matches_return_key_name() {
        let set = ApiKeySet::new(
            vec![key("a", "secret-a"), key("b", "secret-b")],
            vec![key("r", "secret-r")],
            &JwtRbac::Disabled,
        )
        .unwrap();

        assert_eq!(set.match_read_write("secret-a"), Some("a"));
        assert_eq!(set.match_read_write("secret-b"), Some("b"));
        assert_eq!(set.match_read_write("secret-r"), None);
        assert_eq!(set.match_read_write(""), None);
        assert_eq!(set.match_read_only("secret-r"), Some("r"));
        assert_eq!(set.match_read_only("secret-a"), None);
        assert!(set.jwt_parsers().is_empty());
    }

    #[test]
    fn first_of_equal_keys_wins() {
        let set = ApiKeySet::new(
            vec![key("a", "same"), key("b", "same")],
            vec![],
            &JwtRbac::Disabled,
        )
        .unwrap();
        assert_eq!(set.match_read_write("same"), Some("a"));
    }

    #[test]
    fn jwt_parser_per_read_write_key() {
        let set = ApiKeySet::new(
            vec![key("a", "secret-a"), key("b", "secret-b")],
            vec![key("r", "secret-r")],
            &JwtRbac::ReadWriteKeys,
        )
        .unwrap();
        assert_eq!(set.jwt_parsers().len(), 2);
    }

    #[test]
    fn jwt_signed_with_any_read_write_key_is_accepted() {
        use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};

        let set = ApiKeySet::new(
            vec![key("a", "secret-a"), key("b", "secret-b")],
            vec![key("r", "secret-r")],
            &JwtRbac::ReadWriteKeys,
        )
        .unwrap();
        let token = |secret: &str| {
            let key = EncodingKey::from_secret(secret.as_bytes()).unwrap();
            encode(&Header::new(Algorithm::HS256), &serde_json::json!({}), &key).unwrap()
        };
        let accepted = |token: &str| {
            set.jwt_parsers()
                .iter()
                .any(|parser| parser.decode(token).is_some_and(|claims| claims.is_ok()))
        };

        assert!(accepted(&token("secret-a")));
        assert!(accepted(&token("secret-b")));
        assert!(!accepted(&token("secret-r")));
        assert!(!accepted(&token("unknown")));
    }

    #[test]
    fn debug_does_not_print_key() {
        let debug = format!("{:?}", key("name", "very-secret"));
        assert!(debug.contains("name"));
        assert!(!debug.contains("very-secret"));
    }
}
