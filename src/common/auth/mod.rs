use std::fmt::Display;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub use api::HTTP_HEADER_API_KEY;
use chrono::Utc;
use collection::operations::routing::RoutingToken;
use collection::operations::shard_selector_internal::ShardSelectorInternal;
use common::ambient::AmbientFutureExt;
use common::reason::reason;
use itertools::Itertools;
use parking_lot::Mutex;
use segment::types::{WithPayloadInterface, WithVector};
use shard::scroll::ScrollRequestInternal;
use storage::audit::{AuditEvent, AuditResult, audit_log, is_audit_enabled};
use storage::content_manager::errors::StorageError;
use storage::content_manager::toc::TableOfContent;
use storage::rbac::Access;

use self::claims::{Claims, ValueExists};
use self::jwt_parser::JwtParser;
use super::strings::ct_eq;
use crate::common::inference::api_keys::InferenceToken;
use crate::settings::ServiceConfig;
pub mod claims;
pub mod jwt_parser;

// Re-export Auth and AuthType from storage crate.
pub use storage::rbac::AuthType;
pub use storage::rbac::auth::Auth;

/// The API keys used for auth
#[derive(Clone)]
pub struct AuthKeys {
    /// A key allowing Read or Write operations
    read_write: Option<String>,

    /// Alternative to `read_write` key
    alt_read_write: Option<String>,

    /// A key allowing Read operations
    read_only: Option<String>,

    /// A JWT parser, based on `jwt_secret`, or the read_write key if no JWT secret is set
    jwt_parser: Option<JwtParser>,

    /// Alternative JWT parser, based on `alt_jwt_secret`, or the alt_read_write key if no JWT
    /// secret is set
    alt_jwt_parser: Option<JwtParser>,

    /// Reject JWTs without an `access` claim, instead of giving them manage access
    jwt_require_access_claim: bool,

    /// Table of content, needed to do stateful validation of JWT
    toc: Arc<TableOfContent>,
}

#[derive(Debug)]
pub enum AuthError {
    Unauthorized(String),
    Forbidden(String),
    StorageError(StorageError),
}

impl Display for AuthError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AuthError::Unauthorized(msg) => write!(f, "Unauthorized: {msg}"),
            AuthError::Forbidden(msg) => write!(f, "Forbidden: {msg}"),
            AuthError::StorageError(e) => write!(f, "Storage error: {e}"),
        }
    }
}

/// Log a denied authentication attempt to the audit log when audit is enabled.
/// Used by both REST (actix) and gRPC (tonic) auth middlewares.
pub fn log_denied_auth(
    api: &str,
    remote: Option<String>,
    tracing_id: Option<String>,
    error: &AuthError,
) {
    if is_audit_enabled() {
        audit_log(AuditEvent {
            timestamp: Utc::now(),
            method: None,
            api: Some(api.to_string()),
            auth_type: AuthType::None,
            subject: None,
            remote,
            collection: None,
            tracing_id,
            result: AuditResult::Denied,
            error: Some(error.to_string()),
        });
    }
}

/// Log that a JWT without an `access` claim got manage access, at most once per 10 minutes.
fn warn_missing_access_claim(subject: Option<&str>) {
    const INTERVAL: Duration = Duration::from_secs(10 * 60);
    static LAST_WARNING: Mutex<Option<Instant>> = Mutex::new(None);

    {
        let mut last_warning = LAST_WARNING.lock();
        if last_warning.is_some_and(|last| last.elapsed() < INTERVAL) {
            return;
        }
        *last_warning = Some(Instant::now());
    }

    let subject = subject
        .map(|s| format!(" (subject: {s})"))
        .unwrap_or_default();
    log::warn!(
        "Accepted a JWT without an `access` claim{subject} and gave it manage access. \
         Add an `access` claim to the token, or set `service.jwt_require_access_claim` \
         to reject such tokens",
    );
}

impl AuthKeys {
    fn get_jwt_parser(service_config: &ServiceConfig) -> (Option<JwtParser>, Option<JwtParser>) {
        if service_config.jwt_rbac.unwrap_or_default() {
            let [(config_key, secret), (alt_config_key, alt_secret)] = service_config.jwt_secrets();
            (
                Self::new_jwt_parser(secret, config_key),
                Self::new_jwt_parser(alt_secret, alt_config_key),
            )
        } else {
            (None, None)
        }
    }

    /// An unset or empty secret means no parser.
    ///
    /// # Panics
    ///
    /// Panics if a non-empty secret is rejected as a JWT key, so a misconfigured key fails
    /// at startup instead of silently disabling JWT RBAC.
    fn new_jwt_parser(secret: Option<&str>, config_key: &str) -> Option<JwtParser> {
        let secret = secret.filter(|s| !s.is_empty())?;
        match JwtParser::new(secret) {
            Ok(parser) => Some(parser),
            Err(err) => panic!("invalid `service.{config_key}` for JWT RBAC: {err}"),
        }
    }

    /// Defines the auth scheme given the service config
    ///
    /// Returns None if no scheme is specified.
    pub fn try_create(service_config: &ServiceConfig, toc: Arc<TableOfContent>) -> Option<Self> {
        let non_empty = |k: Option<String>| k.filter(|k| !k.is_empty());
        match (
            non_empty(service_config.api_key.clone()),
            non_empty(service_config.alt_api_key.clone()),
            non_empty(service_config.read_only_api_key.clone()),
        ) {
            (None, None, None) => None,
            (read_write, alt_read_write, read_only) => {
                let (jwt_parser, alt_jwt_parser) = Self::get_jwt_parser(service_config);

                Some(Self {
                    read_write,
                    alt_read_write,
                    read_only,
                    jwt_parser,
                    alt_jwt_parser,
                    jwt_require_access_claim: service_config.jwt_require_access_claim(),
                    toc,
                })
            }
        }
    }

    /// Validate that the specified request is allowed for given keys.
    ///
    /// Returns `(Access, InferenceToken, AuthType, Option<subject>)`.
    pub async fn validate_request<'a>(
        &self,
        get_header: impl Fn(&'a str) -> Option<&'a str>,
    ) -> Result<(Access, InferenceToken, AuthType, Option<String>), AuthError> {
        let Some(key) = Self::extract_key(&get_header) else {
            return Err(AuthError::Unauthorized(
                "Must provide an API key or an Authorization bearer token".to_string(),
            ));
        };

        if self.can_write(key) {
            return Ok((
                Access::full("Read-write access by key"),
                InferenceToken(None),
                AuthType::ApiKey,
                None,
            ));
        }

        if self.can_read(key) {
            return Ok((
                Access::full_ro("Read-only access by key"),
                InferenceToken(None),
                AuthType::ApiKey,
                None,
            ));
        }

        let (claims, errors): (Vec<_>, Vec<_>) =
            [self.jwt_parser.as_ref(), self.alt_jwt_parser.as_ref()]
                .into_iter()
                .flatten()
                .filter_map(|p| p.decode(key))
                .partition_result();

        if let Some(claims) = claims.into_iter().next() {
            let Claims {
                sub,
                exp: _, // already validated on decoding
                access,
                value_exists,
                subject,
            } = claims;

            // Audit logs record the standard `sub` claim. Keep the legacy `subject`
            // claim as a fallback for tokens that only set that one. When both claims
            // are set, `sub` wins.
            let audit_subject = sub.clone().or_else(|| subject.clone());

            if let Some(value_exists) = value_exists {
                // Route the stateful existence check with the caller's routing token
                // (the same header used for their reads) so it lands on the same replica
                // and stays consistent with what those reads see. Seeding from the claim
                // instead would be useless when claims are shared across tokens — it would
                // pin every validation to a single replica.
                let routing_token = get_header(api::HTTP_HEADER_ROUTING_TOKEN)
                    .filter(|token| !token.is_empty())
                    .map(|token| RoutingToken::from_bytes(token.as_bytes()));

                self.validate_value_exists(&value_exists, routing_token)
                    .await?;
            }

            let access = match access {
                Some(access) => access,
                None if self.jwt_require_access_claim => {
                    return Err(AuthError::Unauthorized(
                        "JWT has no `access` claim, which this server requires".to_string(),
                    ));
                }
                None => {
                    // Keep the service warning on the legacy claim only. A `sub` value
                    // must not appear in service logs when audit logging is off.
                    warn_missing_access_claim(subject.as_deref());
                    Access::full("JWT without an `access` claim")
                }
            };

            return Ok((access, InferenceToken(sub), AuthType::Jwt, audit_subject));
        }

        // JTW parser exists, but can't decode the token
        if let Some(error) = errors.into_iter().next() {
            return Err(error);
        }

        // No JTW parser configured
        Err(AuthError::Unauthorized(
            "Invalid API key or JWT".to_string(),
        ))
    }

    /// Validate a request to the internal (p2p) API.
    ///
    /// Only the read-write API keys are accepted here. The internal API carries
    /// consensus and shard traffic, so a read-only key or a JWT with narrowed
    /// claims must never be able to reach it: `Raft` and other peer-to-peer
    /// services do not check per-request `Access`, the key itself is the gate.
    pub fn validate_internal_request<'a>(
        &self,
        get_header: impl Fn(&'a str) -> Option<&'a str>,
    ) -> Result<(Access, AuthType), AuthError> {
        let Some(key) = Self::extract_key(get_header) else {
            return Err(AuthError::Unauthorized(
                "Must provide an API key or an Authorization bearer token".to_string(),
            ));
        };

        if self.can_write(key) {
            return Ok((
                Access::full("Read-write access by key on internal API"),
                AuthType::ApiKey,
            ));
        }

        Err(AuthError::Unauthorized(
            "Internal API requires the read-write API key".to_string(),
        ))
    }

    fn extract_key<'a>(get_header: impl Fn(&'a str) -> Option<&'a str>) -> Option<&'a str> {
        get_header(HTTP_HEADER_API_KEY)
            .or_else(|| get_header("authorization").and_then(|v| v.strip_prefix("Bearer ")))
    }

    async fn validate_value_exists(
        &self,
        value_exists: &ValueExists,
        routing_token: Option<RoutingToken>,
    ) -> Result<(), AuthError> {
        let scroll_req = ScrollRequestInternal {
            offset: None,
            limit: Some(1),
            filter: Some(value_exists.to_filter()),
            with_payload: Some(WithPayloadInterface::Bool(false)),
            with_vector: WithVector::Bool(false),
            order_by: None,
        };

        let res = self
            .toc
            .scroll(
                value_exists.get_collection(),
                scroll_req,
                None,
                routing_token,
                None, // no timeout
                ShardSelectorInternal::All,
                Auth::new_internal(Access::full("JWT stateful validation")),
            )
            .unmeasured(reason("Access checks aren't attributed to the request"))
            .await
            .map_err(|e| {
                #[expect(clippy::wildcard_enum_match_arm, reason = "error handling")]
                match e {
                    StorageError::NotFound { .. } => {
                        AuthError::Forbidden("Invalid JWT, stateful validation failed".to_string())
                    }
                    _ => AuthError::StorageError(e),
                }
            })?;

        if res.points.is_empty() {
            return Err(AuthError::Unauthorized(
                "Invalid JWT, stateful validation failed".to_string(),
            ));
        };

        Ok(())
    }

    /// Check if a key is allowed to read
    #[inline]
    fn can_read(&self, key: &str) -> bool {
        self.read_only
            .as_ref()
            .is_some_and(|ro_key| ct_eq(ro_key, key))
    }

    /// Check if a key is allowed to write
    #[inline]
    fn can_write(&self, key: &str) -> bool {
        let can_write = self
            .read_write
            .as_ref()
            .is_some_and(|rw_key| ct_eq(rw_key, key));
        let alt_can_write = self
            .alt_read_write
            .as_ref()
            .is_some_and(|alt_rw_key| ct_eq(alt_rw_key, key));
        can_write || alt_can_write
    }
}

#[cfg(test)]
mod tests {
    use collection::shards::channel_service::ChannelService;
    use common::budget::ResourceBudget;
    use serde_json::json;
    use storage::rbac::AccessRequirements;
    use tempfile::TempDir;

    use super::*;
    use crate::settings::Settings;

    /// Service config from the bundled defaults, with the given API keys set.
    fn config(api_key: Option<&str>, alt: Option<&str>, read_only: Option<&str>) -> ServiceConfig {
        let mut cfg = Settings::new(None).unwrap().service;
        cfg.api_key = api_key.map(String::from);
        cfg.alt_api_key = alt.map(String::from);
        cfg.read_only_api_key = read_only.map(String::from);
        cfg
    }

    /// An empty, temp-dir backed `TableOfContent`. `try_create` only stores it,
    /// so this is enough to exercise key parsing. `TempDir` must outlive `toc`.
    fn test_toc() -> (Arc<TableOfContent>, TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Settings::new(None).unwrap().storage;
        cfg.storage_path = dir.path().to_path_buf();
        cfg.snapshots_path = dir.path().join("snapshots");
        cfg.temp_path = None;
        let toc = TableOfContent::new(
            &cfg,
            ResourceBudget::default(),
            ChannelService::new(6333, false, None, None),
            0,
            None,
        )
        .unwrap();
        (Arc::new(toc), dir)
    }

    #[test]
    fn empty_api_keys_are_treated_as_unset() {
        let (toc, _dir) = test_toc();
        for cfg in [
            config(Some(""), None, None),
            config(None, None, Some("")),
            config(Some(""), Some(""), Some("")),
        ] {
            assert!(AuthKeys::try_create(&cfg, toc.clone()).is_none());
        }
    }

    #[test]
    fn single_char_api_keys_are_used() {
        let (toc, _dir) = test_toc();

        let rw = AuthKeys::try_create(&config(Some("x"), None, None), toc.clone()).unwrap();
        assert!(rw.can_write("x"));
        assert!(!rw.can_write(""));
        assert!(!rw.can_write("y"));

        let ro = AuthKeys::try_create(&config(None, None, Some("r")), toc).unwrap();
        assert!(ro.can_read("r"));
        assert!(!ro.can_read(""));
        assert!(!ro.can_write("r"));
    }

    #[test]
    fn internal_api_accepts_only_read_write_keys() {
        let (toc, _dir) = test_toc();
        let mut cfg = config(Some("rw"), Some("alt"), Some("ro"));
        cfg.jwt_rbac = Some(true);
        let keys = AuthKeys::try_create(&cfg, toc).unwrap();

        let header = |value: &'static str| move |name: &str| (name == "api-key").then_some(value);
        let bearer =
            |value: &'static str| move |name: &str| (name == "authorization").then_some(value);

        assert!(keys.validate_internal_request(header("rw")).is_ok());
        assert!(keys.validate_internal_request(header("alt")).is_ok());
        assert!(keys.validate_internal_request(bearer("Bearer rw")).is_ok());

        assert!(matches!(
            keys.validate_internal_request(header("ro")),
            Err(AuthError::Unauthorized(_)),
        ));
        assert!(matches!(
            keys.validate_internal_request(bearer("Bearer ro")),
            Err(AuthError::Unauthorized(_)),
        ));
        assert!(matches!(
            keys.validate_internal_request(header("")),
            Err(AuthError::Unauthorized(_)),
        ));
        assert!(matches!(
            keys.validate_internal_request(|_| None),
            Err(AuthError::Unauthorized(_)),
        ));

        let (access, auth_type) = keys.validate_internal_request(header("rw")).unwrap();
        assert!(
            access
                .check_global_access(AccessRequirements::new().manage())
                .is_ok()
        );
        assert!(matches!(auth_type, AuthType::ApiKey));
    }

    #[test]
    fn empty_jwt_secret_is_treated_as_unset() {
        let mut cfg = config(Some(""), Some(""), None);
        cfg.jwt_rbac = Some(true);
        let (parser, alt_parser) = AuthKeys::get_jwt_parser(&cfg);
        assert!(parser.is_none());
        assert!(alt_parser.is_none());
    }

    #[test]
    fn empty_jwt_secret_does_not_affect_other_key() {
        let mut cfg = config(Some(""), Some("x"), None);
        cfg.jwt_rbac = Some(true);
        let (parser, alt_parser) = AuthKeys::get_jwt_parser(&cfg);
        assert!(parser.is_none());
        assert!(alt_parser.is_some());
    }

    #[test]
    fn single_char_jwt_secret_is_used() {
        let mut cfg = config(Some("x"), None, None);
        cfg.jwt_rbac = Some(true);
        let (parser, alt_parser) = AuthKeys::get_jwt_parser(&cfg);
        assert!(parser.is_some());
        assert!(alt_parser.is_none());
    }

    /// Sign `claims` as an HS256 JWT, like a client would.
    fn sign_jwt(claims: serde_json::Value, secret: &str) -> String {
        let key = jsonwebtoken::EncodingKey::from_secret(secret.as_bytes()).unwrap();
        jsonwebtoken::encode(&jsonwebtoken::Header::default(), &claims, &key).unwrap()
    }

    /// Sign a read-only JWT with `secret`, like a client would.
    fn sign_ro_jwt(secret: &str) -> String {
        sign_jwt(json!({ "access": "r" }), secret)
    }

    /// Validate a request that carries `token` as bearer token, and return its access.
    fn validate_bearer(keys: &AuthKeys, token: &str) -> Result<Access, AuthError> {
        let header = format!("Bearer {token}");
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime
            .block_on(
                keys.validate_request(|name| (name == "authorization").then_some(header.as_str())),
            )
            .map(|(access, _, _, _)| access)
    }

    /// JWT RBAC keys with `secret` as API key and `require_access` as `jwt_require_access_claim`.
    fn jwt_keys(secret: &str, require_access: Option<bool>) -> (AuthKeys, TempDir) {
        let (toc, dir) = test_toc();
        let mut cfg = config(Some(secret), None, None);
        cfg.jwt_rbac = Some(true);
        cfg.jwt_require_access_claim = require_access;
        (AuthKeys::try_create(&cfg, toc).unwrap(), dir)
    }

    /// JWT RBAC keys with API key `key` and the given JWT secrets.
    fn jwt_secret_keys(
        jwt_secret: Option<&str>,
        alt_jwt_secret: Option<&str>,
    ) -> (AuthKeys, TempDir) {
        let (toc, dir) = test_toc();
        let mut cfg = config(Some("key"), None, None);
        cfg.jwt_rbac = Some(true);
        cfg.jwt_secret = jwt_secret.map(String::from);
        cfg.alt_jwt_secret = alt_jwt_secret.map(String::from);
        (AuthKeys::try_create(&cfg, toc).unwrap(), dir)
    }

    #[test]
    fn jwt_without_access_claim_gets_manage_access_by_default() {
        let (keys, _dir) = jwt_keys("secret", None);

        for claims in [json!({}), json!({ "Access": "r" })] {
            let token = sign_jwt(claims, "secret");
            assert_eq!(
                validate_bearer(&keys, &token).unwrap(),
                Access::full("Test"),
            );
        }
    }

    #[test]
    fn jwt_with_null_access_claim_is_rejected() {
        for require_access in [None, Some(true)] {
            let (keys, _dir) = jwt_keys("secret", require_access);
            let token = sign_jwt(json!({ "access": null }), "secret");
            assert!(matches!(
                validate_bearer(&keys, &token),
                Err(AuthError::Unauthorized(_)),
            ));
        }
    }

    #[test]
    fn jwt_require_access_claim_rejects_tokens_without_it() {
        let (keys, _dir) = jwt_keys("secret", Some(true));

        // A missing or wrongly cased `access` claim is rejected
        for claims in [json!({}), json!({ "Access": "r" })] {
            let token = sign_jwt(claims, "secret");
            assert!(matches!(
                validate_bearer(&keys, &token),
                Err(AuthError::Unauthorized(_)),
            ));
        }

        let token = sign_jwt(json!({ "access": "r" }), "secret");
        assert_eq!(
            validate_bearer(&keys, &token).unwrap(),
            Access::full_ro("Test"),
        );

        let token = sign_jwt(json!({ "access": "m" }), "secret");
        assert_eq!(
            validate_bearer(&keys, &token).unwrap(),
            Access::full("Test"),
        );
    }

    #[test]
    fn jwt_secret_replaces_api_key_for_jwts() {
        let (keys, _dir) = jwt_secret_keys(Some("jwt"), None);

        assert_eq!(
            validate_bearer(&keys, &sign_ro_jwt("jwt")).unwrap(),
            Access::full_ro("Test"),
        );
        assert!(matches!(
            validate_bearer(&keys, &sign_ro_jwt("key")),
            Err(AuthError::Forbidden(_)),
        ));

        // The API key itself still works
        assert_eq!(validate_bearer(&keys, "key").unwrap(), Access::full("Test"),);
    }

    #[test]
    fn alt_jwt_secret_verifies_jwts() {
        let (keys, _dir) = jwt_secret_keys(Some("jwt"), Some("alt-jwt"));
        for secret in ["jwt", "alt-jwt"] {
            assert_eq!(
                validate_bearer(&keys, &sign_ro_jwt(secret)).unwrap(),
                Access::full_ro("Test"),
            );
        }
        assert!(validate_bearer(&keys, &sign_ro_jwt("key")).is_err());

        // Only the alternative secret set
        let (keys, _dir) = jwt_secret_keys(None, Some("alt-jwt"));
        assert!(validate_bearer(&keys, &sign_ro_jwt("alt-jwt")).is_ok());
        assert!(validate_bearer(&keys, &sign_ro_jwt("key")).is_err());
    }

    #[test]
    fn jwts_are_signed_with_api_key_without_jwt_secret() {
        for jwt_secret in [None, Some("")] {
            let (keys, _dir) = jwt_secret_keys(jwt_secret, None);
            assert_eq!(
                validate_bearer(&keys, &sign_ro_jwt("key")).unwrap(),
                Access::full_ro("Test"),
            );
        }
    }

    /// Validate a request that carries `token` as bearer token, and return its audit subject.
    fn validate_bearer_subject(keys: &AuthKeys, token: &str) -> Option<String> {
        let header = format!("Bearer {token}");
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime
            .block_on(
                keys.validate_request(|name| (name == "authorization").then_some(header.as_str())),
            )
            .unwrap()
            .3
    }

    #[test]
    fn jwt_audit_subject_uses_sub_claim() {
        let (keys, _dir) = jwt_keys("secret", None);

        // The standard `sub` claim is recorded in the audit subject
        let token = sign_jwt(json!({ "access": "r", "sub": "user-1" }), "secret");
        assert_eq!(
            validate_bearer_subject(&keys, &token),
            Some("user-1".to_string()),
        );

        // The legacy `subject` claim still works when `sub` is absent
        let token = sign_jwt(json!({ "access": "r", "subject": "legacy" }), "secret");
        assert_eq!(
            validate_bearer_subject(&keys, &token),
            Some("legacy".to_string()),
        );

        // `sub` wins when both claims are present
        let token = sign_jwt(
            json!({ "access": "r", "sub": "user-1", "subject": "legacy" }),
            "secret",
        );
        assert_eq!(
            validate_bearer_subject(&keys, &token),
            Some("user-1".to_string()),
        );

        let token = sign_jwt(json!({ "access": "r" }), "secret");
        assert_eq!(validate_bearer_subject(&keys, &token), None);
    }
}
