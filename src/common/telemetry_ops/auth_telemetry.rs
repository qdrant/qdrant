use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use segment::common::anonymize::Anonymize;
use serde::Serialize;

use crate::common::auth::api_keys::{ApiKeyStore, KeyReload, NamedKey};

/// Where the API keys of this node come from.
#[derive(Serialize, Clone, Copy, Debug, JsonSchema, Anonymize)]
#[serde(rename_all = "snake_case")]
pub enum ApiKeySource {
    /// `service.api_key`, `service.alt_api_key` and `service.read_only_api_key`.
    Config,
    /// `service.api_key_dir` and `service.read_only_api_key_dir`, reloaded when they change.
    Directory,
}

/// The API keys of this node, by name. Never the keys themselves.
#[derive(Serialize, Clone, Debug, JsonSchema, Anonymize)]
pub struct AuthTelemetry {
    #[anonymize(false)]
    pub source: ApiKeySource,

    /// Names of the accepted read-write keys.
    pub read_write_keys: Vec<String>,

    /// Names of the accepted read-only keys.
    pub read_only_keys: Vec<String>,

    /// Whether this node has a key to send to its peers.
    pub peer_key: bool,

    /// The last time the key directories were read.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_reload: Option<KeyReloadTelemetry>,
}

#[derive(Serialize, Clone, Debug, JsonSchema, Anonymize)]
pub struct KeyReloadTelemetry {
    pub time: DateTime<Utc>,

    /// Why reading the key directories failed. The keys read before are still used then.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl AuthTelemetry {
    pub fn collect(api_keys: &ApiKeyStore) -> Self {
        let names = |keys: &[NamedKey]| keys.iter().map(|key| key.name.clone()).collect();
        let keys = api_keys.current();
        let last_reload = api_keys.last_reload();

        Self {
            source: match last_reload {
                Some(_) => ApiKeySource::Directory,
                None => ApiKeySource::Config,
            },
            read_write_keys: names(keys.read_write()),
            read_only_keys: names(keys.read_only()),
            peer_key: api_keys.internal_api_key().peer_key().is_some(),
            last_reload: last_reload
                .map(|KeyReload { time, error }| KeyReloadTelemetry { time, error }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::settings::Settings;

    #[test]
    fn names_only() {
        let mut settings = Settings::new(None).unwrap();
        settings.service.api_key = Some("secret-rw".to_string());
        settings.service.read_only_api_key = Some("secret-ro".to_string());
        let api_keys = ApiKeyStore::init(&settings).unwrap().unwrap();

        let telemetry = AuthTelemetry::collect(&api_keys);
        assert!(matches!(telemetry.source, ApiKeySource::Config));
        assert_eq!(telemetry.read_write_keys, ["api_key"]);
        assert_eq!(telemetry.read_only_keys, ["read_only_api_key"]);
        assert!(telemetry.peer_key);
        assert!(telemetry.last_reload.is_none());

        let json = serde_json::to_string(&telemetry).unwrap();
        assert!(!json.contains("secret"));
    }

    #[test]
    fn key_directory() {
        let dir = tempfile::tempdir().unwrap();
        fs_err::write(dir.path().join("primary"), "secret").unwrap();
        let mut settings = Settings::new(None).unwrap();
        settings.service.api_key_dir = Some(dir.path().to_path_buf());
        let api_keys = ApiKeyStore::init(&settings).unwrap().unwrap();

        let telemetry = AuthTelemetry::collect(&api_keys);
        assert!(matches!(telemetry.source, ApiKeySource::Directory));
        assert_eq!(telemetry.read_write_keys, ["primary"]);
        assert!(telemetry.read_only_keys.is_empty());
        assert!(telemetry.peer_key);
        assert!(telemetry.last_reload.unwrap().error.is_none());
    }
}
