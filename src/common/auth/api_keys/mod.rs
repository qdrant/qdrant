//! The API keys of this node: the keys it accepts, and the key it sends to its peers.
//!
//! The keys come from the static `service.api_key`, `service.alt_api_key` and
//! `service.read_only_api_key`, or from key directories (`service.api_key_dir` and
//! `service.read_only_api_key_dir`) which are reloaded when their files change.

mod dir_loader;
mod key_dirs;
mod key_set;
mod watcher;

use std::sync::Arc;

use anyhow::Context as _;
use api::grpc::internal_api_key::InternalApiKey;
use arc_swap::{ArcSwap, Guard};
use chrono::{DateTime, Utc};
use parking_lot::Mutex;

use self::key_dirs::{KeyDirs, PRIMARY_KEY_NAME};
use self::key_set::JwtRbac;
pub use self::key_set::{ApiKeySet, NamedKey};
use self::watcher::{KeyWatcher, PrimaryKey};
use crate::settings::{ServiceConfig, Settings};

/// The API keys of this node, shared by the REST, gRPC and internal gRPC servers, and by
/// everything that talks to peers.
#[derive(Clone)]
pub struct ApiKeyStore {
    /// The keys this node accepts.
    keys: Arc<ArcSwap<ApiKeySet>>,

    /// The keys this node uses towards its peers.
    internal_api_key: InternalApiKey,

    /// The last time the key directories were read. `None` for static keys.
    last_reload: Option<Arc<Mutex<KeyReload>>>,
}

/// An attempt to read the key directories.
#[derive(Clone, Debug)]
pub struct KeyReload {
    pub time: DateTime<Utc>,

    /// Why reading failed. The keys read before are still used then.
    pub error: Option<String>,
}

impl ApiKeyStore {
    /// Load the configured API keys. Keys from key directories are reloaded on a background
    /// thread when the files change.
    ///
    /// Returns `None` if no key is configured, then authentication is disabled.
    ///
    /// # Errors
    ///
    /// If the configured keys can't be used, Qdrant must not start.
    pub fn init(settings: &Settings) -> anyhow::Result<Option<Self>> {
        let Some(dirs) = KeyDirs::from_config(&settings.service) else {
            return Self::from_static_config(settings);
        };

        let (store, watcher) = Self::from_key_dirs(settings, dirs)?;
        watcher
            .spawn()
            .context("failed to start the API key watcher")?;
        Ok(Some(store))
    }

    fn from_static_config(settings: &Settings) -> anyhow::Result<Option<Self>> {
        let Some(keys) =
            ApiKeySet::from_static_config(&settings.service).map_err(anyhow::Error::msg)?
        else {
            return Ok(None);
        };

        // Peers accept either read-write key, so `alt_api_key` is sent if `api_key` is unset.
        // Any accepted key works for calling back into this node.
        let peer_key = keys.read_write().first();
        let peer_value = peer_key.map(|key| key.value.as_str());
        let internal_api_key = match InternalApiKey::new(peer_value, peer_value) {
            Ok(internal_api_key) => internal_api_key,
            Err(err) if settings.cluster.enabled => {
                let name = peer_key.map(|key| key.name.as_str()).unwrap_or_default();
                anyhow::bail!("`service.{name}` can't be sent to peers: {err}");
            }
            // Not sent to anyone in single node mode
            Err(_) => InternalApiKey::none(),
        };

        Ok(Some(Self {
            keys: Arc::new(ArcSwap::from_pointee(keys)),
            internal_api_key,
            last_reload: None,
        }))
    }

    /// Load the keys in the key directories, and the watcher that keeps them up to date.
    fn from_key_dirs(settings: &Settings, dirs: KeyDirs) -> anyhow::Result<(Self, KeyWatcher)> {
        check_no_static_keys(&settings.service)?;

        let jwt_rbac = JwtRbac::from_config(&settings.service);
        let loaded = dirs.read().context("failed to read API keys")?;
        let keys = loaded.key_set(&jwt_rbac).map_err(anyhow::Error::msg)?;

        // In cluster mode this node must send a key its peers accept
        let primary_key = match dirs.read_write() {
            Some(dir) if settings.cluster.enabled => {
                if loaded.primary().is_none() {
                    anyhow::bail!(
                        "no `{PRIMARY_KEY_NAME}` API key in {}, in cluster mode it is needed to \
                         authenticate to peers",
                        dir.display(),
                    );
                }
                PrimaryKey::Required
            }
            Some(_) | None => PrimaryKey::Optional,
        };

        let peer_key = loaded.primary().map(|key| key.value.clone());
        let callback_key = loaded.callback().map(|key| key.value.as_str());
        let internal_api_key = InternalApiKey::new(peer_key.as_deref(), callback_key)?;

        loaded.log(&dirs, &jwt_rbac);

        let store = Self {
            keys: Arc::new(ArcSwap::from_pointee(keys)),
            internal_api_key,
            last_reload: Some(Arc::new(Mutex::new(KeyReload {
                time: Utc::now(),
                error: None,
            }))),
        };
        let watcher = KeyWatcher {
            dirs,
            jwt_rbac,
            primary_key,
            store: store.clone(),
            loaded,
            peer_key,
        };

        Ok((store, watcher))
    }

    /// The keys this node uses towards its peers.
    pub fn internal_api_key(&self) -> &InternalApiKey {
        &self.internal_api_key
    }

    /// The last time the key directories were read. `None` for static keys.
    pub fn last_reload(&self) -> Option<KeyReload> {
        self.last_reload
            .as_ref()
            .map(|last_reload| last_reload.lock().clone())
    }

    fn record_reload(&self, error: Option<String>) {
        if let Some(last_reload) = &self.last_reload {
            *last_reload.lock() = KeyReload {
                time: Utc::now(),
                error,
            };
        }
    }

    /// The keys accepted right now. Keep the guard short-lived, never across an `.await`.
    pub fn current(&self) -> Guard<Arc<ApiKeySet>> {
        self.keys.load()
    }
}

/// Keys from key directories replace the static keys, so both must not be set.
fn check_no_static_keys(service_config: &ServiceConfig) -> anyhow::Result<()> {
    let static_keys: Vec<_> = [
        ("api_key", &service_config.api_key),
        ("alt_api_key", &service_config.alt_api_key),
        ("read_only_api_key", &service_config.read_only_api_key),
    ]
    .into_iter()
    .filter(|(_, key)| key.as_deref().is_some_and(|key| !key.is_empty()))
    .map(|(name, _)| format!("`service.{name}`"))
    .collect();

    if !static_keys.is_empty() {
        anyhow::bail!(
            "{} can't be set together with `service.api_key_dir` or \
             `service.read_only_api_key_dir`, remove it to use the keys from the key directories",
            static_keys.join(", "),
        );
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer_and_callback_key(settings: &Settings) -> (Option<String>, Option<String>) {
        let internal_api_key = ApiKeyStore::init(settings)
            .unwrap()
            .map(|keys| keys.internal_api_key().clone())
            .unwrap_or_else(InternalApiKey::none);
        let peer_key = internal_api_key
            .peer_key()
            .map(|key| key.to_str().unwrap().to_string());
        (peer_key, internal_api_key.callback_key())
    }

    #[test]
    fn empty_api_keys_are_not_sent_to_peers() {
        let mut settings = Settings::new(None).unwrap();

        settings.service.api_key = Some(String::new());
        settings.service.alt_api_key = Some(String::new());
        assert_eq!(peer_and_callback_key(&settings), (None, None));

        settings.service.api_key = Some("x".to_string());
        let x = Some("x".to_string());
        assert_eq!(peer_and_callback_key(&settings), (x.clone(), x));

        // Peers accept either key, so `alt_api_key` is sent if `api_key` is unset
        settings.service.api_key = Some(String::new());
        settings.service.alt_api_key = Some("alt".to_string());
        let alt = Some("alt".to_string());
        assert_eq!(peer_and_callback_key(&settings), (alt.clone(), alt));

        // The read-only key is never sent to peers
        settings.service.alt_api_key = None;
        settings.service.read_only_api_key = Some("ro".to_string());
        assert_eq!(peer_and_callback_key(&settings), (None, None));
    }

    #[test]
    fn api_key_that_cant_be_sent_to_peers_fails_in_cluster_mode() {
        let mut settings = Settings::new(None).unwrap();
        settings.service.api_key = Some("not\nvalid".to_string());

        settings.cluster.enabled = false;
        assert!(ApiKeyStore::init(&settings).unwrap().is_some());

        settings.cluster.enabled = true;
        assert!(ApiKeyStore::init(&settings).is_err());
    }

    /// A key directory with the given files.
    struct KeyDir {
        dir: tempfile::TempDir,
    }

    impl KeyDir {
        fn new(files: &[(&str, &str)]) -> Self {
            let key_dir = Self {
                dir: tempfile::tempdir().unwrap(),
            };
            key_dir.write(files);
            key_dir
        }

        fn path(&self) -> std::path::PathBuf {
            self.dir.path().to_path_buf()
        }

        fn write(&self, files: &[(&str, &str)]) {
            for entry in fs_err::read_dir(self.dir.path()).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    fs_err::remove_dir_all(path).unwrap();
                } else {
                    fs_err::remove_file(path).unwrap();
                }
            }
            for (name, key) in files {
                fs_err::write(self.dir.path().join(name), key).unwrap();
            }
        }
    }

    fn load(
        settings: &Settings,
        read_write: Option<&KeyDir>,
        read_only: Option<&KeyDir>,
    ) -> anyhow::Result<(ApiKeyStore, KeyWatcher)> {
        let dirs = KeyDirs::new(read_write.map(KeyDir::path), read_only.map(KeyDir::path));
        ApiKeyStore::from_key_dirs(settings, dirs.unwrap())
    }

    fn cluster_settings() -> Settings {
        let mut settings = Settings::new(None).unwrap();
        settings.cluster.enabled = true;
        settings
    }

    fn peer_key(store: &ApiKeyStore) -> Option<String> {
        store
            .internal_api_key()
            .peer_key()
            .map(|key| key.to_str().unwrap().to_string())
    }

    fn accepts(store: &ApiKeyStore, key: &str) -> Option<String> {
        store.current().match_read_write(key).map(str::to_string)
    }

    #[test]
    fn key_dirs_refuse_static_keys() {
        let dir = KeyDir::new(&[("primary", "secret")]);
        for set_static_key in [
            |settings: &mut Settings| settings.service.api_key = Some("x".to_string()),
            |settings: &mut Settings| settings.service.alt_api_key = Some("x".to_string()),
            |settings: &mut Settings| settings.service.read_only_api_key = Some("x".to_string()),
        ] {
            let mut settings = Settings::new(None).unwrap();
            set_static_key(&mut settings);
            assert!(load(&settings, Some(&dir), None).is_err());
            assert!(load(&settings, None, Some(&dir)).is_err());
        }

        // Empty is unset
        let mut settings = Settings::new(None).unwrap();
        settings.service.api_key = Some(String::new());
        assert!(load(&settings, Some(&dir), None).is_ok());
    }

    #[test]
    fn jwt_secret_replaces_dir_keys_for_jwts() {
        let verifies = |store: &ApiKeyStore, secret: &str| {
            let key = jsonwebtoken::EncodingKey::from_secret(secret.as_bytes()).unwrap();
            let header = jsonwebtoken::Header::default();
            let token = jsonwebtoken::encode(&header, &serde_json::json!({}), &key).unwrap();
            store
                .current()
                .jwt_parsers()
                .iter()
                .any(|parser| parser.decode(&token).is_some_and(|claims| claims.is_ok()))
        };

        let rw = KeyDir::new(&[("primary", "key-1"), ("other", "key-2")]);
        let mut settings = Settings::new(None).unwrap();
        settings.service.jwt_rbac = Some(true);

        let (store, _watcher) = load(&settings, Some(&rw), None).unwrap();
        assert!(verifies(&store, "key-1"));
        assert!(verifies(&store, "key-2"));

        // With a separate JWT secret, the keys in the directory no longer verify JWTs
        settings.service.jwt_secret = Some("jwt".to_string());
        let (store, _watcher) = load(&settings, Some(&rw), None).unwrap();
        assert!(verifies(&store, "jwt"));
        assert!(!verifies(&store, "key-1"));
        assert!(!verifies(&store, "key-2"));
    }

    #[test]
    fn missing_key_dir_fails_startup() {
        let dir = KeyDir::new(&[]);
        let dirs = KeyDirs::new(Some(dir.path().join("missing")), None).unwrap();
        let settings = Settings::new(None).unwrap();
        assert!(ApiKeyStore::from_key_dirs(&settings, dirs).is_err());
    }

    #[test]
    fn cluster_mode_needs_primary_key() {
        let dir = KeyDir::new(&[("next", "secret")]);

        let mut settings = Settings::new(None).unwrap();
        settings.cluster.enabled = false;
        let (store, _) = load(&settings, Some(&dir), None).unwrap();
        assert_eq!(peer_key(&store), None);
        assert_eq!(
            store.internal_api_key().callback_key().as_deref(),
            Some("secret")
        );

        let settings = cluster_settings();
        assert!(load(&settings, Some(&dir), None).is_err());

        // Read-only keys are never sent to peers
        assert!(load(&settings, None, Some(&dir)).is_ok());
    }

    #[test]
    fn empty_key_dir_rejects_everything() {
        let dir = KeyDir::new(&[]);
        let settings = Settings::new(None).unwrap();
        let (store, _) = load(&settings, Some(&dir), Some(&dir)).unwrap();
        let keys = store.current();
        assert_eq!(keys.match_read_write(""), None);
        assert_eq!(keys.match_read_only(""), None);
        assert!(keys.jwt_parsers().is_empty());
        assert_eq!(peer_key(&store), None);
    }

    #[test]
    fn rotate_keys() {
        let dir = KeyDir::new(&[("primary", "key-1")]);
        let (store, mut watcher) = load(&cluster_settings(), Some(&dir), None).unwrap();
        assert_eq!(accepts(&store, "key-1").as_deref(), Some("primary"));
        assert_eq!(peer_key(&store).as_deref(), Some("key-1"));

        // 1. Add the new key, accepted but not sent yet
        dir.write(&[("primary", "key-1"), ("next", "key-2")]);
        watcher.reload();
        assert_eq!(accepts(&store, "key-1").as_deref(), Some("primary"));
        assert_eq!(accepts(&store, "key-2").as_deref(), Some("next"));
        assert_eq!(peer_key(&store).as_deref(), Some("key-1"));

        // 2. Send the new key, still accept the old one
        dir.write(&[("primary", "key-2"), ("previous", "key-1")]);
        watcher.reload();
        assert_eq!(accepts(&store, "key-1").as_deref(), Some("previous"));
        assert_eq!(accepts(&store, "key-2").as_deref(), Some("primary"));
        assert_eq!(peer_key(&store).as_deref(), Some("key-2"));
        assert_eq!(
            store.internal_api_key().callback_key().as_deref(),
            Some("key-2")
        );

        // 3. Remove the old key
        dir.write(&[("primary", "key-2")]);
        watcher.reload();
        assert_eq!(accepts(&store, "key-1"), None);
        assert_eq!(accepts(&store, "key-2").as_deref(), Some("primary"));
        assert_eq!(peer_key(&store).as_deref(), Some("key-2"));
    }

    #[test]
    fn failed_reload_keeps_keys() {
        let dir = KeyDir::new(&[("primary", "key-1")]);
        let settings = Settings::new(None).unwrap();
        let (store, mut watcher) = load(&settings, Some(&dir), None).unwrap();

        let path = dir.path();
        fs_err::rename(&path, path.with_extension("moved")).unwrap();
        watcher.reload();
        assert_eq!(accepts(&store, "key-1").as_deref(), Some("primary"));
        assert_eq!(peer_key(&store).as_deref(), Some("key-1"));
        fs_err::rename(path.with_extension("moved"), &path).unwrap();

        // An empty directory is read fine, and rejects everything
        dir.write(&[]);
        watcher.reload();
        assert_eq!(accepts(&store, "key-1"), None);
    }

    #[test]
    fn removed_primary_key_is_still_sent() {
        let dir = KeyDir::new(&[("primary", "key-1"), ("other", "key-2")]);
        let (store, mut watcher) = load(&cluster_settings(), Some(&dir), None).unwrap();

        dir.write(&[("other", "key-2")]);
        watcher.reload();
        assert_eq!(accepts(&store, "key-1"), None);
        assert_eq!(peer_key(&store).as_deref(), Some("key-1"));
        // Peers must call back with a key this node accepts
        assert_eq!(
            store.internal_api_key().callback_key().as_deref(),
            Some("key-2")
        );
    }

    #[test]
    fn read_only_keys_from_dir() {
        let rw_dir = KeyDir::new(&[("primary", "rw")]);
        let ro_dir = KeyDir::new(&[("reader", "ro"), ("both", "rw")]);
        let settings = Settings::new(None).unwrap();
        let (store, _) = load(&settings, Some(&rw_dir), Some(&ro_dir)).unwrap();
        let keys = store.current();
        assert_eq!(keys.match_read_only("ro"), Some("reader"));
        assert_eq!(keys.match_read_write("ro"), None);
        // A key in both directories grants read-write access
        assert_eq!(keys.match_read_write("rw"), Some("primary"));
    }

    /// Kubernetes updates a mounted secret by swapping the `..data` link to a new directory.
    #[cfg(unix)]
    #[test]
    fn watcher_picks_up_kubernetes_secret_update() {
        use std::time::{Duration, Instant};

        use fs_err::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let mount = |version: &str, files: &[(&str, &str)]| {
            let version_dir = dir.path().join(version);
            fs_err::create_dir(&version_dir).unwrap();
            for (name, key) in files {
                fs_err::write(version_dir.join(name), key).unwrap();
                let link = dir.path().join(name);
                if !link.exists() {
                    symlink(format!("..data/{name}"), link).unwrap();
                }
            }
            // Swap atomically, like Kubernetes
            let tmp = dir.path().join("..data_tmp");
            symlink(version, &tmp).unwrap();
            fs_err::rename(&tmp, dir.path().join("..data")).unwrap();
        };

        mount("..v1", &[("primary", "key-1")]);
        let dirs = KeyDirs::new(Some(dir.path().to_path_buf()), None).unwrap();
        let settings = Settings::new(None).unwrap();
        let (store, watcher) = ApiKeyStore::from_key_dirs(&settings, dirs).unwrap();
        watcher.spawn().unwrap();
        assert_eq!(accepts(&store, "key-1").as_deref(), Some("primary"));

        // Let the watcher start, so it has to notice the change below
        std::thread::sleep(Duration::from_millis(500));
        mount("..v2", &[("primary", "key-2"), ("previous", "key-1")]);

        // Far less than the poll interval, so this is the file watcher. A read during the
        // update may see part of it, the events that follow trigger another read. New keys
        // are accepted just before the new primary key is sent, so wait for both.
        let deadline = Instant::now() + Duration::from_secs(10);
        while accepts(&store, "key-2").as_deref() != Some("primary")
            || accepts(&store, "key-1").as_deref() != Some("previous")
            || peer_key(&store).as_deref() != Some("key-2")
        {
            assert!(Instant::now() < deadline, "key change not picked up");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}
