use std::borrow::Cow;
use std::{env, io};

use api::grpc::transport_channel_pool::{
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_GRPC_TIMEOUT, DEFAULT_KEEPALIVE_INTERVAL,
    DEFAULT_KEEPALIVE_TIMEOUT, DEFAULT_POOL_SIZE,
};
use collection::common::snapshots_manager::SnapshotsStorageConfig;
use collection::operations::validation;
use collection::shards::shard::PeerId;
use common::flags::FeatureFlags;
use config::{Config, ConfigError, Environment, File, FileFormat, Source};
use serde::Deserialize;
use storage::content_manager::errors::StorageError;
use storage::types::StorageConfig;
use url::Url;
use validator::{Validate, ValidationError};

use crate::common::audit::AuditConfig;
use crate::common::debugger::DebuggerConfig;
use crate::common::inference::config::InferenceConfig;
use crate::common::snapshot_url_allowlist::SnapshotUrlAllowlist;
use crate::tracing;

const MAX_PEER_ID: u64 = (1 << 53) - 1;

const DEFAULT_CONFIG: &str = include_str!("../config/config.yaml");

#[derive(Debug, Deserialize, Validate, Clone)]
pub struct ServiceConfig {
    #[validate(length(min = 1))]
    pub host: String,
    pub http_port: u16,
    pub grpc_port: Option<u16>, // None means that gRPC is disabled

    /// If specified, qdrant will serve a separate service for `/metrics` on this port.
    /// Separate port is not protected by API keys and dedicated for internal monitoring systems.
    /// This port should not be exposed to untrusted networks.
    #[serde(default)]
    pub metrics_port: Option<u16>,

    pub max_request_size_mb: usize,
    pub max_workers: Option<usize>,
    /// Keep-alive timeout for incoming HTTP connections in seconds.
    #[serde(default = "default_http_keep_alive_timeout_sec")]
    #[validate(range(min = 1))]
    pub http_keep_alive_timeout_sec: u64,
    /// Timeout for reading HTTP request data from clients in seconds.
    #[serde(default = "default_http_client_request_timeout_sec")]
    #[validate(range(min = 1))]
    pub http_client_request_timeout_sec: u64,
    /// Timeout for client disconnect handling in seconds.
    #[serde(default = "default_http_client_disconnect_timeout_sec")]
    #[validate(range(min = 1))]
    pub http_client_disconnect_timeout_sec: u64,
    #[serde(default = "default_cors")]
    pub enable_cors: bool,
    #[serde(default)]
    pub enable_tls: bool,
    #[serde(default)]
    pub verify_https_client_certificate: bool,
    pub api_key: Option<String>,

    /// Same as `api_key`, can be used for rolling key rotation.
    pub alt_api_key: Option<String>,

    pub read_only_api_key: Option<String>,
    #[serde(default)]
    pub jwt_rbac: Option<bool>,

    /// Reject JWTs that have no `access` claim.
    ///
    /// Disabled by default, a JWT without an `access` claim then gets manage access.
    #[serde(default)]
    pub jwt_require_access_claim: Option<bool>,

    /// Secret that JWTs are signed with, instead of `api_key`.
    ///
    /// If neither this nor `alt_jwt_secret` is set, JWTs are signed with `api_key` or
    /// `alt_api_key`. If either is set, the API keys no longer verify JWTs.
    pub jwt_secret: Option<String>,

    /// Same as `jwt_secret`, can be used for rolling secret rotation.
    pub alt_jwt_secret: Option<String>,

    /// Enforce API key / JWT authentication on the internal (p2p) gRPC API.
    ///
    /// Enabled by default. Peers forward `api_key` (or `alt_api_key` if
    /// `api_key` is unset) on internal gRPC requests, and the receiving side
    /// accepts `api_key` or `alt_api_key`.
    /// Has no effect when no API key is configured.
    #[serde(default)]
    pub enforce_internal_auth: Option<bool>,

    #[serde(default)]
    pub hide_jwt_dashboard: Option<bool>,

    /// Directory where static files are served from.
    /// For example, the Web-UI should be placed here.
    #[serde(default)]
    pub static_content_dir: Option<String>,

    /// If serving of the static content is enabled.
    /// This includes the Web-UI. True by default.
    #[serde(default)]
    pub enable_static_content: Option<bool>,

    /// How much time is considered too long for a query to execute.
    pub slow_query_secs: Option<f32>,

    /// Whether to enable reporting of measured hardware utilization in API responses.
    #[serde(default)]
    pub hardware_reporting: Option<bool>,

    /// Global prefix for metrics.
    #[serde(default)]
    #[validate(custom(function = validate_metrics_prefix))]
    pub metrics_prefix: Option<String>,

    /// Whether to allow snapshot recovery from remote URLs (http/https).
    /// If disabled, snapshot recovery will only work with local files and uploads.
    /// Disabling this can mitigate SSRF risks in environments where the Qdrant node
    /// has access to internal resources that should not be reachable by users.
    /// Snapshot shard transfers between cluster peers keep working.
    #[serde(default = "default_snapshot_url_recovery")]
    pub enable_snapshot_url_recovery: bool,

    /// Remote targets that snapshots may be recovered from, as `scheme://host[:port][/path]`.
    /// The host and the path may contain `*` as wildcard.
    /// If not set, snapshots can be recovered from any remote URL.
    /// If set, a remote URL must match one of the entries, and redirects must stay within them.
    /// Snapshot shard transfers between cluster peers keep working.
    #[serde(default)]
    pub snapshot_url_recovery_allowlist: Option<SnapshotUrlAllowlist>,

    /// Whether to enable `PATCH /cluster/consensus_state`, which changes consensus state
    /// of a single peer without going through consensus.
    /// Last resort tool to repair broken clusters. Disabled by default.
    #[serde(default)]
    pub enable_consensus_state_patch: bool,
}

impl ServiceConfig {
    pub fn hardware_reporting(&self) -> bool {
        self.hardware_reporting.unwrap_or_default()
    }

    pub fn enforce_internal_auth(&self) -> bool {
        self.enforce_internal_auth.unwrap_or(true)
    }

    pub fn jwt_require_access_claim(&self) -> bool {
        self.jwt_require_access_claim.unwrap_or(false)
    }

    /// Secrets that verify JWTs, with the name of their setting.
    ///
    /// `jwt_secret` and `alt_jwt_secret`, or `api_key` and `alt_api_key` if neither is set.
    /// Empty values count as unset.
    pub fn jwt_secrets(&self) -> [(&'static str, Option<&str>); 2] {
        fn non_empty(value: &Option<String>) -> Option<&str> {
            value.as_deref().filter(|v| !v.is_empty())
        }

        if self.has_separate_jwt_secret() {
            [
                ("jwt_secret", non_empty(&self.jwt_secret)),
                ("alt_jwt_secret", non_empty(&self.alt_jwt_secret)),
            ]
        } else {
            [
                ("api_key", non_empty(&self.api_key)),
                ("alt_api_key", non_empty(&self.alt_api_key)),
            ]
        }
    }

    /// Whether `jwt_secret` or `alt_jwt_secret` is set, so JWTs are not signed with the API keys.
    pub fn has_separate_jwt_secret(&self) -> bool {
        [&self.jwt_secret, &self.alt_jwt_secret]
            .into_iter()
            .any(|secret| secret.as_deref().is_some_and(|s| !s.is_empty()))
    }

    /// Whether the Web UI hides its JWT generator.
    ///
    /// Always hidden with a separate JWT secret: the Web UI signs tokens with the API key it
    /// is given, so they would not be valid.
    pub fn hide_jwt_dashboard(&self) -> Option<bool> {
        if self.has_separate_jwt_secret() {
            Some(true)
        } else {
            self.hide_jwt_dashboard
        }
    }

    /// Check whether snapshots may be recovered from the given remote (http/https) URL.
    ///
    /// Must be checked before connecting to a URL a user provided.
    pub fn check_snapshot_url_recovery(&self, url: &Url) -> Result<(), StorageError> {
        if !self.enable_snapshot_url_recovery {
            return Err(StorageError::forbidden(
                "Snapshot recovery from remote URLs is disabled in the configuration",
            ));
        }

        if let Some(allowlist) = &self.snapshot_url_recovery_allowlist
            && !allowlist.is_allowed(url)
        {
            return Err(StorageError::forbidden(
                "Snapshot recovery from this remote URL is not allowed, \
                 it does not match service.snapshot_url_recovery_allowlist in the configuration",
            ));
        }

        Ok(())
    }
}

#[derive(Debug, Deserialize, Clone, Default, Validate)]
pub struct ClusterConfig {
    pub enabled: bool, // disabled by default
    #[serde(default)]
    #[validate(range(min = 1, max = MAX_PEER_ID))]
    pub peer_id: Option<PeerId>,
    #[serde(default = "default_timeout_ms")]
    #[validate(range(min = 1))]
    pub grpc_timeout_ms: u64,
    #[serde(default = "default_connection_timeout_ms")]
    #[validate(range(min = 1))]
    pub connection_timeout_ms: u64,
    #[serde(default)]
    #[validate(nested)]
    pub p2p: P2pConfig,
    #[serde(default)]
    #[validate(nested)]
    pub consensus: ConsensusConfig,
    #[serde(default)]
    pub resharding_enabled: bool, // disabled by default
}

#[derive(Debug, Deserialize, Clone, Validate)]
pub struct P2pConfig {
    /// Host or IP address to bind the internal (p2p) gRPC listener to.
    /// Defaults to `service.host` when not set. Set this to an internal
    /// interface to keep the internal port off the interface that serves
    /// the public API.
    #[validate(length(min = 1))]
    #[serde(default)]
    pub host: Option<String>,
    #[serde(default)]
    pub port: Option<u16>,
    #[serde(default = "default_connection_pool_size")]
    #[validate(range(min = 1))]
    pub connection_pool_size: usize,
    #[serde(default)]
    pub enable_tls: bool,
    #[serde(default = "default_keepalive_interval_ms")]
    #[validate(range(min = 1))]
    pub keepalive_interval_ms: u64,
    #[serde(default = "default_keepalive_timeout_ms")]
    #[validate(range(min = 1))]
    pub keepalive_timeout_ms: u64,
}

impl Default for P2pConfig {
    fn default() -> Self {
        P2pConfig {
            host: None,
            port: None,
            connection_pool_size: default_connection_pool_size(),
            enable_tls: false,
            keepalive_interval_ms: default_keepalive_interval_ms(),
            keepalive_timeout_ms: default_keepalive_timeout_ms(),
        }
    }
}

#[derive(Debug, Deserialize, Clone, Validate)]
pub struct ConsensusConfig {
    #[serde(default = "default_max_message_queue_size")]
    pub max_message_queue_size: usize, // controls the back-pressure at the Raft level
    #[serde(default = "default_tick_period_ms")]
    #[validate(range(min = 1))]
    pub tick_period_ms: u64,
    #[serde(default = "default_bootstrap_timeout_sec")]
    #[validate(range(min = 1))]
    pub bootstrap_timeout_sec: u64,
    #[validate(range(min = 1))]
    #[serde(default = "default_message_timeout_tics")]
    pub message_timeout_ticks: u64,
    /// Compact WAL when it grows to enough applied entries
    #[serde(default = "default_compact_wal_entries")]
    pub compact_wal_entries: u64,
}

impl Default for ConsensusConfig {
    fn default() -> Self {
        ConsensusConfig {
            max_message_queue_size: default_max_message_queue_size(),
            tick_period_ms: default_tick_period_ms(),
            bootstrap_timeout_sec: default_bootstrap_timeout_sec(),
            message_timeout_ticks: default_message_timeout_tics(),
            compact_wal_entries: default_compact_wal_entries(),
        }
    }
}

#[derive(Debug, Deserialize, Clone, Validate)]
pub struct TlsConfig {
    pub cert: String,
    pub key: String,
    pub ca_cert: Option<String>,
    #[serde(default = "default_tls_cert_ttl")]
    #[validate(range(min = 1))]
    pub cert_ttl: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, Validate)]
pub struct GpuConfig {
    /// Enable GPU indexing.
    #[serde(default)]
    pub indexing: bool,
    /// Force half precision for `f32` values while indexing.
    /// `f16` conversion will take place only inside GPU memory and won't affect storage type.
    #[serde(default)]
    pub force_half_precision: bool,
    /// Used vulkan "groups" of GPU. In other words, how many parallel points can be indexed by GPU.
    /// Optimal value might depend on the GPU model.
    /// Proportional, but doesn't necessary equal to the physical number of warps.
    /// Do not change this value unless you know what you are doing.
    /// Default: 512
    #[serde(default)]
    #[validate(range(min = 1))]
    pub groups_count: Option<usize>,
    /// Filter for GPU devices by hardware name. Case insensitive.
    /// Comma-separated list of substrings to match against the gpu device name.
    /// Example: "nvidia"
    /// Default: "" - all devices are accepted.
    #[serde(default)]
    pub device_filter: String,
    /// List of explicit GPU devices to use.
    /// If host has multiple GPUs, this option allows to select specific devices
    /// by their index in the list of found devices.
    /// If `device_filter` is set, indexes are applied after filtering.
    /// By default, all devices are accepted.
    #[serde(default)]
    pub devices: Option<Vec<usize>>,
    /// How many parallel indexing processes are allowed to run.
    /// Default: 1
    #[serde(default)]
    pub parallel_indexes: Option<usize>,
    /// Allow to use integrated GPUs.
    /// Default: false
    #[serde(default)]
    pub allow_integrated: bool,
    /// Allow to use emulated GPUs like LLVMpipe. Useful for CI.
    /// Default: false
    #[serde(default)]
    pub allow_emulated: bool,
}

/// What to do when a remote build fails.
#[derive(Debug, Deserialize, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum IndexingOnFailure {
    /// Build locally.
    #[default]
    Local,
    /// Submit again with a new token, up to `max_retries` times, then build locally. A task
    /// the indexer refuses for good (e.g. too large for it), or uploads an invalid graph for,
    /// is built locally right away.
    Retry,
}

/// Remote indexing: build large HNSW graphs on an external indexing service. Absent: build
/// everything locally (D3).
///
/// The indexer connects back to the internal gRPC port, so this needs `cluster.enabled`,
/// `service.api_key` and `service.enforce_internal_auth`, and does not work with
/// `cluster.p2p.enable_tls`. Otherwise it stays off, with an error in the log.
#[derive(Debug, Deserialize, Clone, Validate)]
pub struct IndexingServiceConfig {
    /// Where tasks are submitted, with gRPC `IndexingService.SubmitTask`: an indexing service,
    /// or a queue or sidecar implementing the same API, e.g. `http://indexer:6340`.
    #[validate(length(min = 1))]
    pub url: String,
    /// Sent with every submission as `api-key`. Use an `https://` URL with it, or it travels
    /// in cleartext, along with the task tokens.
    #[serde(default)]
    pub api_key: Option<String>,
    /// CA certificate that signed the certificate of an `https://` entry point, as a path to
    /// a PEM file. Absent: the system root certificates.
    #[serde(default)]
    pub ca_cert: Option<String>,
    /// Internal gRPC address the indexer connects back to, set per pod (D10),
    /// e.g. `qdrant-0.qdrant-headless:6335`.
    #[validate(length(min = 1))]
    pub advertise_url: String,
    /// Build remotely only if the vector data of a vector name is at least this large (D11).
    #[serde(default = "default_min_index_size_bytes")]
    pub min_index_size_bytes: usize,
    /// Heal an old graph locally only if it holds at least this share of the points of the
    /// new segment, from 0 to 1. Otherwise the segment is built remotely from scratch, e.g.
    /// a small indexed segment merged with many unindexed ones. 0 always heals (D12).
    #[serde(default = "default_min_healing_coverage")]
    #[validate(range(min = 0.0, max = 1.0))]
    pub min_healing_coverage: f64,
    /// Give a task up if the indexer does not call within this time (D6). At least 10: while
    /// it builds, the indexer calls only to heartbeat, every 5 seconds, so a shorter time
    /// gives up every healthy task.
    #[serde(default = "default_heartbeat_timeout_sec")]
    #[validate(range(min = 10))]
    pub heartbeat_timeout_sec: u64,
    /// Give a submitted task up if the indexer does not fetch it within this time. Nothing
    /// heartbeats a task waiting in a queue, so this is longer than the heartbeat timeout.
    #[serde(default = "default_queue_timeout_sec")]
    #[validate(range(min = 1))]
    pub queue_timeout_sec: u64,
    #[serde(default)]
    pub on_failure: IndexingOnFailure,
    #[serde(default = "default_indexing_max_retries")]
    pub max_retries: u32,
    /// How long the indexer waits for the next payload block, while core prepares them,
    /// before it fails the task. Counted from each request for the next blocks: the time the
    /// indexer spends building does not count.
    #[serde(default = "default_max_block_wait_sec")]
    #[validate(range(min = 1))]
    pub max_block_wait_sec: u64,
    /// Timeout of one submission to the entry point.
    #[serde(default = "default_submit_timeout_sec")]
    #[validate(range(min = 1))]
    pub submit_timeout_sec: u64,
    /// Sent with every task, for billing.
    #[serde(default)]
    pub cluster_id: Option<String>,
    /// Whether new index builds may use the indexing service until shared indexing is enabled
    /// or disabled for the first time with `PUT /cluster/settings/shared_indexing`. After
    /// that, the switch set through the API is persisted and takes precedence.
    /// Not set: disabled, see [`IndexingServiceConfig::is_enabled_by_default`].
    #[serde(default)]
    pub enabled_by_default: Option<bool>,
}

impl IndexingServiceConfig {
    /// `enabled_by_default`, resolved: disabled unless set.
    pub fn is_enabled_by_default(&self) -> bool {
        self.enabled_by_default
            .unwrap_or(DEFAULT_INDEXING_ENABLED_BY_DEFAULT)
    }
}

const DEFAULT_INDEXING_ENABLED_BY_DEFAULT: bool = false;

const fn default_min_index_size_bytes() -> usize {
    128 * 1024 * 1024
}

const fn default_min_healing_coverage() -> f64 {
    0.5
}

const fn default_heartbeat_timeout_sec() -> u64 {
    60
}

const fn default_queue_timeout_sec() -> u64 {
    300
}

const fn default_max_block_wait_sec() -> u64 {
    600
}

const fn default_indexing_max_retries() -> u32 {
    3
}

const fn default_submit_timeout_sec() -> u64 {
    10
}

#[derive(Debug, Deserialize, Clone, Validate)]
pub struct Settings {
    #[serde(default)]
    pub log_level: Option<String>,
    #[serde(default)]
    pub logger: tracing::LoggerConfig,
    #[validate(nested)]
    pub storage: StorageConfig,
    #[validate(nested)]
    pub service: ServiceConfig,
    #[serde(default)]
    #[validate(nested)]
    pub cluster: ClusterConfig,
    #[serde(default = "default_telemetry_disabled")]
    pub telemetry_disabled: bool,
    #[validate(nested)]
    pub tls: Option<TlsConfig>,
    #[serde(default)]
    pub debugger: DebuggerConfig,
    /// A list of messages for errors that happened during loading the configuration. We collect
    /// them and store them here while loading because then our logger is not configured yet.
    /// We therefore need to log these messages later, after the logger is ready.
    #[serde(default, skip)]
    pub load_errors: Vec<LogMsg>,
    #[serde(default)]
    pub inference: Option<InferenceConfig>,
    #[serde(default)]
    #[validate(nested)]
    pub gpu: Option<GpuConfig>,
    /// Remote indexing service. Absent: local indexing only.
    #[serde(default)]
    #[validate(nested)]
    pub indexing_service: Option<IndexingServiceConfig>,
    #[serde(default)]
    pub feature_flags: FeatureFlags,
    /// Audit logging configuration.
    #[serde(default)]
    pub audit: Option<AuditConfig>,
    /// Seconds to wait after the logger is set up and before anything else starts.
    /// For debugging: gives time to inspect the storage of a node that fails on startup.
    #[serde(default)]
    pub startup_delay_sec: Option<u64>,
    /// Process resource limits (like `ulimit`) applied at startup.
    #[serde(default)]
    pub resource_limits: Option<ResourceLimitsConfig>,
}

/// Process resource limits applied at startup. Unix only, ignored on other platforms.
#[derive(Debug, Deserialize, Clone, Default)]
pub struct ResourceLimitsConfig {
    /// Raise the soft limit on open files (`RLIMIT_NOFILE`) to the hard limit,
    /// like `ulimit -n $(ulimit -Hn)` does. Not raised if unset.
    #[serde(default)]
    pub raise_open_files_limit: Option<bool>,
}

impl ResourceLimitsConfig {
    pub fn raise_open_files_limit(&self) -> bool {
        let Self {
            raise_open_files_limit,
        } = self;
        raise_open_files_limit.unwrap_or(false)
    }
}

impl Settings {
    pub fn new(custom_config_path: Option<String>) -> Result<Self, ConfigError> {
        let mut load_errors = vec![];
        let config_exists = |path| File::with_name(path).collect().is_ok();

        // Check if custom config file exists, report error if not
        if let Some(path) = &custom_config_path
            && !config_exists(path)
        {
            load_errors.push(LogMsg::Error(format!(
                "Config file via --config-path is not found: {path}"
            )));
        }

        let env = env::var("RUN_MODE").unwrap_or_else(|_| "development".into());
        let config_path_env = format!("config/{env}");

        // Report error if main or env config files exist, report warning if not
        // Check if main and env configuration file
        load_errors.extend(
            ["config/config", &config_path_env]
                .into_iter()
                .filter(|path| !config_exists(path))
                .map(|path| LogMsg::Warn(format!("Config file not found: {path}"))),
        );

        // Configuration builder: define different levels of configuration files
        let mut config = Config::builder()
            // Start with compile-time base config
            .add_source(File::from_str(DEFAULT_CONFIG, FileFormat::Yaml))
            // Merge main config: config/config
            .add_source(File::with_name("config/config").required(false))
            // Merge env config: config/{env}
            // Uses RUN_MODE, defaults to 'development'
            .add_source(File::with_name(&config_path_env).required(false))
            // Merge local config, not tracked in git: config/local
            .add_source(File::with_name("config/local").required(false));

        #[cfg(feature = "deb")]
        {
            // Read config, installed with deb package
            config = config.add_source(File::with_name("/etc/qdrant/config").required(false));
        }

        // Merge user provided config with --config-path
        if let Some(path) = custom_config_path {
            config = config.add_source(File::with_name(&path).required(false));
        }

        // Merge environment settings
        // E.g.: `QDRANT_DEBUG=1 ./target/app` would set `debug=true`
        config = config.add_source(Environment::with_prefix("QDRANT").separator("__"));

        // Build and merge config and deserialize into Settings, attach any load errors we had
        let mut settings: Settings = config.build()?.try_deserialize()?;
        settings.load_errors.extend(load_errors);
        Ok(settings)
    }

    pub fn tls(&self) -> io::Result<&TlsConfig> {
        self.tls
            .as_ref()
            .ok_or_else(Self::tls_config_is_undefined_error)
    }

    pub fn tls_config_is_undefined_error() -> io::Error {
        io::Error::other("TLS config is not defined in the Qdrant config file")
    }

    pub fn validate_and_warn(&self) {
        for warning in self.config_warnings() {
            log::warn!("{warning}");
        }

        // Print any load error messages we had
        self.load_errors.iter().for_each(LogMsg::log);

        if let Err(ref errs) = self.validate() {
            validation::warn_validation_errors("Settings configuration file", errs);
        }
    }

    fn config_warnings(&self) -> Vec<String> {
        let mut warnings = Vec::new();

        //
        // API keys
        //
        // An empty key is treated as unset (see `AuthKeys::try_create`), so a key
        // that unexpectedly resolves to an empty string (e.g. an unset environment
        // variable or a secret that resolved to nothing) silently disables that
        // credential rather than enforcing it. Warn so the misconfiguration is visible.
        for (name, key) in [
            ("api_key", &self.service.api_key),
            ("alt_api_key", &self.service.alt_api_key),
            ("read_only_api_key", &self.service.read_only_api_key),
        ] {
            if key.as_deref().is_some_and(str::is_empty) {
                warnings.push(format!(
                    "Service {name} is set but empty, it is treated as unset and \
                     authentication may be disabled",
                ));
            }
        }

        //
        // JWT RBAC
        //
        // Using HMAC-SHA256, recommended secret size is 32 bytes
        const JWT_RECOMMENDED_SECRET_LENGTH: usize = 256 / 8;

        let all_keys_are_empty = self
            .service
            .api_key
            .as_deref()
            .unwrap_or_default()
            .is_empty()
            && self
                .service
                .alt_api_key
                .as_deref()
                .unwrap_or_default()
                .is_empty();

        for (name, secret) in [
            ("jwt_secret", &self.service.jwt_secret),
            ("alt_jwt_secret", &self.service.alt_jwt_secret),
        ] {
            if secret.as_deref().is_some_and(str::is_empty) {
                warnings.push(format!(
                    "Service {name} is set but empty, it is treated as unset",
                ));
            }
        }

        // Without any API key no authentication is set up, so JWTs are not checked either
        let auth_is_disabled = all_keys_are_empty
            && self
                .service
                .read_only_api_key
                .as_deref()
                .unwrap_or_default()
                .is_empty();
        let jwt_secrets = self.service.jwt_secrets();
        let no_jwt_secret = jwt_secrets.iter().all(|(_, secret)| secret.is_none());
        let short_jwt_secret = jwt_secrets.iter().find(|(_, secret)| {
            secret.is_some_and(|secret| secret.len() < JWT_RECOMMENDED_SECRET_LENGTH)
        });

        if self.service.jwt_rbac.unwrap_or_default() {
            // Log if JWT RBAC is enabled but no API key or JWT secret is set
            if auth_is_disabled && self.service.has_separate_jwt_secret() {
                warnings.push(String::from(
                    "JWT RBAC and a JWT secret are configured, but no API key is set; \
                     authentication is disabled and JWT RBAC is not enabled",
                ));
            } else if auth_is_disabled || no_jwt_secret {
                warnings.push(String::from(
                    "JWT RBAC configured but no API key set, JWT RBAC is not enabled",
                ));
            // Log if JWT RBAC is enabled, but a JWT secret is smaller than recommended
            } else if let Some((name, _)) = short_jwt_secret {
                warnings.push(format!(
                    "It is highly recommended to make `{name}` at least {JWT_RECOMMENDED_SECRET_LENGTH} bytes long when JWT RBAC is enabled",
                ));
            }
        } else {
            if self.service.has_separate_jwt_secret() {
                warnings.push(String::from(
                    "Service JWT secret is configured, but `service.jwt_rbac` is not enabled, \
                     so it is ignored",
                ));
            }
            if self.service.jwt_require_access_claim == Some(true) {
                warnings.push(String::from(
                    "`service.jwt_require_access_claim` is enabled, but `service.jwt_rbac` is not \
                     enabled, so it has no effect",
                ));
            }
        }

        //
        // TLS client certificate verification
        //
        // `verify_https_client_certificate` only configures the Actix (HTTPS REST/metrics)
        // server, and only when `service.enable_tls` is enabled. Warn when TLS is off or
        // when the public gRPC listener is enabled (which does not verify client certificates).
        if self.service.verify_https_client_certificate {
            if !self.service.enable_tls {
                warnings.push(String::from(
                    "`service.verify_https_client_certificate` is enabled, but `service.enable_tls` \
                     is disabled; client certificate verification has no effect and the service \
                     will listen without TLS",
                ));
            } else if let Some(grpc_port) = self.service.grpc_port {
                if auth_is_disabled {
                    warnings.push(format!(
                        "`service.verify_https_client_certificate` is enabled, but it only applies \
                         to HTTPS (REST/metrics); the public gRPC API on port {grpc_port} does not \
                         verify client certificates and no API key is set. Configure an API key or \
                         disable `service.grpc_port`.",
                    ));
                } else {
                    warnings.push(format!(
                        "`service.verify_https_client_certificate` is enabled, but it only applies \
                         to HTTPS (REST/metrics); the public gRPC API on port {grpc_port} does not \
                         verify client certificates.",
                    ));
                }
            }
        }

        //
        // Internal (p2p) auth in distributed mode
        //
        // Peers forward `api_key` (or `alt_api_key` if unset) on internal gRPC
        // requests, and the receiving side accepts `api_key` or `alt_api_key`
        // only. Warn about every configuration that leaves the internal API
        // open, or that enforces auth without a key for peers to send.
        let read_only_key_set = !self
            .service
            .read_only_api_key
            .as_deref()
            .unwrap_or_default()
            .is_empty();
        let enforce_internal_auth = self.service.enforce_internal_auth();
        if self.cluster.enabled {
            if all_keys_are_empty && enforce_internal_auth && read_only_key_set {
                warnings.push(String::from(
                    "`service.enforce_internal_auth` is enabled with only \
                     `read_only_api_key` configured. The internal (p2p) gRPC API \
                     accepts `api_key` or `alt_api_key` only, so peers will not be \
                     able to reach each other. Configure `api_key`, or disable \
                     `enforce_internal_auth`.",
                ));
            } else if all_keys_are_empty {
                warnings.push(String::from(
                    "Running in distributed mode without an API key. The internal \
                     (p2p) gRPC API is not authenticated, and \
                     `service.enforce_internal_auth` has no effect without \
                     `service.api_key`. Restrict the internal port to cluster \
                     nodes and configure an API key.",
                ));
            } else if !enforce_internal_auth {
                warnings.push(String::from(
                    "Running in distributed mode with an API key configured, but \
                     `service.enforce_internal_auth` is disabled. The internal \
                     (p2p) gRPC API is not authenticated. Enable \
                     `enforce_internal_auth`.",
                ));
            }
        }

        //
        // Snapshot storage
        //
        // A config block for a backend other than the selected one is ignored,
        // which usually means a typo in `snapshots_storage`.
        let snapshots_config = &self.storage.snapshots_config;
        let selected = snapshots_config.snapshots_storage;
        for (name, present, backend) in [
            (
                "s3_config",
                snapshots_config.s3_config.is_some(),
                SnapshotsStorageConfig::S3,
            ),
            (
                "gcs_config",
                snapshots_config.gcs_config.is_some(),
                SnapshotsStorageConfig::Gcs,
            ),
            (
                "azure_config",
                snapshots_config.azure_config.is_some(),
                SnapshotsStorageConfig::Azure,
            ),
        ] {
            if present && selected != backend {
                warnings.push(format!(
                    "Snapshots {name} is set but snapshots_storage is {selected:?}, \
                     the block is ignored",
                ));
            }
        }

        warnings
    }
}

/// Returns the number of maximum actix workers.
pub fn max_web_workers(settings: &Settings) -> usize {
    match settings.service.max_workers {
        Some(0) => {
            let num_cpu = common::cpu::get_num_cpus();
            std::cmp::max(1, num_cpu - 1)
        }
        Some(max_workers) => max_workers,
        None => settings.storage.performance.max_search_threads,
    }
}

#[derive(Clone, Debug)]
pub enum LogMsg {
    Warn(String),
    Error(String),
}

impl LogMsg {
    fn log(&self) {
        match self {
            Self::Warn(msg) => log::warn!("{msg}"),
            Self::Error(msg) => log::error!("{msg}"),
        }
    }
}

const fn default_telemetry_disabled() -> bool {
    false
}

const fn default_cors() -> bool {
    true
}

const fn default_snapshot_url_recovery() -> bool {
    true
}

const fn default_http_keep_alive_timeout_sec() -> u64 {
    5
}

const fn default_http_client_request_timeout_sec() -> u64 {
    5
}

const fn default_http_client_disconnect_timeout_sec() -> u64 {
    5
}

const fn default_timeout_ms() -> u64 {
    DEFAULT_GRPC_TIMEOUT.as_millis() as u64
}

const fn default_connection_timeout_ms() -> u64 {
    DEFAULT_CONNECT_TIMEOUT.as_millis() as u64
}

const fn default_tick_period_ms() -> u64 {
    100
}

// Should not be less than `DEFAULT_META_OP_WAIT` as bootstrapping perform sync. consensus meta operations.
const fn default_bootstrap_timeout_sec() -> u64 {
    15
}

const fn default_max_message_queue_size() -> usize {
    100
}

const fn default_connection_pool_size() -> usize {
    DEFAULT_POOL_SIZE
}

const fn default_keepalive_interval_ms() -> u64 {
    DEFAULT_KEEPALIVE_INTERVAL.as_millis() as u64
}

const fn default_keepalive_timeout_ms() -> u64 {
    DEFAULT_KEEPALIVE_TIMEOUT.as_millis() as u64
}

const fn default_message_timeout_tics() -> u64 {
    10
}

const fn default_compact_wal_entries() -> u64 {
    128
}

#[allow(clippy::unnecessary_wraps)] // Used as serde default
const fn default_tls_cert_ttl() -> Option<u64> {
    // Default one hour
    Some(3600)
}

/// Custom validation function for metrics prefixes.
fn validate_metrics_prefix(prefix: &str) -> Result<(), ValidationError> {
    // Prefix is not required
    if prefix.is_empty() {
        return Ok(());
    }

    // Only allow alphanumeric characters or '_'
    if !prefix
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Err(
            ValidationError::new("invalid_metrics_prefix").with_message(Cow::Borrowed(
                "Metrics prefix must be of all alphanumeric characters, with an exception for '_'",
            )),
        );
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use fs_err as fs;
    use tempfile::TempDir;

    use super::*;

    fn settings_config(config: &str, env: &[(&str, &str)]) -> Result<Settings, ConfigError> {
        let env = env
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        Config::builder()
            .add_source(File::from_str(DEFAULT_CONFIG, FileFormat::Yaml))
            .add_source(File::from_str(config, FileFormat::Yaml))
            .add_source(
                Environment::with_prefix("QDRANT")
                    .separator("__")
                    .source(Some(env)),
            )
            .build()?
            .try_deserialize::<Settings>()
    }

    fn service_config(config: &str, env: &[(&str, &str)]) -> Result<ServiceConfig, ConfigError> {
        Ok(settings_config(config, env)?.service)
    }

    #[test]
    fn test_snapshot_url_recovery_allowlist() {
        let allowed = Url::parse("https://snapshots.example.com/a.snapshot").unwrap();
        let wildcard = Url::parse("https://a.storage.example.com/a.snapshot").unwrap();
        let denied = Url::parse("https://other.example.com/a.snapshot").unwrap();

        // Not set by default, all URLs are allowed
        let service = service_config("", &[]).unwrap();
        assert_eq!(service.snapshot_url_recovery_allowlist, None);
        for url in [&allowed, &wildcard, &denied] {
            assert!(service.check_snapshot_url_recovery(url).is_ok());
        }

        // Set in the config file, or as comma separated list in the environment
        let from_file = service_config(
            "service:\n\
             \x20 snapshot_url_recovery_allowlist:\n\
             \x20   - https://snapshots.example.com\n\
             \x20   - https://*.storage.example.com\n",
            &[],
        )
        .unwrap();
        let from_env = service_config(
            "",
            &[(
                "QDRANT__SERVICE__SNAPSHOT_URL_RECOVERY_ALLOWLIST",
                "https://snapshots.example.com,https://*.storage.example.com",
            )],
        )
        .unwrap();
        assert_eq!(
            from_file.snapshot_url_recovery_allowlist,
            from_env.snapshot_url_recovery_allowlist,
        );
        for service in [from_file, from_env] {
            assert!(service.check_snapshot_url_recovery(&allowed).is_ok());
            assert!(service.check_snapshot_url_recovery(&wildcard).is_ok());
            assert!(matches!(
                service.check_snapshot_url_recovery(&denied),
                Err(StorageError::Forbidden { .. }),
            ));
        }

        // Empty list allows nothing
        let service =
            service_config("service:\n  snapshot_url_recovery_allowlist: []\n", &[]).unwrap();
        assert!(service.check_snapshot_url_recovery(&allowed).is_err());

        // Disabled URL recovery wins over the allowlist
        let service = service_config(
            "service:\n\
             \x20 enable_snapshot_url_recovery: false\n\
             \x20 snapshot_url_recovery_allowlist:\n\
             \x20   - https://snapshots.example.com\n",
            &[],
        )
        .unwrap();
        assert!(service.check_snapshot_url_recovery(&allowed).is_err());

        // Invalid entry must fail to load, rather than be ignored
        let result = service_config(
            "service:\n  snapshot_url_recovery_allowlist: [snapshots.example.com]\n",
            &[],
        );
        assert!(result.is_err());
    }

    /// Ensure we can successfully deserialize into [`Settings`] with just the default configuration.
    #[test]
    fn test_default_config() {
        let config = Config::builder()
            .add_source(File::from_str(DEFAULT_CONFIG, FileFormat::Yaml))
            .build()
            .expect("failed to build default config")
            .try_deserialize::<Settings>()
            .expect("failed to deserialize default config");

        assert_eq!(
            config.service.http_keep_alive_timeout_sec,
            default_http_keep_alive_timeout_sec()
        );
        assert_eq!(
            config.service.http_client_request_timeout_sec,
            default_http_client_request_timeout_sec()
        );
        assert_eq!(
            config.service.http_client_disconnect_timeout_sec,
            default_http_client_disconnect_timeout_sec()
        );
        assert_eq!(
            config.cluster.p2p.keepalive_interval_ms,
            default_keepalive_interval_ms()
        );
        assert_eq!(
            config.cluster.p2p.keepalive_timeout_ms,
            default_keepalive_timeout_ms()
        );

        config
            .validate()
            .expect("failed to validate default config");
    }

    #[test]
    fn test_runtime_development_config() {
        let Some(_cwd) = sealed_cwd() else { return };
        unsafe { env::set_var("RUN_MODE", "development") };

        for name in ["config.yaml", "development.yaml"] {
            let src = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("config")
                .join(name);
            fs::copy(src, Path::new("config").join(name)).unwrap();
        }

        // Read config
        let config = Settings::new(None).expect("failed to load development config at runtime");

        // Validate
        config
            .validate()
            .expect("failed to validate development config at runtime");
        assert!(config.load_errors.is_empty(), "must not have load errors")
    }

    #[test]
    fn test_no_config_files() {
        let Some(_cwd) = sealed_cwd() else { return };
        let non_existing_config_path = "config/non_existing_config".to_string();

        // Read config
        let config = Settings::new(Some(non_existing_config_path))
            .expect("failed to load with non-existing runtime config");

        // Validate
        config
            .validate()
            .expect("failed to validate with non-existing runtime config");
        assert!(!config.load_errors.is_empty(), "must have load errors")
    }

    #[test]
    fn test_custom_config() {
        let Some(_cwd) = sealed_cwd() else { return };
        let path = "config/custom.yaml";
        fs::write(
            path,
            "service:\n\
             \x20   http_port: 9999\n\
            ",
        )
        .unwrap();

        // Load settings with custom config
        let config = Settings::new(Some(path.into())).unwrap();

        // Ensure our custom config is the most important
        assert_eq!(config.service.http_port, 9999);
        assert_eq!(
            config.service.http_keep_alive_timeout_sec,
            default_http_keep_alive_timeout_sec()
        );
        assert_eq!(
            config.service.http_client_request_timeout_sec,
            default_http_client_request_timeout_sec()
        );
        assert_eq!(
            config.service.http_client_disconnect_timeout_sec,
            default_http_client_disconnect_timeout_sec()
        );
    }

    #[test]
    fn test_custom_http_transport_config() {
        let Some(_cwd) = sealed_cwd() else { return };
        let path = "config/custom_http_transport.yaml";
        fs::write(
            path,
            "service:\n\
             \x20   http_keep_alive_timeout_sec: 120\n\
             \x20   http_client_request_timeout_sec: 45\n\
             \x20   http_client_disconnect_timeout_sec: 60\n\
            ",
        )
        .unwrap();

        let config = Settings::new(Some(path.into())).unwrap();
        config
            .validate()
            .expect("custom HTTP transport timeouts must pass validation");

        assert_eq!(config.service.http_keep_alive_timeout_sec, 120);
        assert_eq!(config.service.http_client_request_timeout_sec, 45);
        assert_eq!(config.service.http_client_disconnect_timeout_sec, 60);
    }

    #[test]
    fn test_invalid_http_transport_config() {
        let Some(_cwd) = sealed_cwd() else { return };
        let path = "config/invalid_http_transport.yaml";
        fs::write(
            path,
            "service:\n\
             \x20   http_keep_alive_timeout_sec: 0\n\
             \x20   http_client_request_timeout_sec: 0\n\
             \x20   http_client_disconnect_timeout_sec: 0\n\
            ",
        )
        .unwrap();

        let config = Settings::new(Some(path.into())).unwrap();
        assert!(
            config.validate().is_err(),
            "zero timeout values must fail validation"
        );
    }

    fn sealed_cwd() -> Option<TempDir> {
        if !common::testing::is_process_isolated() {
            return None; // set_current_dir is process-wide
        }
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("config")).unwrap();
        env::set_current_dir(dir.path()).unwrap();
        Some(dir)
    }

    #[test]
    fn jwt_secrets_fall_back_to_api_keys() {
        let config = service_config("service: { api_key: key, alt_api_key: alt }", &[]).unwrap();
        assert_eq!(
            config.jwt_secrets(),
            [("api_key", Some("key")), ("alt_api_key", Some("alt"))],
        );
        assert!(!config.has_separate_jwt_secret());
        assert_eq!(config.hide_jwt_dashboard(), None);

        // An empty JWT secret counts as unset
        let config = service_config("service: { api_key: key, jwt_secret: '' }", &[]).unwrap();
        assert_eq!(
            config.jwt_secrets(),
            [("api_key", Some("key")), ("alt_api_key", None)],
        );
    }

    #[test]
    fn jwt_secrets_replace_api_keys() {
        let config = service_config(
            "service: { api_key: key, alt_api_key: alt, jwt_secret: jwt }",
            &[],
        )
        .unwrap();
        assert_eq!(
            config.jwt_secrets(),
            [("jwt_secret", Some("jwt")), ("alt_jwt_secret", None)],
        );

        // Setting only the alternative secret also replaces the API keys
        let config = service_config(
            "service: { api_key: key }",
            &[("QDRANT__SERVICE__ALT_JWT_SECRET", "alt-jwt")],
        )
        .unwrap();
        assert_eq!(
            config.jwt_secrets(),
            [("jwt_secret", None), ("alt_jwt_secret", Some("alt-jwt"))],
        );
    }

    #[test]
    fn separate_jwt_secret_hides_jwt_dashboard() {
        let config = service_config(
            "service: { api_key: key, jwt_secret: jwt, hide_jwt_dashboard: false }",
            &[],
        )
        .unwrap();
        assert_eq!(config.hide_jwt_dashboard(), Some(true));

        let config =
            service_config("service: { api_key: key, hide_jwt_dashboard: false }", &[]).unwrap();
        assert_eq!(config.hide_jwt_dashboard(), Some(false));
    }

    #[test]
    fn default_config_has_no_warnings() {
        let settings = settings_config("", &[]).unwrap();
        assert!(settings.config_warnings().is_empty());
    }

    #[test]
    fn warns_when_verify_client_cert_without_tls() {
        let settings = settings_config(
            "service: { enable_tls: false, verify_https_client_certificate: true }",
            &[],
        )
        .unwrap();
        let warnings = settings.config_warnings();
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("verify_https_client_certificate"));
        assert!(warnings[0].contains("enable_tls"));
    }

    #[test]
    fn warns_when_verify_client_cert_with_grpc_enabled() {
        // Without an API key, gRPC has no authentication at all
        let settings = settings_config(
            "service: { enable_tls: true, verify_https_client_certificate: true }",
            &[],
        )
        .unwrap();
        let warnings = settings.config_warnings();
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("public gRPC API on port 6334"));
        assert!(warnings[0].contains("no API key is set"));

        // With an API key, still warns that gRPC does not check client certificates
        let settings = settings_config(
            "service: { enable_tls: true, verify_https_client_certificate: true, api_key: key }",
            &[],
        )
        .unwrap();
        let warnings = settings.config_warnings();
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("public gRPC API on port 6334"));
        assert!(!warnings[0].contains("no API key is set"));

        // With gRPC disabled, mTLS applies to all enabled external listeners
        let settings = settings_config(
            "service: { enable_tls: true, verify_https_client_certificate: true, grpc_port: null }",
            &[],
        )
        .unwrap();
        assert!(settings.config_warnings().is_empty());
    }

    #[test]
    fn warns_on_jwt_settings_when_jwt_rbac_disabled() {
        for yaml in [
            "service: { api_key: key, jwt_secret: secret }",
            "service: { api_key: key, alt_jwt_secret: alt-secret }",
        ] {
            let settings = settings_config(yaml, &[]).unwrap();
            let warnings = settings.config_warnings();
            assert_eq!(warnings.len(), 1, "expected 1 warning for {yaml}");
            assert!(warnings[0].contains("jwt_rbac"));
        }

        let settings = settings_config(
            "service: { api_key: key, jwt_require_access_claim: true }",
            &[],
        )
        .unwrap();
        let warnings = settings.config_warnings();
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("jwt_require_access_claim"));
        assert!(warnings[0].contains("jwt_rbac"));

        // Explicitly false or unset does not warn
        let settings = settings_config(
            "service: { api_key: key, jwt_require_access_claim: false }",
            &[],
        )
        .unwrap();
        assert!(settings.config_warnings().is_empty());
    }

    #[test]
    fn warns_when_jwt_rbac_and_secret_set_without_api_key() {
        let settings = settings_config(
            "service: { jwt_rbac: true, jwt_secret: 0123456789abcdef0123456789abcdef }",
            &[],
        )
        .unwrap();
        let warnings = settings.config_warnings();
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("authentication is disabled"));
        assert!(warnings[0].contains("JWT RBAC is not enabled"));

        // Valid full JWT RBAC config with API key and 32-byte secret produces no warnings
        let settings = settings_config(
            "service:\n\
             \x20 api_key: key\n\
             \x20 jwt_rbac: true\n\
             \x20 jwt_require_access_claim: true\n\
             \x20 jwt_secret: 0123456789abcdef0123456789abcdef\n",
            &[],
        )
        .unwrap();
        assert!(settings.config_warnings().is_empty());
    }
}
