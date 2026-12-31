use std::io::Write;
use std::path::PathBuf;
use std::sync::OnceLock;

use chrono::{DateTime, Utc};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tracing_appender::non_blocking::{NonBlocking, WorkerGuard};
use tracing_appender::rolling::{RollingFileAppender, Rotation};

use crate::rbac::AuthType;

/// Maximum length for a tracing ID extracted from request headers.
pub const MAX_TRACING_ID_LEN: usize = 256;

/// Request headers checked (in priority order) to extract a tracing ID.
pub const TRACING_ID_HEADERS: &[&str] = &["x-request-id", "x-tracing-id", "traceparent"];

/// Extract a tracing ID from request headers, checking [`TRACING_ID_HEADERS`]
/// in priority order.  The value is truncated to [`MAX_TRACING_ID_LEN`] bytes.
pub fn extract_tracing_id(get_header: impl Fn(&str) -> Option<String>) -> Option<String> {
    let value = TRACING_ID_HEADERS.iter().find_map(|h| get_header(h))?;
    if value.len() > MAX_TRACING_ID_LEN {
        // Floor to a char boundary at or below MAX_TRACING_ID_LEN bytes so the
        // cap is enforced in bytes (as documented) without splitting a code point.
        let end = (0..=MAX_TRACING_ID_LEN)
            .rev()
            .find(|&i| value.is_char_boundary(i))
            .unwrap_or(0);
        Some(value[..end].to_string())
    } else {
        Some(value)
    }
}

/// Global audit logger singleton.
static AUDIT_LOGGER: OnceLock<AuditLogger> = OnceLock::new();

/// Whether the audit logger trusts RFC 7239 `Forwarded` / `X-Forwarded-For` headers.
/// Stored separately so it can be queried before/without an active logger.
static TRUST_FORWARDED_HEADERS: OnceLock<bool> = OnceLock::new();

/// Whether the audit logger should log the API method path.
static LOG_API: OnceLock<bool> = OnceLock::new();

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize, Clone, Default)]
pub struct AuditConfig {
    /// Enable audit logging.
    #[serde(default)]
    pub enabled: bool,

    /// Directory to write audit log files into.
    #[serde(default = "default_audit_dir")]
    pub dir: PathBuf,

    /// Rotation interval: "daily" (default) or "hourly".
    #[serde(default)]
    pub rotation: AuditRotation,

    /// Maximum number of rotated audit log files to keep.  Older files are
    /// deleted when a new log file is created.  Default: 7.
    #[serde(default = "default_max_log_files")]
    pub max_log_files: usize,

    /// If true, use the raw RFC 7239 `Forwarded` header when present and valid
    /// ASCII, otherwise `X-Forwarded-For`, for the audit `remote` field. The
    /// selected header value is stored as-is. Only enable this when running
    /// behind a trusted reverse proxy or load balancer.
    /// Default: false
    #[serde(default)]
    pub trust_forwarded_headers: bool,

    /// If true, log the API method path (REST path or gRPC method) when
    /// available, in addition to the internal operation name. Denied
    /// authentication entries always include the API path. Default: true.
    #[serde(default = "default_log_api")]
    pub log_api: bool,

    /// Where to write audit events.  Default: `file`.
    #[serde(default)]
    pub output: AuditOutput,
}

fn default_audit_dir() -> PathBuf {
    PathBuf::from("./storage/audit")
}

const fn default_max_log_files() -> usize {
    7
}

const fn default_log_api() -> bool {
    true
}

#[derive(Debug, Deserialize, Clone, Default)]
#[serde(rename_all = "snake_case")]
pub enum AuditRotation {
    #[default]
    Daily,
    Hourly,
}

/// Destination of audit log entries.
///
/// A single value rather than a list, so it can be set through an environment
/// variable (e.g. `QDRANT__AUDIT__OUTPUT=stdout`).
#[derive(Debug, Deserialize, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AuditOutput {
    /// Rolling log files in `dir`.
    #[default]
    File,
    Stdout,
    Stderr,
    FileAndStdout,
    FileAndStderr,
}

impl AuditOutput {
    pub fn as_str(self) -> &'static str {
        match self {
            AuditOutput::File => "file",
            AuditOutput::Stdout => "stdout",
            AuditOutput::Stderr => "stderr",
            AuditOutput::FileAndStdout => "file_and_stdout",
            AuditOutput::FileAndStderr => "file_and_stderr",
        }
    }

    pub fn writes_file(self) -> bool {
        match self {
            AuditOutput::File | AuditOutput::FileAndStdout | AuditOutput::FileAndStderr => true,
            AuditOutput::Stdout | AuditOutput::Stderr => false,
        }
    }
}

// ---------------------------------------------------------------------------
// Audit event
// ---------------------------------------------------------------------------

/// Whether the access check passed or was denied.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AuditResult {
    Ok,
    Denied,
}

/// A single structured audit log entry.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AuditEvent {
    /// ISO‑8601 timestamp.
    pub timestamp: DateTime<Utc>,
    /// The internal operation name (e.g. `upsert_points`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    /// The API method path (REST path or gRPC method name).
    /// Populated when the `log_api` audit config option is enabled and an API
    /// path is available, or for denied authentication requests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api: Option<String>,
    /// How the request was authenticated.
    pub auth_type: AuthType,
    /// The `subject` field from the JWT (if any).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    /// When `trust_forwarded_headers` is enabled, the raw selected
    /// forwarded-header value if present (for example `for=...` or a
    /// comma-separated list); otherwise the TCP peer IP.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<String>,
    /// Collection name, if the check was collection‑scoped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection: Option<String>,
    /// Tracing ID extracted from request headers, if present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tracing_id: Option<String>,
    /// Whether the access check passed or was denied.
    pub result: AuditResult,
    /// Error message when the access check failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Value of the `kind` field written with every audit log line, so audit
/// entries can be told apart from regular logs sharing the same stream.
pub const AUDIT_LOG_KIND: &str = "audit";

/// On-disk / on-stream representation of an [`AuditEvent`].
#[derive(Serialize)]
struct AuditLogLine<'a> {
    kind: &'static str,
    #[serde(flatten)]
    event: &'a AuditEvent,
}

impl<'a> AuditLogLine<'a> {
    fn new(event: &'a AuditEvent) -> Self {
        Self {
            kind: AUDIT_LOG_KIND,
            event,
        }
    }
}

// ---------------------------------------------------------------------------
// Logger implementation
// ---------------------------------------------------------------------------

struct AuditLogger {
    writers: Vec<Mutex<NonBlocking>>,
}

/// Keeps the audit writer threads alive.  Dropping it flushes remaining
/// buffered events and shuts the threads down.
pub struct AuditGuard {
    _guards: Vec<WorkerGuard>,
}

impl AuditLogger {
    fn new(config: &AuditConfig) -> anyhow::Result<(Self, AuditGuard)> {
        let AuditConfig {
            enabled: _,
            dir,
            rotation,
            max_log_files,
            trust_forwarded_headers: _,
            log_api: _,
            output,
        } = config;

        // Each destination is wrapped in a non-blocking writer, so the actual
        // I/O is performed by a dedicated worker thread.  The returned
        // `WorkerGuard`s **must** be kept alive for the lifetime of the program.
        let mut writers = Vec::new();
        let mut guards = Vec::new();

        if output.writes_file() {
            fs_err::create_dir_all(dir)?;

            let rotation = match rotation {
                AuditRotation::Daily => Rotation::DAILY,
                AuditRotation::Hourly => Rotation::HOURLY,
            };

            let appender = RollingFileAppender::builder()
                .rotation(rotation)
                .filename_prefix("audit")
                .filename_suffix("log")
                .max_log_files((*max_log_files).max(1))
                .build(dir)
                .map_err(|err| anyhow::anyhow!("Failed to create audit log appender: {err}"))?;

            let (writer, guard) = tracing_appender::non_blocking(appender);
            writers.push(Mutex::new(writer));
            guards.push(guard);
        }

        let console = match output {
            AuditOutput::File => None,
            AuditOutput::Stdout | AuditOutput::FileAndStdout => {
                Some(tracing_appender::non_blocking(std::io::stdout()))
            }
            AuditOutput::Stderr | AuditOutput::FileAndStderr => {
                Some(tracing_appender::non_blocking(std::io::stderr()))
            }
        };
        if let Some((writer, guard)) = console {
            writers.push(Mutex::new(writer));
            guards.push(guard);
        }

        Ok((Self { writers }, AuditGuard { _guards: guards }))
    }

    fn write(&self, event: &AuditEvent) {
        // Serialize to a buffer first so the entire event is sent as one
        // atomic message to each non-blocking writer (avoids interleaved
        // partial writes from concurrent callers).
        let mut buf = match serde_json::to_vec(&AuditLogLine::new(event)) {
            Ok(buf) => buf,
            Err(err) => {
                log::error!("Failed to serialize audit log entry: {err}");
                return;
            }
        };
        buf.push(b'\n');

        for writer in &self.writers {
            if let Err(err) = writer.lock().write_all(&buf) {
                log::error!("Failed to write audit log entry: {err}");
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Initialise the global audit logger from configuration.  Must be called at
/// most once (from `main`).  If the config is `None` or `enabled` is `false`,
/// no logger is created and all `audit_log` calls are no‑ops.
///
/// Returns an [`AuditGuard`] that **must** be held alive (typically in
/// `main`) until the program exits.  Dropping the guard flushes any
/// remaining buffered audit events.
pub fn init_audit_logger(config: Option<&AuditConfig>) -> anyhow::Result<Option<AuditGuard>> {
    let Some(config) = config else {
        return Ok(None);
    };

    let AuditConfig {
        enabled,
        dir,
        rotation: _,
        max_log_files: _,
        trust_forwarded_headers,
        log_api,
        output,
    } = config;

    if !enabled {
        return Ok(None);
    }

    // Persist flags so they are available globally even outside the audit
    // logger itself (e.g. in auth middleware).
    let _ = TRUST_FORWARDED_HEADERS.set(*trust_forwarded_headers);
    let _ = LOG_API.set(*log_api);

    let (logger, guard) = AuditLogger::new(config)?;
    AUDIT_LOGGER
        .set(logger)
        .map_err(|_| anyhow::anyhow!("Audit logger already initialised"))?;

    if output.writes_file() {
        log::info!(
            "Audit logging enabled, output: {}, dir: {}",
            output.as_str(),
            dir.display(),
        );
    } else {
        log::info!("Audit logging enabled, output: {}", output.as_str());
    }

    Ok(Some(guard))
}

/// Write an audit event.  If the audit logger was not initialised this is a
/// no‑op.
pub fn audit_log(event: AuditEvent) {
    if let Some(logger) = AUDIT_LOGGER.get() {
        logger.write(&event);
    }
}

/// Returns `true` if the audit logger is active.
pub fn is_audit_enabled() -> bool {
    AUDIT_LOGGER.get().is_some()
}

/// Returns `true` if the audit logger is configured to trust RFC 7239
/// `Forwarded` / `X-Forwarded-For` headers for the audit `remote` field.
pub fn audit_trust_forwarded_headers() -> bool {
    TRUST_FORWARDED_HEADERS.get().copied().unwrap_or(false)
}

/// Returns `true` if the audit logger is configured to log API method paths.
pub fn audit_log_api() -> bool {
    LOG_API.get().copied().unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracing_id_is_capped_in_bytes_for_multibyte_input() {
        // 300 four-byte chars ~= 1200 bytes. The old char-count truncation kept
        // 256 chars (~1024 bytes), overshooting the documented byte cap.
        let long = "😀".repeat(300);
        let out = extract_tracing_id(|h| (h == TRACING_ID_HEADERS[0]).then(|| long.clone()))
            .expect("header is present");
        assert!(
            out.len() <= MAX_TRACING_ID_LEN,
            "tracing id not capped in bytes: {} bytes",
            out.len()
        );
        assert!(!out.is_empty());
    }

    #[test]
    fn log_line_is_tagged_and_readable_as_event() {
        let event = AuditEvent {
            timestamp: Utc::now(),
            method: Some("list_collections".to_string()),
            api: None,
            auth_type: AuthType::None,
            subject: None,
            remote: None,
            collection: None,
            tracing_id: None,
            result: AuditResult::Ok,
            error: None,
        };

        let line = serde_json::to_string(&AuditLogLine::new(&event)).expect("serializable");
        assert!(line.starts_with(r#"{"kind":"audit","#), "{line}");

        let parsed: AuditEvent = serde_json::from_str(&line).expect("readable as event");
        assert_eq!(parsed.method, event.method);
        assert_eq!(parsed.timestamp, event.timestamp);
    }

    #[test]
    fn output_defaults_to_file() {
        let config: AuditConfig = serde_json::from_str("{}").expect("empty config is valid");
        assert_eq!(config.output, AuditOutput::File);
    }

    #[test]
    fn output_values_round_trip() {
        for output in [
            AuditOutput::File,
            AuditOutput::Stdout,
            AuditOutput::Stderr,
            AuditOutput::FileAndStdout,
            AuditOutput::FileAndStderr,
        ] {
            let json = format!(r#"{{"output": "{}"}}"#, output.as_str());
            let config: AuditConfig = serde_json::from_str(&json).expect("config is valid");
            assert_eq!(config.output, output);
        }
    }

    #[test]
    fn tracing_id_below_cap_is_unchanged() {
        let out =
            extract_tracing_id(|h| (h == TRACING_ID_HEADERS[0]).then(|| "req-123".to_string()));
        assert_eq!(out.as_deref(), Some("req-123"));
    }
}
