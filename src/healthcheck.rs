//! Built-in healthcheck probe, run as `qdrant healthcheck`.
//!
//! Sends a single request to the `/readyz` endpoint of a running Qdrant instance
//! and reports whether it is ready to serve requests. The exit code communicates
//! the result:
//!
//! - `0`: the instance is ready
//! - `1`: the instance is not ready, or unreachable
//! - `2`: the check could not be performed (invalid arguments or configuration)
//!
//! The probe is part of the Qdrant binary, so it also works in container images
//! that contain no shell and no HTTP client, such as distroless images:
//!
//! ```yaml
//! # Docker Compose healthcheck
//! healthcheck:
//!   test: ["CMD", "./qdrant", "healthcheck"]
//!   interval: 30s
//!   timeout: 5s
//!   retries: 3
//!   start_period: 30s
//! ```
//!
//! # TLS
//!
//! HTTPS probes always verify the server certificate, against `tls.ca_cert` if
//! configured, and against the bundled root certificates otherwise. A
//! certificate that can't be verified makes the check report the instance as
//! unhealthy. For a probe of the local instance, pass `--uri` with a host name
//! that the server certificate is valid for.
//!
//! When the server requires client certificates
//! (`service.verify_https_client_certificate`), the probe presents `tls.cert`
//! and `tls.key` from the configuration as its client identity. Note that
//! servers reject a client certificate whose Extended Key Usage extension
//! lacks client authentication, which server certificates usually carry. If
//! the configured certificate can't serve as a client identity, pass
//! `--client-cert` and `--client-key` with a suitable one (no EKU extension,
//! or one that includes client authentication).
//!
//! The probe runs as a separate process: pass the server's `--config-path` to
//! derive the same probe URI (environment configuration is inherited
//! automatically), and `--ca-cert` if the server certificate is issued by a
//! different CA than the one `tls.ca_cert` trusts for client certificates —
//! the probe's server trust is kept separate from Actix's inbound client trust
//! policy.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context as _, Result};
use clap::Parser;
use common::defaults::APP_USER_AGENT;
use url::Url;

use crate::settings::{LogMsg, Settings};

/// Process exit code when the instance is ready to serve requests.
const EXIT_CODE_HEALTHY: i32 = 0;

/// Process exit code when the instance is not ready, or unreachable.
const EXIT_CODE_UNHEALTHY: i32 = 1;

/// Process exit code when the check could not be performed.
///
/// Clap uses the same exit code for argument errors, keeping "the check could
/// not run" distinct from "the instance is unhealthy".
const EXIT_CODE_CHECK_ERROR: i32 = 2;

/// Default request timeout in seconds, see [`HealthcheckArgs::timeout`].
const DEFAULT_TIMEOUT_SECS: u64 = 5;

/// Endpoint that is probed when no `--uri` is given.
const READYZ_PATH: &str = "/readyz";

/// Maximum length of the response body included in the healthcheck output.
const MAX_BODY_CHARS: usize = 200;

#[derive(Parser, Debug)]
pub struct HealthcheckArgs {
    /// URI to probe, e.g. `http://127.0.0.1:6333/readyz`.
    ///
    /// If not set, the `/readyz` endpoint of the local Qdrant service is probed,
    /// derived from `service.host`, `service.http_port` and `service.enable_tls`
    /// in the configuration.
    ///
    /// HTTPS probes always verify the server certificate. If it is not valid for
    /// the host in the URI, pass a `--uri` with a host name it is valid for, or
    /// configure `tls.ca_cert`.
    #[arg(long, value_name = "URI")]
    pub uri: Option<String>,

    /// How long to wait for a response from the instance, in seconds.
    #[arg(
        long,
        value_name = "SECS",
        default_value_t = DEFAULT_TIMEOUT_SECS,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub timeout: u64,

    /// Path to an alternative configuration file, used to derive the probe URI
    /// and the TLS settings.
    ///
    /// The healthcheck runs as a separate process and does not inherit the
    /// running server's command line: pass the server's `--config-path` here so
    /// the probe derives the same URI. Configuration set through the
    /// environment is picked up automatically.
    ///
    /// Default path: config/config.yaml
    #[arg(long, value_name = "PATH")]
    pub config_path: Option<String>,

    /// Client certificate (PEM) to present to the server.
    ///
    /// Defaults to `tls.cert` from the configuration, presented when the server
    /// requires client certificates. The certificate must not carry an Extended
    /// Key Usage extension that lacks client authentication — servers reject
    /// such client certificates, and server certificates usually carry one.
    /// Requires `--client-key`.
    #[arg(long, value_name = "PATH", requires = "client_key")]
    pub client_cert: Option<String>,

    /// Client key (PEM) matching `--client-cert`.
    ///
    /// Defaults to `tls.key` from the configuration. Requires `--client-cert`.
    #[arg(long, value_name = "PATH", requires = "client_cert")]
    pub client_key: Option<String>,

    /// CA certificate (PEM) the probe uses to verify the server certificate.
    ///
    /// Defaults to `tls.ca_cert` from the configuration, and to the bundled
    /// root certificates when that is unset. Use it when the server
    /// certificate is issued by a different CA than the one Actix trusts for
    /// incoming client certificates: `tls.ca_cert` serves the inbound client
    /// trust policy and must not be widened for the probe.
    #[arg(long, value_name = "PATH")]
    pub ca_cert: Option<String>,
}

/// Run the healthcheck and return the process exit code.
///
/// `server_config_path` is the `--config-path` of the Qdrant binary itself,
/// used when this healthcheck has no `--config-path` of its own.
pub fn run(args: &HealthcheckArgs, server_config_path: Option<String>) -> i32 {
    let config_path = args.config_path.clone().or(server_config_path);

    // The configuration derives the probe URI and provides the TLS settings.
    // An explicitly given `--uri` makes it optional.
    let settings = match Settings::new(config_path) {
        Ok(settings) => {
            if let Some(code) = report_config_errors(&settings, args.uri.is_some()) {
                return code;
            }
            Some(settings)
        }
        Err(err) if args.uri.is_some() => {
            eprintln!("qdrant healthcheck: warning: failed to load configuration: {err}");
            None
        }
        Err(err) => {
            eprintln!("qdrant healthcheck: error: failed to load configuration: {err}");
            return EXIT_CODE_CHECK_ERROR;
        }
    };

    let uri = match resolve_uri(args.uri.as_deref(), settings.as_ref()) {
        Ok(uri) => uri,
        Err(err) => {
            eprintln!("qdrant healthcheck: error: {err:#}");
            return EXIT_CODE_CHECK_ERROR;
        }
    };

    let timeout = Duration::from_secs(args.timeout);
    // clap enforces both flags or neither, the catch-all arm is defensive
    let explicit_identity = match (&args.client_cert, &args.client_key) {
        (Some(cert), Some(key)) => Some((PathBuf::from(cert), PathBuf::from(key))),
        (None, None) => None,
        _ => None,
    };
    let explicit_ca_cert = args.ca_cert.as_deref().map(PathBuf::from);
    let tls = TlsSettings::resolve(settings.as_ref(), explicit_ca_cert, explicit_identity);

    let client = match build_client(&uri, timeout, tls.as_ref()) {
        Ok(client) => client,
        Err(err) => {
            eprintln!("qdrant healthcheck: error: failed to set up the probe: {err:#}");
            return EXIT_CODE_CHECK_ERROR;
        }
    };

    match send_probe(&client, &uri) {
        Err(err) => {
            eprintln!("qdrant healthcheck: unhealthy: {uri}: {err:#}");
            EXIT_CODE_UNHEALTHY
        }
        Ok(ProbeOutcome::Ready(status)) => {
            println!("qdrant healthcheck: healthy: HTTP {status}");
            EXIT_CODE_HEALTHY
        }
        Ok(ProbeOutcome::NotReady(status, body)) => {
            let body = if body.trim().is_empty() {
                String::new()
            } else {
                format!(": {}", body.trim())
            };
            eprintln!("qdrant healthcheck: unhealthy: {uri}: HTTP {status}{body}");
            EXIT_CODE_UNHEALTHY
        }
    }
}

/// Print configuration load errors, and return the exit code if they must fail
/// the check.
///
/// Error-level messages fail the check when no explicit `--uri` is given,
/// because the configuration determines the probe URI then. Warnings are not
/// printed: a missing `config/config.yaml` is a valid setup, Qdrant has
/// built-in defaults.
fn report_config_errors(settings: &Settings, has_explicit_uri: bool) -> Option<i32> {
    let mut failed = false;
    for msg in &settings.load_errors {
        match msg {
            LogMsg::Error(msg) => {
                if has_explicit_uri {
                    eprintln!("qdrant healthcheck: warning: {msg}");
                } else {
                    eprintln!("qdrant healthcheck: error: {msg}");
                    failed = true;
                }
            }
            LogMsg::Warn(_) => {}
        }
    }
    failed.then_some(EXIT_CODE_CHECK_ERROR)
}

/// Resolve the URI to probe.
fn resolve_uri(uri: Option<&str>, settings: Option<&Settings>) -> Result<Url> {
    let Some(uri) = uri else {
        let Some(settings) = settings else {
            anyhow::bail!("no --uri given and the configuration could not be loaded");
        };
        return derived_uri(
            settings.service.enable_tls,
            &settings.service.host,
            settings.service.http_port,
        );
    };

    let uri = Url::parse(uri).with_context(|| format!("invalid --uri: {uri}"))?;
    match uri.scheme() {
        "http" | "https" => Ok(uri),
        scheme => {
            anyhow::bail!("unsupported scheme {scheme:?} in --uri, expected http or https")
        }
    }
}

/// Derive the probe URI from the service configuration: the `/readyz` endpoint
/// of the local service, with the scheme implied by `service.enable_tls`.
fn derived_uri(enable_tls: bool, host: &str, port: u16) -> Result<Url> {
    let scheme = if enable_tls { "https" } else { "http" };
    let host = probe_host(host);
    Url::parse(&format!("{scheme}://{host}:{port}{READYZ_PATH}"))
        .with_context(|| format!("invalid service host {host:?} in the configuration"))
}

/// Host part of the probe URI for a service that binds to `bind_host`.
///
/// Binds to all interfaces are probed on the loopback interface. IPv6 literal
/// hosts are wrapped in the brackets a URI authority requires; hosts that are
/// already bracketed are left as they are.
#[must_use]
fn probe_host(bind_host: &str) -> String {
    let host = match bind_host {
        "0.0.0.0" | "::" => "127.0.0.1",
        host => host,
    };
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_string()
    }
}

/// TLS settings for the probe.
struct TlsSettings {
    /// CA certificate to verify the server certificate against, from
    /// `--ca-cert`, or from `tls.ca_cert`.
    ca_cert: Option<PathBuf>,
    /// Client certificate and key to present to the server, from the
    /// `--client-cert`/`--client-key` flags, or from `tls.cert` and `tls.key`
    /// when the server requires client certificates
    /// (`service.verify_https_client_certificate`).
    client_identity: Option<(PathBuf, PathBuf)>,
}

impl TlsSettings {
    /// Combine the configuration with the explicit TLS options given with the
    /// `--ca-cert` and `--client-cert`/`--client-key` flags.
    ///
    /// The explicit options take precedence over the configuration-derived
    /// ones, and are used even without a loadable configuration. Returns `None`
    /// without settings and without any explicit option.
    fn resolve(
        settings: Option<&Settings>,
        explicit_ca_cert: Option<PathBuf>,
        explicit_identity: Option<(PathBuf, PathBuf)>,
    ) -> Option<Self> {
        let Some(settings) = settings else {
            if explicit_ca_cert.is_none() && explicit_identity.is_none() {
                return None;
            }
            return Some(Self {
                ca_cert: explicit_ca_cert,
                client_identity: explicit_identity,
            });
        };

        let tls = settings
            .tls
            .as_ref()
            .filter(|_| settings.service.enable_tls);

        let derived_identity = if settings.service.verify_https_client_certificate {
            tls.map(|tls| (PathBuf::from(&tls.cert), PathBuf::from(&tls.key)))
        } else {
            None
        };

        Some(Self {
            ca_cert: explicit_ca_cert
                .or_else(|| tls.and_then(|tls| tls.ca_cert.as_deref().map(PathBuf::from))),
            client_identity: explicit_identity.or(derived_identity),
        })
    }
}

/// Build the HTTP client for the probe.
///
/// Fails if the TLS settings can't be set up, e.g. a missing CA certificate file.
fn build_client(
    uri: &Url,
    timeout: Duration,
    tls: Option<&TlsSettings>,
) -> Result<reqwest::blocking::Client> {
    let builder = reqwest::blocking::Client::builder()
        .timeout(timeout)
        // The probe must not be redirected to another endpoint
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(APP_USER_AGENT.as_str());

    let builder = if uri.scheme() == "https" {
        configure_tls(builder, tls)?
    } else {
        builder
    };

    Ok(builder.build()?)
}

/// Configure TLS verification for an HTTPS probe.
///
/// The server certificate is always verified, against `tls.ca_cert` if
/// configured, and against the bundled root certificates otherwise.
fn configure_tls(
    builder: reqwest::blocking::ClientBuilder,
    tls: Option<&TlsSettings>,
) -> Result<reqwest::blocking::ClientBuilder> {
    let Some(tls) = tls else {
        return Ok(builder);
    };

    let mut builder = builder;

    if let Some((cert, key)) = &tls.client_identity {
        builder = builder.identity(client_identity(cert, key)?);
    }

    if let Some(ca_cert) = &tls.ca_cert {
        builder = builder.add_root_certificate(read_ca_cert(ca_cert)?);
    }

    Ok(builder)
}

fn read_ca_cert(path: &Path) -> Result<reqwest::tls::Certificate> {
    let pem = fs_err::read(path)
        .with_context(|| format!("failed to read CA certificate {}", path.display()))?;
    Ok(reqwest::tls::Certificate::from_pem(&pem)?)
}

fn client_identity(cert: &Path, key: &Path) -> Result<reqwest::tls::Identity> {
    let mut pem = fs_err::read(cert)
        .with_context(|| format!("failed to read TLS certificate {}", cert.display()))?;
    let key_pem =
        fs_err::read(key).with_context(|| format!("failed to read TLS key {}", key.display()))?;
    pem.extend_from_slice(&key_pem);
    Ok(reqwest::tls::Identity::from_pem(&pem)?)
}

/// The outcome of a probe request.
#[derive(Debug)]
enum ProbeOutcome {
    /// The instance answered with a success status.
    Ready(reqwest::StatusCode),
    /// The instance answered with a non-success status, and a snippet of the body.
    NotReady(reqwest::StatusCode, String),
}

/// Send the probe request and classify the answer.
fn send_probe(client: &reqwest::blocking::Client, uri: &Url) -> Result<ProbeOutcome> {
    let response = client.get(uri.as_str()).send()?;

    let status = response.status();
    if status.is_success() {
        Ok(ProbeOutcome::Ready(status))
    } else {
        // The body of `/readyz` explains why the instance is not ready
        let body = response
            .text()
            .unwrap_or_default()
            .chars()
            .take(MAX_BODY_CHARS)
            .collect();
        Ok(ProbeOutcome::NotReady(status, body))
    }
}

#[cfg(test)]
mod tests;
