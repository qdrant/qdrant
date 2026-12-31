use std::sync::Arc;
use std::task::{Context, Poll};

use collection::operations::routing::RoutingToken;
use futures::future::BoxFuture;
use storage::audit::{audit_trust_forwarded_headers, extract_tracing_id};
use storage::rbac::Access;
use tonic::Status;
use tower::{Layer, Service};

use super::forwarded;
use crate::common::auth::{Auth, AuthError, AuthKeys, AuthType, log_denied_auth};
use crate::common::inference::api_keys::InferenceToken;

type Request<Body> = http::Request<Body>;
type Response<Body> = http::Response<Body>;

/// Which gRPC API the auth layer guards.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthScope {
    /// Public API: read-write keys, the read-only key and JWTs are all accepted,
    /// and the resulting `Access` is enforced per request by the handlers.
    Public,

    /// Internal (p2p) API: only the read-write keys are accepted. Consensus and
    /// shard traffic never checks `Access` per request, so the key is the gate.
    Internal,
}

/// gRPC path prefix of the remote indexing service, see `indexing_task_api`.
const INDEXING_TASK_SERVICE_PATH: &str = "/qdrant.IndexingTask/";

#[derive(Clone)]
pub struct AuthMiddleware<S> {
    auth_keys: Arc<AuthKeys>,
    scope: AuthScope,
    service: S,
}

async fn check<Body>(
    auth_keys: Arc<AuthKeys>,
    scope: AuthScope,
    mut req: Request<Body>,
) -> Result<Request<Body>, Status>
where
    Body: Send + 'static,
{
    // When the audit logger trusts forwarded headers, read the raw forwarded
    // header value (RFC 7239 `Forwarded` first, otherwise `X-Forwarded-For`)
    // so audit entries store the forwarded value rather than the proxy address.
    // The value is stored as-is and may not be a single client IP.
    // Fall back to the TCP peer address.
    let remote = if audit_trust_forwarded_headers() {
        forwarded::forwarded_for(&req)
    } else {
        None
    }
    .or_else(|| {
        req.extensions()
            .get::<tonic::transport::server::TcpConnectInfo>()
            .and_then(|info| info.remote_addr())
            .map(|addr| addr.ip().to_string())
    });

    let tracing_id = extract_tracing_id(|h| {
        req.headers()
            .get(h)
            .and_then(|val| val.to_str().ok())
            .map(str::to_string)
    });

    // Allow health check endpoints to bypass authentication
    let path = req.uri().path();
    if path == "/qdrant.Qdrant/HealthCheck" || path == "/grpc.health.v1.Health/Check" {
        // Set default full access for health check endpoints
        let auth = Auth::new(
            Access::full("Health check endpoints have full access without authentication"),
            None,
            remote,
            AuthType::None,
            tracing_id,
        );
        let inference_token = InferenceToken(None);

        req.extensions_mut().insert(auth);
        req.extensions_mut().insert(inference_token);

        return Ok(req);
    }

    // Remote indexing: the indexer has no API key. The service checks the one-time task
    // token itself, before decoding the request, and serves only the data of that task. No
    // `Auth` is attached, so no other handler can be reached this way.
    if scope == AuthScope::Internal && path.starts_with(INDEXING_TASK_SERVICE_PATH) {
        return Ok(req);
    }

    let headers = req.headers();
    let get_header = move |key| headers.get(key).and_then(|val| val.to_str().ok());
    let validated = match scope {
        AuthScope::Public => auth_keys.validate_request(get_header).await,
        AuthScope::Internal => auth_keys
            .validate_internal_request(get_header)
            .map(|(access, auth_type)| (access, InferenceToken(None), auth_type, None)),
    };
    let (access, inference_token, auth_type, subject) = validated.map_err(|e| {
        log_denied_auth(path, remote.clone(), tracing_id.clone(), &e);
        match e {
            AuthError::Unauthorized(e) => Status::unauthenticated(e),
            AuthError::Forbidden(e) => Status::permission_denied(e),
            AuthError::StorageError(e) => Status::from(e),
        }
    })?;

    let auth = Auth::new(access, subject, remote, auth_type, tracing_id).with_api(path.to_string());

    let previous = req.extensions_mut().insert(auth);

    debug_assert!(
        previous.is_none(),
        "Previous auth object should not exist in the request"
    );

    let previous_token = req.extensions_mut().insert(inference_token);

    debug_assert!(
        previous_token.is_none(),
        "Previous inference token should not exist in the request"
    );

    Ok(req)
}

impl<S, ReqBody, RespBody> Service<Request<ReqBody>> for AuthMiddleware<S>
where
    S: Service<Request<ReqBody>, Response = Response<RespBody>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    ReqBody: Send + 'static,
    RespBody: Default,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<'static, Result<Self::Response, S::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.service.poll_ready(cx)
    }

    fn call(&mut self, request: Request<ReqBody>) -> Self::Future {
        let auth_keys = self.auth_keys.clone();
        let scope = self.scope;
        let mut service = self.service.clone();

        Box::pin(async move {
            match check(auth_keys, scope, request).await {
                Ok(req) => service.call(req).await,
                Err(e) => Ok(e.into_http()),
            }
        })
    }
}

#[derive(Clone)]
pub struct AuthLayer {
    auth_keys: Arc<AuthKeys>,
    scope: AuthScope,
}

impl AuthLayer {
    /// Auth layer for the public gRPC API.
    pub fn new(auth_keys: AuthKeys) -> Self {
        Self {
            auth_keys: Arc::new(auth_keys),
            scope: AuthScope::Public,
        }
    }

    /// Auth layer for the internal (p2p) gRPC API, accepting read-write keys only.
    pub fn new_internal(auth_keys: AuthKeys) -> Self {
        Self {
            auth_keys: Arc::new(auth_keys),
            scope: AuthScope::Internal,
        }
    }
}

impl<S> Layer<S> for AuthLayer {
    type Service = AuthMiddleware<S>;

    fn layer(&self, service: S) -> Self::Service {
        Self::Service {
            auth_keys: self.auth_keys.clone(),
            scope: self.scope,
            service,
        }
    }
}

/// Extract the per-request [`Auth`] context from a tonic request.
///
/// When no authentication middleware is configured, a default `Auth` with full
/// access is returned.
pub fn extract_auth<R>(req: &mut tonic::Request<R>) -> Auth {
    req.extensions_mut().remove::<Auth>().unwrap_or_else(|| {
        Auth::new(
            Access::full("All requests have full by default access when API key is not configured"),
            None,
            None,
            AuthType::None,
            extract_tracing_id(|h| {
                req.metadata()
                    .get(h)
                    .and_then(|val| val.to_str().ok())
                    .map(str::to_string)
            }),
        )
    })
}

/// Extract the optional read [`RoutingToken`] from a gRPC request's metadata.
///
/// Reads the same key as the REST `X-Qdrant-Routing-Token` header
/// ([`api::HTTP_HEADER_ROUTING_TOKEN`]) from the request metadata. Read directly
/// from metadata (not request extensions) so it works even when no auth layer is
/// installed. Absent or empty metadata yields `None` (default routing).
pub fn extract_routing_token<R>(req: &tonic::Request<R>) -> Option<RoutingToken> {
    let token = req
        .metadata()
        .get(api::HTTP_HEADER_ROUTING_TOKEN)?
        .to_str()
        .ok()?;
    if token.is_empty() {
        return None;
    }
    Some(RoutingToken::from_bytes(token.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_routing_token_from_metadata() {
        let mut req = tonic::Request::new(());
        req.metadata_mut()
            .insert(api::HTTP_HEADER_ROUTING_TOKEN, "user-42".parse().unwrap());
        assert_eq!(
            extract_routing_token(&req),
            Some(RoutingToken::from_bytes(b"user-42")),
        );
    }

    #[test]
    fn missing_metadata_yields_none() {
        assert_eq!(extract_routing_token(&tonic::Request::new(())), None);
    }

    #[test]
    fn empty_metadata_yields_none() {
        let mut req = tonic::Request::new(());
        req.metadata_mut()
            .insert(api::HTTP_HEADER_ROUTING_TOKEN, "".parse().unwrap());
        assert_eq!(extract_routing_token(&req), None);
    }
}
