use actix_web::HttpRequest;
use actix_web::dev::ServiceRequest;
use actix_web::http::header::{FORWARDED, X_FORWARDED_FOR};

/// Extract the raw forwarded-header value from an actix `ServiceRequest`.
///
/// Checks the RFC 7239 `Forwarded` header first when it is valid ASCII, then falls
/// back to the legacy `X-Forwarded-For` header. The value is returned **as-is** -
/// no parsing or validation is performed; the value can be `for=...` from
/// `Forwarded` or a comma-separated `X-Forwarded-For` list. Downstream log
/// analysis tools handle the format.
///
/// Returns `None` when neither header has a valid ASCII value.
pub fn forwarded_for(req: &ServiceRequest) -> Option<String> {
    forwarded_for_headers(req.headers())
}

/// Same as [`forwarded_for`] but accepts an [`HttpRequest`] (used in the
/// extractor path where no `ServiceRequest` is available).
pub fn forwarded_for_http(req: &HttpRequest) -> Option<String> {
    forwarded_for_headers(req.headers())
}

fn forwarded_for_headers(headers: &actix_web::http::header::HeaderMap) -> Option<String> {
    if let Some(forwarded) = headers
        .get(FORWARDED)
        .and_then(|header| header.to_str().ok())
    {
        return Some(forwarded.to_string());
    }

    headers
        .get(X_FORWARDED_FOR)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
}
