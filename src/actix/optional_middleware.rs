use std::task::{Context, Poll};

use actix_web::body::EitherBody;
use actix_web::dev::{Service, ServiceResponse, Transform};
use futures_util::future::{Either, FutureExt as _, LocalBoxFuture, MapOk, TryFutureExt as _};

/// Middleware that is only applied if it is configured.
///
/// Like [`actix_web::middleware::Condition`], but takes an [`Option`], so that the middleware
/// does not have to exist when it is disabled.
pub struct OptionalMiddleware<T> {
    transform: Option<T>,
}

impl<T> OptionalMiddleware<T> {
    pub fn new(transform: Option<T>) -> Self {
        Self { transform }
    }
}

impl<S, T, Req, BE, BD, Err> Transform<S, Req> for OptionalMiddleware<T>
where
    S: Service<Req, Response = ServiceResponse<BD>, Error = Err> + 'static,
    T: Transform<S, Req, Response = ServiceResponse<BE>, Error = Err>,
    T::Future: 'static,
    T::InitError: 'static,
    T::Transform: 'static,
{
    type Response = ServiceResponse<EitherBody<BE, BD>>;
    type Error = Err;
    type Transform = OptionalMiddlewareService<T::Transform, S>;
    type InitError = T::InitError;
    type Future = LocalBoxFuture<'static, Result<Self::Transform, Self::InitError>>;

    fn new_transform(&self, service: S) -> Self::Future {
        match &self.transform {
            Some(transform) => transform
                .new_transform(service)
                .map(|result| result.map(OptionalMiddlewareService::Enabled))
                .boxed_local(),
            None => async move { Ok(OptionalMiddlewareService::Disabled(service)) }.boxed_local(),
        }
    }
}

pub enum OptionalMiddlewareService<E, D> {
    /// The middleware is configured and wraps the service.
    Enabled(E),
    /// The middleware is not configured, requests go to the service directly.
    Disabled(D),
}

type IntoResponse<B, Res> = fn(ServiceResponse<B>) -> Res;

impl<E, D, Req, BE, BD, Err> Service<Req> for OptionalMiddlewareService<E, D>
where
    E: Service<Req, Response = ServiceResponse<BE>, Error = Err>,
    D: Service<Req, Response = ServiceResponse<BD>, Error = Err>,
{
    type Response = ServiceResponse<EitherBody<BE, BD>>;
    type Error = Err;
    type Future = Either<
        MapOk<E::Future, IntoResponse<BE, Self::Response>>,
        MapOk<D::Future, IntoResponse<BD, Self::Response>>,
    >;

    fn poll_ready(&self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        match self {
            Self::Enabled(service) => service.poll_ready(cx),
            Self::Disabled(service) => service.poll_ready(cx),
        }
    }

    fn call(&self, req: Req) -> Self::Future {
        match self {
            Self::Enabled(service) => Either::Left(
                service
                    .call(req)
                    .map_ok(ServiceResponse::map_into_left_body as IntoResponse<_, _>),
            ),
            Self::Disabled(service) => Either::Right(
                service
                    .call(req)
                    .map_ok(ServiceResponse::map_into_right_body as IntoResponse<_, _>),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use actix_web::middleware::DefaultHeaders;
    use actix_web::test::{self, TestRequest};
    use actix_web::{App, web};

    use super::OptionalMiddleware;

    const HEADER: &str = "x-optional-middleware";

    /// Send one request through an app wrapped in the optional middleware, return the value of
    /// the header the middleware sets, and check the body is passed through.
    async fn header_after_request(transform: Option<DefaultHeaders>) -> Option<String> {
        let app = test::init_service(
            App::new()
                .wrap(OptionalMiddleware::new(transform))
                .route("/", web::get().to(|| async { "body" })),
        )
        .await;
        let res = test::call_service(&app, TestRequest::default().to_request()).await;
        assert!(res.status().is_success());
        let header = res
            .headers()
            .get(HEADER)
            .map(|value| value.to_str().unwrap().to_string());
        assert_eq!(test::read_body(res).await, "body");
        header
    }

    #[actix_web::test]
    async fn test_configured_middleware_is_applied() {
        let transform = DefaultHeaders::new().add((HEADER, "applied"));
        let header = header_after_request(Some(transform)).await;
        assert_eq!(header.as_deref(), Some("applied"));
    }

    #[actix_web::test]
    async fn test_missing_middleware_is_skipped() {
        let header = header_after_request(None).await;
        assert_eq!(header, None);
    }
}
