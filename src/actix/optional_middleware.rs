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
