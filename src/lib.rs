mod api;
mod sse;
mod upstream;

pub use upstream::Upstream;

pub fn app() -> axum::Router {
    api::router()
}

pub fn app_with_upstream(upstream: Upstream) -> axum::Router {
    app().merge(api::upstream_routes(upstream))
}

#[cfg(test)]
mod tests {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    #[tokio::test]
    async fn health_endpoint_returns_ok() {
        let response = super::app()
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), axum::http::StatusCode::OK);
    }
}
