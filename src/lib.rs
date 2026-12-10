mod access;
mod api;
mod archive;
mod cluster_traffic;
mod network;
mod observe;
mod quota;
mod recovery;
mod resilience;
mod routing;
mod sse;
mod traffic;
mod upstream;
mod usage;

pub use access::{
    AccessControl, ClientAccess, ClientSuspension, GenerationMode, ModelRequestLimits,
    ModelTrafficPolicy, TenantRequestLimits,
};
pub use cluster_traffic::{
    ClusterAdmission, ClusterTrafficStore, UpstreamClusterAdmission, CLUSTER_LEASE_SECONDS,
};
pub use network::{AllowedSourceNetworks, TrustedProxies};
pub use observe::{
    ArchiveConfig, ArchivedExchange, Observer, PersistenceMetrics, PersistenceSinks,
};
pub use quota::{
    ModelPrice, QuotaAggregation, QuotaBlock, QuotaDenial, QuotaMode, QuotaPeriod,
    QuotaReservation, QuotaRule, QuotaUsage, TenantAccess, TokenCategory,
};
pub use recovery::{PendingWrite, RecoverySpool};
pub use resilience::ResiliencePolicy;
pub use routing::{UpstreamInstance, UpstreamPool};
pub use traffic::{ClientLimits, TrafficDenied, TrafficRegistry, TrafficRejection};
pub use upstream::{Protocol, Upstream};

pub fn app() -> axum::Router {
    api::router()
}

/// Builds model routes for embedding behind independently managed authentication.
pub fn app_with_upstream(upstream: Upstream) -> axum::Router {
    app().merge(api::upstream_routes(UpstreamPool::single(upstream)))
}

pub fn app_with_access(upstream: Upstream, access: AccessControl) -> axum::Router {
    let pool = UpstreamPool::single(upstream);
    let access = std::sync::Arc::new(access.with_upstream_routes(&pool));
    app().merge(api::protected_upstream_routes(pool, access))
}

pub fn observed_app(upstream: Upstream, access: AccessControl, observer: Observer) -> axum::Router {
    routed_app(UpstreamPool::single(upstream), access, observer)
}

pub fn routed_app(pool: UpstreamPool, access: AccessControl, observer: Observer) -> axum::Router {
    routed_app_with_access(pool, access, observer).0
}

/// Returns the authenticated router and the same compiled policies it uses for dispatch.
pub fn routed_app_with_access(
    pool: UpstreamPool,
    access: AccessControl,
    observer: Observer,
) -> (axum::Router, std::sync::Arc<AccessControl>) {
    let access = std::sync::Arc::new(access.with_upstream_routes(&pool));
    let router = app().merge(
        api::protected_upstream_routes(pool, access.clone()).route_layer(
            axum::middleware::from_fn_with_state(observer, observe::request),
        ),
    );
    (router, access)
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
