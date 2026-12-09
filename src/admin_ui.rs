use axum::{
    http::header::{
        CACHE_CONTROL, CONTENT_SECURITY_POLICY, CONTENT_TYPE, REFERRER_POLICY,
        X_CONTENT_TYPE_OPTIONS,
    },
    response::IntoResponse,
    routing::get,
    Router,
};

pub(crate) fn router() -> Router {
    Router::new()
        .route("/admin", get(index))
        .route("/admin/", get(index))
        .route(
            "/admin/ui.css",
            get(|| async { asset("text/css; charset=utf-8", include_str!("admin_ui/ui.css")) }),
        )
        .route(
            "/admin/ui.js",
            get(|| async {
                asset(
                    "text/javascript; charset=utf-8",
                    include_str!("admin_ui/ui.js"),
                )
            }),
        )
        .route(
            "/admin/components.js",
            get(|| async { javascript(include_str!("admin_ui/components.js")) }),
        )
        .route(
            "/admin/resources.js",
            get(|| async { javascript(include_str!("admin_ui/resources.js")) }),
        )
        .route(
            "/admin/operations.js",
            get(|| async { javascript(include_str!("admin_ui/operations.js")) }),
        )
        .route(
            "/admin/i18n.js",
            get(|| async { javascript(include_str!("admin_ui/i18n.js")) }),
        )
        .route(
            "/admin/locales/zh-CN.js",
            get(|| async { javascript(include_str!("admin_ui/locales/zh-CN.js")) }),
        )
        .route(
            "/admin/locales/en.js",
            get(|| async { javascript(include_str!("admin_ui/locales/en.js")) }),
        )
        .route(
            "/admin/logo.png",
            get(|| async {
                (
                    [(CONTENT_TYPE, "image/png")],
                    include_bytes!("../assets/orbigate-logo.png").as_slice(),
                )
            }),
        )
}

fn javascript(content: &'static str) -> impl IntoResponse {
    asset("text/javascript; charset=utf-8", content)
}

async fn index() -> impl IntoResponse {
    asset(
        "text/html; charset=utf-8",
        include_str!("admin_ui/index.html"),
    )
}

fn asset(content_type: &'static str, content: &'static str) -> impl IntoResponse {
    ([
        (CONTENT_TYPE, content_type),
        (CACHE_CONTROL, "no-store"),
        (REFERRER_POLICY, "no-referrer"),
        (X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (CONTENT_SECURITY_POLICY, "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"),
    ], content)
}
