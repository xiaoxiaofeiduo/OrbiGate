use std::{
    error::Error,
    io,
    net::SocketAddr,
    sync::{Arc, RwLock},
};

use axum::{
    body::Body,
    extract::{Path, Request, State},
    http::{
        header::{AUTHORIZATION, CONTENT_TYPE, WWW_AUTHENTICATE},
        StatusCode,
    },
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use futures_util::{stream, StreamExt};
use orbigate::{app, routed_app, ArchiveConfig, Observer};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::Mutex;
use tower::ServiceExt;
use uuid::Uuid;

use crate::{
    config::{required_env, CredentialScope, ManagementConfig, RoutingConfig},
    store::{Revision, Store},
};

pub(crate) struct ManagedGateway {
    pub(crate) gateway: Router,
    pub(crate) admin: Router,
    pub(crate) listen: SocketAddr,
    pub(crate) observer: Observer,
}

struct Management {
    store: Store,
    active: RwLock<(Revision, Router)>,
    updates: Mutex<()>,
    credentials: CredentialScope,
    admin_digest: [u8; 32],
    observer: Observer,
}

pub(crate) async fn start(
    config: ManagementConfig,
    bootstrap: RoutingConfig,
    archive: Option<ArchiveConfig>,
) -> Result<ManagedGateway, Box<dyn Error>> {
    let database_url = required_env(&config.database_url_env)?;
    let admin_key = required_env(&config.api_key_env)?;
    if !admin_key.bytes().all(|byte| byte.is_ascii_graphic()) || database_url == admin_key {
        return Err(
            "the management API requires a separate key with visible ASCII characters".into(),
        );
    }
    let credentials = config.credential_scope(&bootstrap, &admin_key)?;
    let admin_digest = Sha256::digest(admin_key.as_bytes()).into();
    let store = Store::connect(&database_url).await.map_err(|_| {
        format!(
            "cannot initialize PostgreSQL using {}",
            config.database_url_env
        )
    })?;
    let observer = Observer::with_persistence(archive, Some(store.sinks()))?;

    let active = if let Some(revision) = store.latest().await? {
        let gateway = build(&revision.config, &credentials, observer.clone())?;
        (revision, gateway)
    } else {
        let gateway = build(&bootstrap, &credentials, observer.clone())?;
        if let Some(revision) = store.replace(0, "bootstrap", &bootstrap).await? {
            (revision, gateway)
        } else {
            let revision = store
                .latest()
                .await?
                .ok_or("PostgreSQL configuration revision disappeared")?;
            let gateway = build(&revision.config, &credentials, observer.clone())?;
            (revision, gateway)
        }
    };

    tracing::info!(
        revision = active.0.metadata.revision,
        "Loaded gateway configuration from PostgreSQL"
    );
    let state = Arc::new(Management {
        store,
        active: RwLock::new(active),
        updates: Mutex::new(()),
        credentials,
        admin_digest,
        observer: observer.clone(),
    });
    let gateway = Router::new().fallback(dispatch).with_state(state.clone());
    let admin = Router::new()
        .route("/v1/admin/config", get(current).put(replace))
        .route("/v1/admin/config/revisions", get(history))
        .route("/v1/admin/config/revisions/{revision}", get(revision))
        .route("/v1/admin/logs", get(logs))
        .route("/v1/admin/logs/{request_id}", get(log))
        .route("/v1/admin/logs/{request_id}/exchange", get(exchange))
        .route("/v1/admin/logs/{request_id}/bodies/{leg}", get(body))
        .route_layer(middleware::from_fn_with_state(state.clone(), authorize))
        .with_state(state);
    Ok(ManagedGateway {
        gateway,
        admin,
        listen: config.listen,
        observer,
    })
}

fn build(
    config: &RoutingConfig,
    scope: &CredentialScope,
    observer: Observer,
) -> Result<Router, Box<dyn Error>> {
    Ok(match config.clone().build(Some(scope))? {
        Some((pool, access)) => routed_app(pool, access, observer),
        None => app(),
    })
}

async fn dispatch(State(state): State<Arc<Management>>, request: Request) -> Response {
    let router = state.active.read().unwrap().1.clone();
    router
        .oneshot(request)
        .await
        .unwrap_or_else(|never| match never {})
}

async fn authorize(State(state): State<Arc<Management>>, request: Request, next: Next) -> Response {
    let valid = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|header| header.to_str().ok())
        .and_then(|header| header.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .is_some_and(|(_, key)| {
            let digest: [u8; 32] = Sha256::digest(key.as_bytes()).into();
            bool::from(digest.ct_eq(&state.admin_digest))
        });
    if valid {
        next.run(request).await
    } else {
        (
            [(WWW_AUTHENTICATE, "Bearer")],
            error(
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "A valid management key is required",
            ),
        )
            .into_response()
    }
}

type AdminResult<T> = Result<T, AdminError>;

enum AdminError {
    BadRequest(String),
    Conflict(i64),
    NotFound,
    Database,
}

impl From<sqlx::Error> for AdminError {
    fn from(error: sqlx::Error) -> Self {
        tracing::error!(%error, "Management PostgreSQL operation failed");
        Self::Database
    }
}

impl IntoResponse for AdminError {
    fn into_response(self) -> Response {
        match self {
            Self::BadRequest(message) => error(StatusCode::BAD_REQUEST, "invalid_config_or_request", &message),
            Self::Conflict(current) => (StatusCode::CONFLICT, Json(json!({
                "error": { "code": "revision_conflict", "message": "The configuration revision changed", "current_revision": current }
            }))).into_response(),
            Self::NotFound => error(StatusCode::NOT_FOUND, "not_found", "The requested record does not exist"),
            Self::Database => error(StatusCode::SERVICE_UNAVAILABLE, "database_unavailable", "The configuration or log store is unavailable"),
        }
    }
}

fn error(status: StatusCode, code: &'static str, message: &str) -> Response {
    (
        status,
        Json(json!({"error": {"code": code, "message": message}})),
    )
        .into_response()
}

async fn current(State(state): State<Arc<Management>>) -> Json<Revision> {
    Json(state.active.read().unwrap().0.clone())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Update {
    expected_revision: i64,
    config: RoutingConfig,
}

async fn replace(
    State(state): State<Arc<Management>>,
    Json(update): Json<Update>,
) -> AdminResult<Json<Revision>> {
    // Complete the database commit and in-memory swap even if the caller disconnects.
    tokio::spawn(async move {
        let _update = state.updates.lock().await;
        let current = state.active.read().unwrap().0.metadata.revision;
        if update.expected_revision != current {
            return Err(AdminError::Conflict(current));
        }
        let router = build(&update.config, &state.credentials, state.observer.clone())
            .map_err(|error| AdminError::BadRequest(error.to_string()))?;
        let Some(revision) = state
            .store
            .replace(current, "management", &update.config)
            .await?
        else {
            let latest = state.store.latest().await?.ok_or(AdminError::Database)?;
            return Err(AdminError::Conflict(latest.metadata.revision));
        };
        let activated = revision.metadata.revision;
        *state.active.write().unwrap() = (revision.clone(), router);
        tracing::info!(
            revision = activated,
            previous_revision = current,
            "Gateway configuration activated"
        );
        Ok(Json(revision))
    })
    .await
    .map_err(|error| {
        tracing::error!(%error, "Configuration update task failed");
        AdminError::Database
    })?
}

async fn history(State(state): State<Arc<Management>>) -> AdminResult<Json<Value>> {
    Ok(Json(json!({"revisions": state.store.history().await?})))
}

async fn revision(
    State(state): State<Arc<Management>>,
    Path(revision): Path<i64>,
) -> AdminResult<Json<Revision>> {
    state
        .store
        .revision(revision)
        .await?
        .map(Json)
        .ok_or(AdminError::NotFound)
}

async fn logs(State(state): State<Arc<Management>>) -> AdminResult<Json<Value>> {
    Ok(Json(json!({"logs": state.store.logs().await?})))
}

fn request_id(value: &str) -> AdminResult<String> {
    Uuid::parse_str(value)
        .map(|uuid| uuid.to_string())
        .map_err(|_| AdminError::BadRequest("request_id must be a UUID".into()))
}

async fn log(
    State(state): State<Arc<Management>>,
    Path(id): Path<String>,
) -> AdminResult<Json<Value>> {
    state
        .store
        .log(&request_id(&id)?)
        .await?
        .map(Json)
        .ok_or(AdminError::NotFound)
}

async fn exchange(
    State(state): State<Arc<Management>>,
    Path(id): Path<String>,
) -> AdminResult<Json<Value>> {
    state
        .store
        .exchange(&request_id(&id)?)
        .await?
        .map(Json)
        .ok_or(AdminError::NotFound)
}

async fn body(
    State(state): State<Arc<Management>>,
    Path((id, leg)): Path<(String, String)>,
) -> AdminResult<Response> {
    let id = request_id(&id)?;
    let first = state
        .store
        .body_chunk(&id, &leg, 0)
        .await?
        .ok_or(AdminError::NotFound)?;
    let remaining = stream::try_unfold(
        (state.store.clone(), id, leg, 1_i64),
        |(store, id, leg, number)| async move {
            match store
                .body_chunk(&id, &leg, number)
                .await
                .map_err(io::Error::other)?
            {
                Some(chunk) => Ok::<_, io::Error>(Some((chunk, (store, id, leg, number + 1)))),
                None => Ok(None),
            }
        },
    );
    let chunks = stream::once(async { Ok::<_, io::Error>(first) }).chain(remaining);
    Ok((
        [(CONTENT_TYPE, "application/octet-stream")],
        Body::from_stream(chunks),
    )
        .into_response())
}
