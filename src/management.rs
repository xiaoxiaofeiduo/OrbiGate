use std::{
    error::Error,
    io,
    path::Path as FsPath,
    sync::{Arc, RwLock},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    body::Body,
    extract::{MatchedPath, Path, Query, Request, State},
    http::{
        header::{
            AUTHORIZATION, CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_TYPE, WWW_AUTHENTICATE,
        },
        HeaderValue, Method, StatusCode,
    },
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Extension, Json, Router,
};
use futures_util::{stream, StreamExt};
use orbigate::{
    app, routed_app_with_access, AccessControl, ArchiveConfig, ClusterTrafficStore, Observer,
    RecoverySpool, TrafficRegistry, UpstreamPool,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::{
    sync::{watch, Mutex},
    time::{interval, MissedTickBehavior},
};
use tower::ServiceExt;
use uuid::Uuid;

use crate::{
    admin_ui,
    config::{
        required_env, CredentialScope, ManagementConfig, NodeSettings, RoutingConfig,
        UpstreamConfig,
    },
    credentials::{self, Kind, Vault},
    node_settings::{NodeControl, SavedSettings},
    operator_store::{Operator, Role},
    store::{LogPage, LogQuery, Revision, Store},
    tenant_store::{QuotaOverview, QuotaReservationsQuery, UsageQuery},
};

pub(crate) struct ManagedGateway {
    pub(crate) gateway: Router,
    pub(crate) admin: Router,
    pub(crate) observer: Observer,
    pub(crate) tasks: ManagementTasks,
}

pub(crate) struct ManagementTasks {
    state: Arc<Management>,
    config: ManagementConfig,
}

impl ManagementTasks {
    pub(crate) fn start(self, shutdown: watch::Receiver<bool>) {
        let config = self.config;
        self.state
            .store
            .start_retention(config.log_retention_days, config.body_retention_days);
        self.state.store.start_traffic_cleanup();
        self.state.store.start_request_log_indexes(shutdown.clone());
        start_config_sync(
            &self.state,
            Duration::from_secs(config.config_sync_interval_secs.get().into()),
        );
        start_heartbeat(&self.state);
        let updates = self.state.recovery.subscribe();
        tokio::spawn(async move {
            tokio::select! {
                _ = watch_recovery(updates) => {}
                _ = crate::shutdown_requested(shutdown) => {}
            }
        });
    }
}

struct Management {
    store: Store,
    active: RwLock<Active>,
    recovery: watch::Sender<Option<UpstreamPool>>,
    updates: Mutex<()>,
    credentials: CredentialScope,
    admin_digest: [u8; 32],
    observer: Observer,
    vault: Option<Vault>,
    node_id: String,
    require_current_revision: bool,
    control: Option<NodeControl>,
}

struct Active {
    revision: Revision,
    router: Router,
    gateway: Option<ActiveGateway>,
    blocked_revision: Option<i64>,
    traffic: TrafficRegistry,
    upstream_traffic: TrafficRegistry,
}

type GatewayConfig = Option<(UpstreamPool, AccessControl)>;
type ActiveGateway = (UpstreamPool, Arc<AccessControl>);

#[derive(Clone)]
struct AuditSubject(String);

pub(crate) async fn start(
    config: ManagementConfig,
    bootstrap: RoutingConfig,
    archive: Option<ArchiveConfig>,
    control: Option<NodeControl>,
) -> Result<ManagedGateway, Box<dyn Error>> {
    let database_url = required_env(&config.database_url_env)?;
    let admin_key = required_env(&config.api_key_env)?;
    if !admin_key.bytes().all(|byte| byte.is_ascii_graphic()) || database_url == admin_key {
        return Err(
            "the management API requires a separate key with visible ASCII characters".into(),
        );
    }
    let credentials = config.credential_scope(&bootstrap, &admin_key)?;
    let vault = Vault::load()?;
    let node_id = std::env::var("ORBIGATE_NODE_ID")
        .or_else(|_| std::env::var("HOSTNAME"))
        .ok()
        .filter(|id| !id.is_empty())
        .unwrap_or_else(|| "local".into());
    let admin_digest = Sha256::digest(admin_key.as_bytes()).into();
    let store = Store::connect(&database_url).await.map_err(|_| {
        format!(
            "cannot initialize PostgreSQL using {}",
            config.database_url_env
        )
    })?;
    let recovery = control
        .as_ref()
        .and_then(|control| control.path.as_deref())
        .and_then(FsPath::parent)
        .or_else(|| archive.as_ref().map(|archive| archive.directory.as_path()))
        .map(|directory| RecoverySpool::open(directory.join("orbigate-pending"), 128 * 1024 * 1024))
        .transpose()
        .map_err(|error| {
            format!("cannot initialize the local persistence recovery spool: {error}")
        })?
        .map(Arc::new);
    let observer = store.observer(archive, recovery)?;

    let active = if let Some(revision) = store.latest().await? {
        let gateway = build(&revision.config, &credentials, &store, vault.as_ref()).await?;
        (revision, gateway)
    } else {
        let gateway = build(&bootstrap, &credentials, &store, vault.as_ref()).await?;
        if let Some(revision) = store.replace(0, "bootstrap", &bootstrap).await? {
            (revision, gateway)
        } else {
            let revision = store
                .latest()
                .await?
                .ok_or("PostgreSQL configuration revision disappeared")?;
            let gateway = build(&revision.config, &credentials, &store, vault.as_ref()).await?;
            (revision, gateway)
        }
    };

    tracing::info!(
        revision = active.0.metadata.revision,
        "Loaded gateway configuration from PostgreSQL"
    );
    let (revision, routing) = active;
    let mut traffic = TrafficRegistry::default();
    let mut upstream_traffic = TrafficRegistry::default();
    let (router, gateway) = build_router(
        routing,
        revision.metadata.revision,
        &node_id,
        observer.clone(),
        &mut traffic,
        &mut upstream_traffic,
        config.require_current_revision.then_some(&store),
    );
    let (recovery, _) = watch::channel(gateway.as_ref().map(|(pool, _)| pool.clone()));
    let state = Arc::new(Management {
        store,
        active: RwLock::new(Active {
            revision,
            router,
            gateway,
            blocked_revision: None,
            traffic,
            upstream_traffic,
        }),
        recovery,
        updates: Mutex::new(()),
        credentials,
        admin_digest,
        observer: observer.clone(),
        vault,
        node_id,
        require_current_revision: config.require_current_revision,
        control,
    });
    let gateway = Router::new()
        .route("/readyz", get(readiness))
        .fallback(dispatch)
        .with_state(state.clone());
    let admin = admin_router(state.clone()).merge(admin_ui::router());
    Ok(ManagedGateway {
        gateway,
        admin,
        observer,
        tasks: ManagementTasks { state, config },
    })
}

async fn heartbeat(state: &Management) -> Result<(), sqlx::Error> {
    let (revision, blocked) = {
        let active = state.active.read().unwrap();
        (active.revision.metadata.revision, active.blocked_revision)
    };
    state
        .store
        .heartbeat(&state.node_id, revision, blocked)
        .await
}

fn start_heartbeat(state: &Arc<Management>) {
    let state = Arc::downgrade(state);
    tokio::spawn(async move {
        let mut timer = interval(Duration::from_secs(5));
        timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            timer.tick().await;
            let Some(state) = state.upgrade() else { break };
            if let Err(error) = heartbeat(&state).await {
                tracing::warn!(%error, "Could not update the node heartbeat");
            }
        }
    });
}

fn start_config_sync(state: &Arc<Management>, period: Duration) {
    let state = Arc::downgrade(state);
    tokio::spawn(async move {
        let mut timer = interval(period);
        timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            timer.tick().await;
            let Some(state) = state.upgrade() else { break };
            if let Err(error) = sync_config(&state).await {
                tracing::warn!(%error, "Could not check shared configuration; retaining the local state");
            }
        }
    });
}

async fn sync_config(state: &Management) -> Result<(), sqlx::Error> {
    let checked = {
        let active = state.active.read().unwrap();
        active
            .blocked_revision
            .unwrap_or(active.revision.metadata.revision)
    };
    let Some(revision) = state.store.latest_after(checked).await? else {
        return Ok(());
    };
    let _update = state.updates.lock().await;
    let target = revision.metadata.revision;
    let current = state.active.read().unwrap().revision.metadata.revision;
    if target <= current {
        return Ok(());
    }
    match build(
        &revision.config,
        &state.credentials,
        &state.store,
        state.vault.as_ref(),
    )
    .await
    {
        Ok(config) => activate(state, revision, config),
        Err(error) => match error.downcast::<sqlx::Error>() {
            Ok(error) => return Err(*error),
            Err(error) => {
                state.active.write().unwrap().blocked_revision = Some(target);
                tracing::error!(revision = target, %error, "Shared configuration is incompatible with this node");
            }
        },
    }
    heartbeat(state).await?;
    Ok(())
}

fn activate(state: &Management, revision: Revision, config: GatewayConfig) {
    let mut active = state.active.write().unwrap();
    tracing::info!(
        revision = revision.metadata.revision,
        previous_revision = active.revision.metadata.revision,
        "Gateway configuration activated"
    );
    let Active {
        traffic,
        upstream_traffic,
        ..
    } = &mut *active;
    let (router, gateway) = build_router(
        config,
        revision.metadata.revision,
        &state.node_id,
        state.observer.clone(),
        traffic,
        upstream_traffic,
        state.require_current_revision.then_some(&state.store),
    );
    active.router = router;
    state
        .recovery
        .send_replace(gateway.as_ref().map(|(pool, _)| pool.clone()));
    active.gateway = gateway;
    active.revision = revision;
    active.blocked_revision = None;
}

async fn watch_recovery(mut updates: watch::Receiver<Option<UpstreamPool>>) {
    loop {
        let pool = updates.borrow_and_update().clone();
        let recover = async {
            if let Some(pool) = pool {
                pool.run_recovery().await;
            }
            std::future::pending::<()>().await;
        };
        tokio::select! {
            biased;
            changed = updates.changed() => {
                if changed.is_err() {
                    return;
                }
            }
            _ = recover => {}
        }
    }
}

fn admin_router(state: Arc<Management>) -> Router {
    Router::new()
        .route("/v1/admin/config", get(current).put(replace))
        .route("/v1/admin/clients/effective-policy", get(effective_policy))
        .route("/v1/admin/clients/traffic", get(client_traffic))
        .route("/v1/admin/config/validate", post(validate))
        .route("/v1/admin/config/policy-preview", post(policy_preview))
        .route("/v1/admin/config/revisions", get(history))
        .route("/v1/admin/config/revisions/{revision}", get(revision))
        .route("/v1/admin/logs", get(logs))
        .route("/v1/admin/overview", get(overview))
        .route("/v1/admin/nodes", get(nodes))
        .route("/v1/admin/system", get(system).put(stage_system))
        .route(
            "/v1/admin/system/pending",
            axum::routing::delete(discard_system),
        )
        .route(
            "/v1/admin/credentials",
            get(credential_list).post(create_credential),
        )
        .route(
            "/v1/admin/credentials/{id}",
            axum::routing::delete(retire_credential),
        )
        .route("/v1/admin/upstreams/probe", post(probe_upstream))
        .route("/v1/admin/upstreams/health", get(upstream_health))
        .route("/v1/admin/usage", get(usage))
        .route("/v1/admin/usage.csv", get(usage_csv))
        .route("/v1/admin/quotas", get(quotas))
        .route("/v1/admin/quotas/overview", get(quota_overview))
        .route("/v1/admin/quotas/reservations", get(quota_reservations))
        .route(
            "/v1/admin/quotas/reservations/{request_id}/release",
            post(release_quota_reservation),
        )
        .route("/v1/admin/tenant-traffic", get(tenant_traffic))
        .route("/v1/admin/model-traffic", get(model_traffic))
        .route("/v1/admin/logs/{request_id}", get(log))
        .route("/v1/admin/logs/{request_id}/exchange", get(exchange))
        .route("/v1/admin/logs/{request_id}/bodies/{leg}", get(body))
        .route("/v1/admin/identity", get(identity))
        .route("/v1/admin/operators", get(operators).post(create_operator))
        .route(
            "/v1/admin/operators/{id}",
            axum::routing::delete(revoke_operator),
        )
        .route("/v1/admin/audit", get(audit))
        .route_layer(middleware::from_fn_with_state(state.clone(), authorize))
        .with_state(state)
}

async fn build(
    config: &RoutingConfig,
    scope: &CredentialScope,
    store: &Store,
    vault: Option<&Vault>,
) -> Result<GatewayConfig, Box<dyn Error>> {
    let ids = config.credential_ids();
    let managed;
    let scope = if ids.is_empty() {
        scope
    } else {
        managed = scope_with_credentials(scope, store, vault, &ids).await?;
        &managed
    };
    let store = Arc::new(store.clone());
    config
        .clone()
        .build(Some(scope), Some(store.clone()), Some(store))
}

fn build_router(
    config: GatewayConfig,
    revision: i64,
    node_id: &str,
    observer: Observer,
    traffic: &mut TrafficRegistry,
    upstream_traffic: &mut TrafficRegistry,
    revision_store: Option<&Store>,
) -> (Router, Option<ActiveGateway>) {
    match config {
        Some((pool, access)) => {
            let pool = pool
                .with_traffic_registry(upstream_traffic)
                .with_revision(revision);
            let access = match revision_store {
                Some(store) => access.with_revision_store(Arc::new(store.clone())),
                None => access,
            };
            let (router, access) = routed_app_with_access(
                pool.clone(),
                access
                    .with_traffic_registry(traffic)
                    .with_revision(revision),
                observer.with_request_origin(node_id, revision),
            );
            (router, Some((pool, access)))
        }
        None => (app(), None),
    }
}

async fn scope_with_credentials(
    scope: &CredentialScope,
    store: &Store,
    vault: Option<&Vault>,
    ids: &[String],
) -> Result<CredentialScope, Box<dyn Error>> {
    let vault = vault.ok_or("ORBIGATE_CREDENTIAL_KEY is required for managed credentials")?;
    let mut result = scope.clone();
    for (id, kind, mut ciphertext) in store.credential_values(ids).await? {
        let value = vault
            .open(&credentials::context(&id, &kind), &mut ciphertext)
            .map_err(|_| format!("cannot decrypt managed credential {id}"))?;
        let role = match kind.as_str() {
            "upstream" => Kind::Upstream,
            "client" => Kind::Client,
            _ => return Err("unknown managed credential kind".into()),
        };
        result.managed.insert(id, (role, value));
    }
    Ok(result)
}

async fn dispatch(State(state): State<Arc<Management>>, request: Request) -> Response {
    let router = {
        let active = state.active.read().unwrap();
        if active.blocked_revision.is_some() && request.uri().path() != "/healthz" {
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                "configuration_unavailable",
                "This node cannot apply the shared gateway configuration",
            )
            .into_response();
        }
        active.router.clone()
    };
    router
        .oneshot(request)
        .await
        .unwrap_or_else(|never| match never {})
}

async fn readiness(State(state): State<Arc<Management>>) -> Response {
    let (revision, blocked) = {
        let active = state.active.read().unwrap();
        (active.revision.metadata.revision, active.blocked_revision)
    };
    let pending = if blocked.is_none() && state.require_current_revision {
        match state.store.published_config_revision().await {
            Ok(published) => (published != revision).then_some(published),
            Err(_) => return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({
                "status": "unavailable", "revision": revision, "reason": "configuration_unavailable",
            }))).into_response(),
        }
    } else {
        blocked
    };
    match pending {
        Some(pending) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "status": "unavailable", "revision": revision, "pending_revision": pending,
            })),
        )
            .into_response(),
        None => Json(json!({"status": "ready", "revision": revision})).into_response(),
    }
}

async fn authorize(State(state): State<Arc<Management>>, request: Request, next: Next) -> Response {
    let mut response = authorize_request(&state, request, next)
        .await
        .unwrap_or_else(IntoResponse::into_response);
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn authorize_request(
    state: &Management,
    mut request: Request,
    next: Next,
) -> AdminResult<Response> {
    let key = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|header| header.to_str().ok())
        .and_then(|header| header.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map(|(_, key)| key);
    let actor = match key {
        Some(key) => {
            let digest: [u8; 32] = Sha256::digest(key.as_bytes()).into();
            if bool::from(digest.ct_eq(&state.admin_digest)) {
                Some(Operator {
                    name: "management".into(),
                    role: Role::Owner,
                })
            } else if key.starts_with("operator-og-") {
                state.store.operator(&digest).await?
            } else {
                None
            }
        }
        None => None,
    };
    let Some(actor) = actor else {
        return Ok((
            [(WWW_AUTHENTICATE, "Bearer")],
            error(
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "A valid management key is required",
            ),
        )
            .into_response());
    };
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str)
        .unwrap_or_default();
    let read = matches!(*request.method(), Method::GET | Method::HEAD);
    let (scope, action) = match (route, read) {
        ("/v1/admin/operators", true) | ("/v1/admin/audit", true) => (Role::Owner, None),
        ("/v1/admin/operators", false) => (Role::Owner, Some("operator.create")),
        ("/v1/admin/operators/{id}", false) => (Role::Owner, Some("operator.revoke")),
        ("/v1/admin/config", false) => (Role::Editor, Some("config.publish")),
        ("/v1/admin/config/validate" | "/v1/admin/config/policy-preview", false) => {
            (Role::Editor, None)
        }
        ("/v1/admin/credentials", false) => (Role::Credentials, Some("credential.create")),
        ("/v1/admin/credentials/{id}", false) => (Role::Credentials, Some("credential.revoke")),
        ("/v1/admin/logs/{request_id}/exchange", _) => (Role::Archive, Some("archive.manifest")),
        ("/v1/admin/logs/{request_id}/bodies/{leg}", _) => (Role::Archive, Some("archive.body")),
        ("/v1/admin/system", false) => (Role::Owner, Some("node.stage")),
        ("/v1/admin/system/pending", false) => (Role::Owner, Some("node.discard")),
        ("/v1/admin/upstreams/probe", false) => (Role::Owner, Some("upstream.probe")),
        // A release writes its audit row in the same transaction as the quota update.
        ("/v1/admin/quotas/reservations/{request_id}/release", false) => (Role::Owner, None),
        (_, true) => (Role::Viewer, None),
        _ => (Role::Owner, None),
    };
    if actor.role != Role::Owner && scope != Role::Viewer && actor.role != scope {
        return Err(AdminError::Forbidden);
    }
    let audit = if let Some(action) = action {
        let subject = request
            .uri()
            .path()
            .split('/')
            .nth(4)
            .and_then(|id| request_id(id).ok());
        let node_action = matches!(action, "node.stage" | "node.discard");
        let subject = if node_action {
            Some(state.node_id.as_str())
        } else {
            subject.as_deref()
        };
        Some(
            state
                .store
                .begin_audit(&actor.name, action, subject)
                .await?,
        )
    } else {
        None
    };
    request.extensions_mut().insert(actor);
    let response = next.run(request).await;
    if let Some(id) = audit {
        let store = state.store.clone();
        let status = response.status().as_u16();
        let subject = response
            .extensions()
            .get::<AuditSubject>()
            .map(|subject| subject.0.clone());
        let finish = async move {
            if let Err(error) = store.finish_audit(&id, status, subject.as_deref()).await {
                tracing::error!(audit_id = id, %error, "Could not record management operation status");
            }
        };
        if action == Some("archive.body") {
            // A download retains its PostgreSQL connection until the stream is consumed.
            tokio::spawn(finish);
        } else {
            finish.await;
        }
    }
    Ok(response)
}

type AdminResult<T> = Result<T, AdminError>;

#[derive(Debug)]
enum AdminError {
    BadRequest(String),
    Conflict(i64),
    QuotaWindowChanged,
    QuotaReservationNotReleasable,
    NotFound,
    Forbidden,
    DuplicateOperator,
    Database,
}

impl From<sqlx::Error> for AdminError {
    fn from(error: sqlx::Error) -> Self {
        tracing::error!(%error, "Management PostgreSQL operation failed");
        Self::Database
    }
}

impl AdminError {
    fn configuration(error: Box<dyn Error>) -> Self {
        match error.downcast::<sqlx::Error>() {
            Ok(error) => Self::from(*error),
            Err(error) => Self::BadRequest(error.to_string()),
        }
    }
}

impl IntoResponse for AdminError {
    fn into_response(self) -> Response {
        match self {
            Self::BadRequest(message) => error(StatusCode::BAD_REQUEST, "invalid_config_or_request", &message),
            Self::Conflict(current) => (StatusCode::CONFLICT, Json(json!({
                "error": { "code": "revision_conflict", "message": "The configuration revision changed", "current_revision": current }
            }))).into_response(),
            Self::QuotaWindowChanged => error(StatusCode::CONFLICT, "quota_window_changed", "The UTC quota window changed. Refresh the quota overview."),
            Self::QuotaReservationNotReleasable => error(StatusCode::CONFLICT, "quota_reservation_not_releasable", "Only a completed request with unverified usage and remaining reserved budget can be released"),
            Self::NotFound => error(StatusCode::NOT_FOUND, "not_found", "The requested record does not exist"),
            Self::Forbidden => error(StatusCode::FORBIDDEN, "forbidden", "Your management role does not allow this operation"),
            Self::DuplicateOperator => error(StatusCode::CONFLICT, "duplicate_operator", "An operator with this name already exists"),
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
    Json(state.active.read().unwrap().revision.clone())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EffectivePolicyQuery {
    client: String,
    model: String,
}

fn model_policy_snapshot(
    pool: &UpstreamPool,
    access: &AccessControl,
    config: &RoutingConfig,
    query: &EffectivePolicyQuery,
) -> Option<Value> {
    let policy = access.model_policy(pool, &query.client, &query.model)?;
    let tenant_model_limits = policy["tenant"]
        .as_str()
        .and_then(|tenant| config.tenant_model_traffic_limits(tenant, &query.model));
    let model_limits = config.model_traffic_limits(&query.model);
    Some(
        json!({"policy": policy, "tenant_model_limits": tenant_model_limits, "global_model_limits": model_limits}),
    )
}

async fn effective_policy(
    State(state): State<Arc<Management>>,
    Query(query): Query<EffectivePolicyQuery>,
) -> AdminResult<Json<Value>> {
    let active = state.active.read().unwrap();
    let (pool, access) = active.gateway.as_ref().ok_or(AdminError::NotFound)?;
    let mut snapshot = model_policy_snapshot(pool, access, &active.revision.config, &query)
        .ok_or(AdminError::NotFound)?;
    snapshot["node_id"] = json!(state.node_id);
    snapshot["revision"] = json!(active.revision.metadata.revision);
    snapshot["blocked_revision"] = json!(active.blocked_revision);
    Ok(Json(snapshot))
}

async fn client_traffic(
    State(state): State<Arc<Management>>,
    Query(query): Query<EffectivePolicyQuery>,
) -> AdminResult<Json<Value>> {
    let (policy, revision, blocked_revision, local) = {
        let active = state.active.read().unwrap();
        let (pool, access) = active.gateway.as_ref().ok_or(AdminError::NotFound)?;
        let policy = model_policy_snapshot(pool, access, &active.revision.config, &query)
            .ok_or(AdminError::NotFound)?;
        let local = access.local_model_traffic(&query.client, &query.model);
        (
            policy,
            active.revision.metadata.revision,
            active.blocked_revision,
            local,
        )
    };
    let tenant = policy["policy"]["tenant"].as_str();
    let (sampled_at_ms, usage) = match local {
        Some(usage) => (
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64,
            usage,
        ),
        None => {
            let (shared_revision, sampled_at_ms, usage) = state
                .store
                .client_traffic(&query.client, &query.model, tenant)
                .await?;
            if shared_revision != revision {
                return Err(AdminError::Conflict(shared_revision));
            }
            (sampled_at_ms, usage)
        }
    };
    Ok(Json(json!({
        "client": query.client, "model": query.model, "tenant": tenant,
        "node_id": state.node_id, "revision": revision, "blocked_revision": blocked_revision,
        "sampled_at_ms": sampled_at_ms, "usage": usage,
        "limits": policy["policy"]["traffic_limits"], "tenant_model_limits": policy["tenant_model_limits"],
    })))
}

async fn upstream_health(State(state): State<Arc<Management>>) -> Json<Value> {
    let (mut snapshot, shared) = {
        let active = state.active.read().unwrap();
        let pool = state.recovery.borrow();
        (
            json!({
                "node_id": state.node_id,
                "revision": active.revision.metadata.revision,
                "blocked_revision": active.blocked_revision,
                "health": pool.as_ref().map(UpstreamPool::health_snapshot)
            }),
            pool.as_ref()
                .is_some_and(UpstreamPool::has_shared_upstreams),
        )
    };
    if shared {
        if let Ok(Ok((active, requests, cooldowns, model_cooldowns, model_traffic))) =
            tokio::time::timeout(Duration::from_secs(2), state.store.shared_upstream_counts()).await
        {
            snapshot["shared_active_requests"] = active;
            snapshot["shared_requests_in_window"] = requests;
            snapshot["shared_retry_after_seconds"] = cooldowns;
            snapshot["shared_model_retry_after_seconds"] = model_cooldowns;
            snapshot["shared_provider_model_traffic"] = model_traffic;
        }
    }
    Json(snapshot)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Update {
    expected_revision: i64,
    config: RoutingConfig,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PolicyPreview {
    expected_revision: i64,
    config: RoutingConfig,
    client: String,
    model: String,
}

async fn policy_preview(
    State(state): State<Arc<Management>>,
    Extension(actor): Extension<Operator>,
    Json(preview): Json<PolicyPreview>,
) -> AdminResult<Json<Value>> {
    let query = EffectivePolicyQuery {
        client: preview.client,
        model: preview.model,
    };
    let update = Update {
        expected_revision: preview.expected_revision,
        config: preview.config,
    };
    let draft = validate_update(&state, &update, &actor)
        .await?
        .and_then(|(pool, access)| {
            let access = access.with_upstream_routes(&pool);
            model_policy_snapshot(&pool, &access, &update.config, &query)
        });
    if let Some(newer) = state.store.latest_after(update.expected_revision).await? {
        return Err(AdminError::Conflict(newer.metadata.revision));
    }
    let active = state.active.read().unwrap();
    let revision = active.revision.metadata.revision;
    if revision != update.expected_revision {
        return Err(AdminError::Conflict(revision));
    }
    let current = active.gateway.as_ref().and_then(|(pool, access)| {
        model_policy_snapshot(pool, access, &active.revision.config, &query)
    });
    if current.is_none() && draft.is_none() {
        return Err(AdminError::NotFound);
    }
    Ok(Json(json!({
        "node_id": state.node_id, "revision": revision, "blocked_revision": active.blocked_revision,
        "active": current, "draft": draft,
    })))
}

async fn validate_update(
    state: &Management,
    update: &Update,
    actor: &Operator,
) -> AdminResult<GatewayConfig> {
    {
        let active = state.active.read().unwrap();
        if update.expected_revision != active.revision.metadata.revision {
            return Err(AdminError::Conflict(active.revision.metadata.revision));
        }
        if actor.role != Role::Owner && !update.config.same_upstream_policy(&active.revision.config)
        {
            return Err(AdminError::Forbidden);
        }
    }
    build(
        &update.config,
        &state.credentials,
        &state.store,
        state.vault.as_ref(),
    )
    .await
    .map_err(AdminError::configuration)
}

async fn validate(
    State(state): State<Arc<Management>>,
    Extension(actor): Extension<Operator>,
    Json(update): Json<Update>,
) -> AdminResult<Json<Value>> {
    drop(validate_update(&state, &update, &actor).await?);
    Ok(Json(
        json!({"valid": true, "revision": update.expected_revision}),
    ))
}

async fn replace(
    State(state): State<Arc<Management>>,
    Extension(actor): Extension<Operator>,
    Json(update): Json<Update>,
) -> AdminResult<(Extension<AuditSubject>, Json<Revision>)> {
    // Complete the database commit and in-memory swap even if the caller disconnects.
    tokio::spawn(async move {
        let _update = state.updates.lock().await;
        let current = state.active.read().unwrap().revision.metadata.revision;
        let config = validate_update(&state, &update, &actor).await?;
        let Some(revision) = state
            .store
            .replace(current, &actor.name, &update.config)
            .await?
        else {
            let latest = state.store.latest().await?.ok_or(AdminError::Database)?;
            if latest.metadata.revision == current {
                return Err(AdminError::BadRequest("a referenced credential was retired; select a valid credential and validate again".into()));
            }
            return Err(AdminError::Conflict(latest.metadata.revision));
        };
        activate(&state, revision.clone(), config);
        if let Err(error) = heartbeat(&state).await {
            tracing::warn!(%error, "Could not update node heartbeat after publication");
        }
        Ok((Extension(AuditSubject(format!("r{}", revision.metadata.revision))), Json(revision)))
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

async fn usage(
    State(state): State<Arc<Management>>,
    Query(query): Query<UsageQuery>,
) -> AdminResult<Json<Value>> {
    validate_usage_query(&query)?;
    Ok(Json(state.store.tenant_usage(query).await?))
}

async fn usage_csv(
    State(state): State<Arc<Management>>,
    Query(query): Query<UsageQuery>,
) -> AdminResult<impl IntoResponse> {
    validate_usage_query(&query)?;
    let csv = state.store.tenant_usage_csv(query).await?;
    Ok((
        [
            (CONTENT_TYPE, "text/csv; charset=utf-8"),
            (CONTENT_DISPOSITION, "attachment; filename=usage.csv"),
            (CACHE_CONTROL, "no-store"),
        ],
        csv,
    ))
}

fn validate_usage_query(query: &UsageQuery) -> AdminResult<()> {
    if query
        .tenant
        .as_ref()
        .is_some_and(|tenant| tenant.trim().is_empty())
    {
        return Err(AdminError::BadRequest("tenant must not be blank".into()));
    }
    if query
        .at_ms
        .is_some_and(|ms| !(0..=253_402_300_799_999).contains(&ms))
    {
        return Err(AdminError::BadRequest(
            "expected valid Unix milliseconds for at_ms".into(),
        ));
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QuotaQuery {
    tenant: String,
    client: String,
    model: String,
}

async fn quotas(
    State(state): State<Arc<Management>>,
    Query(query): Query<QuotaQuery>,
) -> AdminResult<Json<Value>> {
    let rules = state
        .active
        .read()
        .unwrap()
        .revision
        .config
        .tenant_rules(&query.tenant, &query.client, &query.model)
        .ok_or(AdminError::NotFound)?
        .to_vec();
    let statuses = state
        .store
        .quota_status(&query.tenant, &query.client, &query.model, &rules, false)
        .await?;
    Ok(Json(
        json!({"tenant": query.tenant, "client": query.client, "model": query.model,
                   "rules": rules, "status": statuses}),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QuotaOverviewQuery {
    tenant: String,
    revision: Option<i64>,
    #[serde(default)]
    offset: usize,
    limit: Option<usize>,
}

async fn quota_overview(
    State(state): State<Arc<Management>>,
    Query(query): Query<QuotaOverviewQuery>,
) -> AdminResult<Json<Value>> {
    let limit = query.limit.unwrap_or(25);
    if query.tenant.trim().is_empty() || !(1..=100).contains(&limit) {
        return Err(AdminError::BadRequest(
            "expected a tenant name and limit between 1 and 100".into(),
        ));
    }
    quota_page(
        state
            .store
            .quota_overview(&query.tenant, query.revision, query.offset, limit)
            .await?,
    )
}

async fn quota_reservations(
    State(state): State<Arc<Management>>,
    Query(mut query): Query<QuotaReservationsQuery>,
) -> AdminResult<Json<Value>> {
    let limit = query.limit.unwrap_or(25);
    if query.tenant.trim().is_empty()
        || query.revision <= 0
        || query.window_start.len() != 10
        || !(1..=100).contains(&limit)
    {
        return Err(AdminError::BadRequest(
            "expected a tenant, revision, UTC window start, and limit between 1 and 100".into(),
        ));
    }
    query.after = query.after.as_deref().map(request_id).transpose()?;
    quota_page(state.store.quota_reservations(query, limit).await?)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QuotaReservationRelease {
    tenant: String,
    reason: String,
}

async fn release_quota_reservation(
    State(state): State<Arc<Management>>,
    Extension(actor): Extension<Operator>,
    Path(id): Path<String>,
    Json(input): Json<QuotaReservationRelease>,
) -> AdminResult<Json<Value>> {
    let id = request_id(&id)?;
    let tenant = input.tenant.trim();
    let reason = input.reason.trim();
    if tenant.is_empty()
        || tenant.contains('\0')
        || reason.is_empty()
        || reason.chars().count() > 500
        || reason.chars().any(char::is_control)
    {
        return Err(AdminError::BadRequest(
            "expected a tenant and a one-line reason of 1 to 500 characters".into(),
        ));
    }
    state
        .store
        .release_quota_reservation(tenant, &id, &actor.name, reason)
        .await?
        .map(Json)
        .ok_or(AdminError::QuotaReservationNotReleasable)
}

fn quota_page(result: QuotaOverview) -> AdminResult<Json<Value>> {
    match result {
        QuotaOverview::Page(page) => Ok(Json(page)),
        QuotaOverview::RevisionChanged(revision) => Err(AdminError::Conflict(revision)),
        QuotaOverview::WindowChanged => Err(AdminError::QuotaWindowChanged),
        QuotaOverview::NotFound => Err(AdminError::NotFound),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TenantTrafficQuery {
    tenant: String,
}

async fn tenant_traffic(
    State(state): State<Arc<Management>>,
    Query(query): Query<TenantTrafficQuery>,
) -> AdminResult<Json<Value>> {
    if query.tenant.trim().is_empty() {
        return Err(AdminError::BadRequest("expected a tenant name".into()));
    }
    state
        .store
        .tenant_traffic(&query.tenant)
        .await?
        .map(Json)
        .ok_or(AdminError::NotFound)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ModelTrafficQuery {
    model: String,
}

async fn model_traffic(
    State(state): State<Arc<Management>>,
    Query(query): Query<ModelTrafficQuery>,
) -> AdminResult<Json<Value>> {
    state
        .store
        .model_traffic(&query.model)
        .await?
        .map(Json)
        .ok_or(AdminError::NotFound)
}

async fn logs(
    State(state): State<Arc<Management>>,
    Query(query): Query<LogQuery>,
) -> AdminResult<Json<LogPage>> {
    const MAX_UNIX_MS: i64 = 253_402_300_799_999;
    let limit = query.limit.unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(AdminError::BadRequest(
            "limit must be between 1 and 200".into(),
        ));
    }
    if [query.from_ms, query.to_ms]
        .into_iter()
        .flatten()
        .any(|ms| !(0..=MAX_UNIX_MS).contains(&ms))
        || query
            .from_ms
            .zip(query.to_ms)
            .is_some_and(|(from, to)| from >= to)
    {
        return Err(AdminError::BadRequest(
            "expected valid Unix milliseconds with from_ms earlier than to_ms".into(),
        ));
    }
    if [
        &query.client,
        &query.credential_ref,
        &query.tenant,
        &query.model,
        &query.outcome,
        &query.node_id,
        &query.endpoint,
        &query.attempted_upstream,
        &query.attempt_outcome,
        &query.skipped_upstream,
    ]
    .into_iter()
    .flatten()
    .any(|value| value.trim().is_empty())
    {
        return Err(AdminError::BadRequest(
            "log filters must not be blank".into(),
        ));
    }
    if query.config_revision.is_some_and(|revision| revision <= 0) {
        return Err(AdminError::BadRequest(
            "config_revision must be positive".into(),
        ));
    }
    if query
        .attempt_status
        .is_some_and(|status| !(100..=999).contains(&status))
    {
        return Err(AdminError::BadRequest(
            "attempt_status must be a three-digit HTTP status".into(),
        ));
    }
    let cursor = query
        .cursor
        .as_deref()
        .map(|cursor| {
            let invalid = || AdminError::BadRequest("invalid log cursor".into());
            let (micros, id) = cursor.split_once(':').ok_or_else(invalid)?;
            let micros = micros
                .parse::<i64>()
                .ok()
                .filter(|value| (0..=MAX_UNIX_MS * 1000 + 999).contains(value))
                .ok_or_else(invalid)?;
            Ok::<_, AdminError>((micros, request_id(id)?))
        })
        .transpose()?;
    Ok(Json(state.store.logs(query, limit, cursor).await?))
}

async fn overview(State(state): State<Arc<Management>>) -> AdminResult<Json<Value>> {
    Ok(Json(state.store.overview().await?))
}

async fn nodes(State(state): State<Arc<Management>>) -> AdminResult<Json<Value>> {
    let mut snapshot = state.store.nodes().await?;
    snapshot["current"] = json!(state.node_id);
    Ok(Json(snapshot))
}

async fn system(State(state): State<Arc<Management>>) -> AdminResult<Json<Value>> {
    let control = state.control.as_ref().ok_or(AdminError::NotFound)?;
    let saved = control.saved.lock().await;
    Ok(Json(
        json!({"editable": control.path.is_some(), "active": control.effective,
        "pending": saved.pending, "failure": saved.failure}),
    ))
}

async fn update_system(
    state: Arc<Management>,
    pending: Option<NodeSettings>,
) -> AdminResult<StatusCode> {
    tokio::spawn(async move { persist_system(&state, pending).await })
        .await
        .map_err(|_| AdminError::Database)?
}

async fn persist_system(
    state: &Management,
    pending: Option<NodeSettings>,
) -> AdminResult<StatusCode> {
    let control = state.control.as_ref().ok_or(AdminError::NotFound)?;
    let path = control.path.clone().ok_or_else(|| {
        AdminError::BadRequest("ORBIGATE_NODE_STATE_DIR is required to save node settings".into())
    })?;
    let mut saved = control.saved.lock().await;
    let next = SavedSettings {
        active: saved.active.clone(),
        pending,
        failure: None,
    };
    let persisted = next.clone();
    tokio::task::spawn_blocking(move || NodeControl::write(&path, &persisted))
        .await
        .map_err(|_| AdminError::Database)?
        .map_err(|error| {
            tracing::error!(%error, "Could not write node settings");
            AdminError::BadRequest("node settings could not be saved to the state directory".into())
        })?;
    *saved = next;
    Ok(StatusCode::NO_CONTENT)
}

async fn stage_system(
    State(state): State<Arc<Management>>,
    Json(settings): Json<NodeSettings>,
) -> AdminResult<StatusCode> {
    settings.validate().map_err(AdminError::configuration)?;
    update_system(state, Some(settings)).await
}

async fn discard_system(State(state): State<Arc<Management>>) -> AdminResult<StatusCode> {
    update_system(state, None).await
}

async fn credential_list(State(state): State<Arc<Management>>) -> AdminResult<Json<Value>> {
    Ok(Json(
        json!({"enabled": state.vault.is_some(), "credentials": state.store.credential_list().await?,
        "environment": {"upstream": state.credentials.environment(Kind::Upstream), "client": state.credentials.environment(Kind::Client)}}),
    ))
}

async fn identity(Extension(actor): Extension<Operator>) -> Json<Operator> {
    Json(actor)
}

async fn operators(State(state): State<Arc<Management>>) -> AdminResult<Json<Value>> {
    Ok(Json(json!({"operators": state.store.operators().await?})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NewOperator {
    name: String,
    role: Role,
}

async fn create_operator(
    State(state): State<Arc<Management>>,
    Json(input): Json<NewOperator>,
) -> AdminResult<(StatusCode, Extension<AuditSubject>, Json<Value>)> {
    let name = input.name.trim();
    if name.is_empty()
        || name.chars().count() > 100
        || name.chars().any(char::is_control)
        || matches!(
            name.to_ascii_lowercase().as_str(),
            "management" | "bootstrap"
        )
        || input.role == Role::Owner
    {
        return Err(AdminError::BadRequest(
            "use a non-reserved operator name of 1–100 visible characters and a delegated role"
                .into(),
        ));
    }
    let id = Uuid::new_v4().to_string();
    let key = format!(
        "operator-{}",
        Vault::client_key().map_err(|_| AdminError::Database)?
    );
    let digest = Sha256::digest(key.as_bytes());
    if !state
        .store
        .add_operator(&id, name, input.role, &digest)
        .await?
    {
        return Err(AdminError::DuplicateOperator);
    }
    Ok((
        StatusCode::CREATED,
        Extension(AuditSubject(id.clone())),
        Json(json!({"id": id, "name": name, "role": input.role, "key": key})),
    ))
}

async fn revoke_operator(
    State(state): State<Arc<Management>>,
    Path(id): Path<String>,
) -> AdminResult<StatusCode> {
    if !state.store.revoke_operator(&request_id(&id)?).await? {
        return Err(AdminError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn audit(State(state): State<Arc<Management>>) -> AdminResult<Json<Value>> {
    Ok(Json(json!({"events": state.store.audit().await?})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NewCredential {
    name: String,
    kind: Kind,
    secret: Option<String>,
}

async fn create_credential(
    State(state): State<Arc<Management>>,
    Json(input): Json<NewCredential>,
) -> AdminResult<(StatusCode, Extension<AuditSubject>, Json<Value>)> {
    let vault = state.vault.as_ref().ok_or_else(|| {
        AdminError::BadRequest("managed credentials are disabled on this node".into())
    })?;
    let name = input.name.trim();
    if name.is_empty() || name.chars().count() > 100 || name.chars().any(char::is_control) {
        return Err(AdminError::BadRequest(
            "credential name must have 1–100 visible characters".into(),
        ));
    }
    let generated = input.kind == Kind::Client && input.secret.is_none();
    let secret = if generated {
        Vault::client_key().map_err(|_| AdminError::Database)?
    } else {
        input.secret.unwrap_or_default()
    };
    if secret.is_empty()
        || secret.len() > 4096
        || !secret.bytes().all(|byte| byte.is_ascii_graphic())
    {
        return Err(AdminError::BadRequest(
            "credential must have 1–4096 visible ASCII characters".into(),
        ));
    }
    state
        .credentials
        .check_value(&secret)
        .map_err(AdminError::BadRequest)?;
    let id = Uuid::new_v4().to_string();
    let kind = input.kind.as_str();
    let ciphertext = vault
        .seal(&credentials::context(&id, kind), &secret)
        .map_err(|_| AdminError::Database)?;
    state
        .store
        .add_credential(&id, name, kind, ciphertext)
        .await?;
    let mut result = json!({"id": id, "name": name, "kind": kind, "disabled": false});
    if generated {
        result["secret"] = json!(secret);
    }
    Ok((
        StatusCode::CREATED,
        Extension(AuditSubject(id)),
        Json(result),
    ))
}

async fn retire_credential(
    State(state): State<Arc<Management>>,
    Path(id): Path<String>,
) -> AdminResult<StatusCode> {
    match state.store.retire_credential(&request_id(&id)?).await? {
        Some(true) => Ok(StatusCode::NO_CONTENT),
        Some(false) => Err(AdminError::BadRequest(
            "publish a configuration without this credential before retiring it".into(),
        )),
        None => Err(AdminError::NotFound),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProbeUpstream {
    upstream: UpstreamConfig,
}

async fn probe_upstream(
    State(state): State<Arc<Management>>,
    Json(input): Json<ProbeUpstream>,
) -> AdminResult<Json<Value>> {
    let managed;
    let scope = if let Some(id) = &input.upstream.credential_id {
        managed = scope_with_credentials(
            &state.credentials,
            &state.store,
            state.vault.as_ref(),
            std::slice::from_ref(id),
        )
        .await
        .map_err(|error| AdminError::BadRequest(error.to_string()))?;
        &managed
    } else {
        &state.credentials
    };
    let count_protocols = input.upstream.token_count_protocols.clone();
    let (target, _) = input
        .upstream
        .build(Some(scope))
        .map_err(|error| AdminError::BadRequest(error.to_string()))?;
    let upstream = &target.upstream;
    let probes = target
        .protocols
        .iter()
        .copied()
        .map(|protocol| (protocol, false))
        .chain(count_protocols.into_iter().map(|protocol| (protocol, true)));
    let results = futures_util::future::join_all(probes.map(|(protocol, count_tokens)| async move {
        let started = Instant::now();
        let (status, error) = if count_tokens { upstream.probe_token_count(protocol).await } else { upstream.probe(protocol).await };
        json!({"protocol": protocol, "operation": if count_tokens { "count_tokens" } else { "generate" },
            "ok": status.is_some_and(|status| (200..300).contains(&status)),
            "status": status, "message": error, "elapsed_ms": started.elapsed().as_millis()})
    })).await;
    Ok(Json(json!({"results": results})))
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
    let mut tx = state.store.body_read().await?;
    let first = Store::body_chunk(&mut tx, &id, &leg, 0)
        .await?
        .ok_or(AdminError::NotFound)?;
    let remaining = stream::try_unfold(
        (tx, id, leg, 1_i64),
        |(mut tx, id, leg, number)| async move {
            match Store::body_chunk(&mut tx, &id, &leg, number)
                .await
                .map_err(io::Error::other)?
            {
                Some(chunk) => Ok::<_, io::Error>(Some((chunk, (tx, id, leg, number + 1)))),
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

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::to_bytes, http::Method};

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_strict_revision_blocks_new_requests_and_preserves_admitted_sse() {
        use axum::body::Bytes;
        use orbigate::{ClientAccess, ClientSuspension, Protocol, Upstream, UpstreamInstance};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::{net::TcpListener, sync::Notify};

        crate::store::tests::with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            let initial = RoutingConfig::default();
            store
                .replace(0, "bootstrap", &initial)
                .await
                .unwrap()
                .unwrap();
            let calls = Arc::new(AtomicUsize::new(0));
            let finish = Arc::new(Notify::new());
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let upstream = Router::new().route(
                "/v1/chat/completions",
                post({
                    let calls = calls.clone();
                    let finish = finish.clone();
                    move || {
                        let finish = finish.clone();
                        calls.fetch_add(1, Ordering::Relaxed);
                        async move {
                            let events = stream::iter([Ok::<_, io::Error>(Bytes::from_static(
                                b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n",
                            ))])
                            .chain(stream::once(async move {
                                finish.notified().await;
                                Ok(Bytes::from_static(b"data: [DONE]\n\n"))
                            }));
                            (
                                [(CONTENT_TYPE, "text/event-stream")],
                                Body::from_stream(events),
                            )
                        }
                    }
                }),
            );
            tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
            let node = |id, revision, paused: bool| {
                let pool = UpstreamPool::new(vec![UpstreamInstance {
                    name: "fixture".into(),
                    upstream: Upstream::new(
                        format!("http://{address}/v1").parse().unwrap(),
                        None,
                        "test".into(),
                        Duration::from_secs(3),
                        None,
                    )
                    .unwrap(),
                    protocols: vec![Protocol::ChatCompletions],
                }])
                .unwrap();
                let client = ClientAccess::new("client".into(), "client-key", vec!["test".into()])
                    .unwrap()
                    .with_suspension(paused.then_some(ClientSuspension::Client));
                build_router(
                    Some((pool, AccessControl::new(vec![client]).unwrap())),
                    revision,
                    id,
                    Observer::new(None).unwrap(),
                    &mut TrafficRegistry::default(),
                    &mut TrafficRegistry::default(),
                    Some(&store),
                )
                .0
            };
            let generate = || {
                Request::post("/v1/chat/completions")
                    .header(AUTHORIZATION, "Bearer client-key")
                    .header(CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        r#"{"model":"test","messages":[{}],"stream":true}"#,
                    ))
                    .unwrap()
            };
            let models = |key| {
                Request::get("/v1/models")
                    .header(AUTHORIZATION, key)
                    .body(Body::empty())
                    .unwrap()
            };
            let lagging = node("b", 1, false);
            let response = lagging.clone().oneshot(generate()).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let mut body = response.into_body().into_data_stream();
            assert!(body.next().await.unwrap().unwrap().ends_with(b"\n\n"));

            store
                .replace(1, "publisher", &initial)
                .await
                .unwrap()
                .unwrap();
            let current = node("a", 2, true);
            assert_eq!(
                current.clone().oneshot(generate()).await.unwrap().status(),
                StatusCode::FORBIDDEN
            );
            for request in [generate(), models("Bearer client-key")] {
                let stale = lagging.clone().oneshot(request).await.unwrap();
                assert_eq!(stale.status(), StatusCode::SERVICE_UNAVAILABLE);
                let result: Value =
                    serde_json::from_slice(&to_bytes(stale.into_body(), 4096).await.unwrap())
                        .unwrap();
                assert_eq!(result["error"]["code"], "configuration_stale");
            }
            assert_eq!(calls.load(Ordering::Relaxed), 1);
            finish.notify_one();
            let end = tokio::time::timeout(Duration::from_secs(2), body.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(end, "data: [DONE]\n\n");
            assert!(body.next().await.is_none());

            store.0.close().await;
            let unavailable = current
                .clone()
                .oneshot(models("Bearer client-key"))
                .await
                .unwrap();
            assert_eq!(unavailable.status(), StatusCode::SERVICE_UNAVAILABLE);
            let result: Value =
                serde_json::from_slice(&to_bytes(unavailable.into_body(), 4096).await.unwrap())
                    .unwrap();
            assert_eq!(result["error"]["code"], "configuration_unavailable");
            assert_eq!(
                current
                    .oneshot(models("Bearer invalid-key"))
                    .await
                    .unwrap()
                    .status(),
                StatusCode::UNAUTHORIZED
            );
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_sync_recovers_after_an_incompatible_revision() {
        crate::store::tests::with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            let initial = RoutingConfig::default();
            let active = store
                .replace(0, "bootstrap", &initial)
                .await
                .unwrap()
                .unwrap();
            let state = Arc::new(Management {
                store: store.clone(),
                active: RwLock::new(Active {
                    revision: active,
                    router: app(),
                    gateway: None,
                    blocked_revision: None,
                    traffic: TrafficRegistry::default(),
                    upstream_traffic: TrafficRegistry::default(),
                }),
                recovery: watch::channel(None).0,
                updates: Mutex::new(()),
                credentials: ManagementConfig::default()
                    .credential_scope(&initial, "sync-test-key")
                    .unwrap(),
                admin_digest: [0; 32],
                observer: Observer::new(None).unwrap(),
                vault: None,
                node_id: "test".into(),
                require_current_revision: true,
                control: None,
            });
            let incompatible: RoutingConfig = serde_json::from_value(json!({
                "upstream":{"base_url":"file:///tmp/model","model":"test","timeout_secs":1}
            }))
            .unwrap();
            store
                .replace(1, "peer", &incompatible)
                .await
                .unwrap()
                .unwrap();
            store.heartbeat("test", 1, None).await.unwrap();
            store.heartbeat("publisher", 2, None).await.unwrap();
            store.heartbeat("stopped", 1, Some(2)).await.unwrap();
            sqlx::query("UPDATE orbigate_nodes SET last_seen = now() - interval '21 seconds' WHERE id = 'stopped'")
                .execute(&store.0).await.unwrap();
            let snapshot = nodes(State(state.clone())).await.unwrap().0;
            assert_eq!(snapshot["current"], "test");
            assert_eq!(snapshot["published_revision"], 2);
            assert!(snapshot["sampled_at_ms"].as_i64().unwrap() > 0);
            assert_eq!(snapshot["nodes"][0]["config_status"], "applied");
            assert_eq!(snapshot["nodes"][1]["config_status"], "offline");
            assert_eq!(snapshot["nodes"][2]["config_status"], "pending");
            let pending = readiness(State(state.clone())).await;
            assert_eq!(pending.status(), StatusCode::SERVICE_UNAVAILABLE);
            let payload: Value = serde_json::from_slice(&to_bytes(pending.into_body(), 4096).await.unwrap()).unwrap();
            assert_eq!(payload["pending_revision"], 2);
            sync_config(&state).await.unwrap();
            // A heartbeat started before the failed update cannot erase the failure.
            store.heartbeat("test", 1, None).await.unwrap();
            let snapshot = nodes(State(state.clone())).await.unwrap().0;
            assert_eq!(snapshot["nodes"][2]["config_status"], "blocked");
            assert_eq!(snapshot["nodes"][2]["blocked_revision"], 2);
            assert_eq!(
                readiness(State(state.clone())).await.status(),
                StatusCode::SERVICE_UNAVAILABLE
            );
            assert_eq!(
                dispatch(
                    State(state.clone()),
                    Request::builder()
                        .uri("/v1/models")
                        .body(Body::empty())
                        .unwrap()
                )
                .await
                .status(),
                StatusCode::SERVICE_UNAVAILABLE
            );
            assert_eq!(current(State(state.clone())).await.0.metadata.revision, 1);
            assert_eq!(
                dispatch(
                    State(state.clone()),
                    Request::builder()
                        .uri("/healthz")
                        .body(Body::empty())
                        .unwrap()
                )
                .await
                .status(),
                StatusCode::OK
            );
            store.replace(2, "peer", &initial).await.unwrap().unwrap();
            sync_config(&state).await.unwrap();
            store.heartbeat("test", 1, Some(2)).await.unwrap();
            let snapshot = nodes(State(state.clone())).await.unwrap().0;
            assert_eq!(snapshot["published_revision"], 3);
            assert_eq!(snapshot["nodes"][2]["config_status"], "applied");
            assert!(snapshot["nodes"][2]["blocked_revision"].is_null());
            assert_eq!(
                readiness(State(state.clone())).await.status(),
                StatusCode::OK
            );
            assert_eq!(current(State(state)).await.0.metadata.revision, 3);
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_admin_dry_run_does_not_publish_and_history_can_be_reapplied() {
        crate::store::tests::with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            let first = RoutingConfig::default();
            store.replace(0, "bootstrap", &first).await.unwrap().unwrap();
            let second: RoutingConfig = serde_json::from_value(json!({
                "resilience": {"max_attempts": 2}
            })).unwrap();
            let active = store.replace(1, "management", &second).await.unwrap().unwrap();
            let key = "console-test-admin";
            let observer = Observer::new(None).unwrap();
            let router = admin_router(Arc::new(Management {
                store: store.clone(),
                active: RwLock::new(Active {
                    revision: active, router: app(), gateway: None, blocked_revision: None, traffic: TrafficRegistry::default(),
                    upstream_traffic: TrafficRegistry::default(),
                }),
                recovery: watch::channel(None).0,
                updates: Mutex::new(()),
                credentials: ManagementConfig::default().credential_scope(&first, key).unwrap(),
                admin_digest: Sha256::digest(key.as_bytes()).into(),
                observer,
                vault: None,
                node_id: "test".into(),
                require_current_revision: false,
                control: None,
            }));
            let send = |method, path, payload: Value| {
                let router = router.clone();
                async move {
                    router.oneshot(Request::builder().method(method).uri(path)
                        .header(AUTHORIZATION, format!("Bearer {key}"))
                        .header(CONTENT_TYPE, "application/json")
                        .body(Body::from(payload.to_string())).unwrap()).await.unwrap()
                }
            };
            let history = send(Method::GET, "/v1/admin/config/revisions/1", Value::Null).await;
            let history: Value = serde_json::from_slice(&to_bytes(history.into_body(), 64 * 1024).await.unwrap()).unwrap();
            let restore = json!({"expected_revision": 2, "config": history["config"]});
            let validation = send(Method::POST, "/v1/admin/config/validate", restore.clone()).await;
            assert_eq!(validation.status(), StatusCode::OK);
            assert_eq!(store.history().await.unwrap().len(), 2);
            let stale = send(Method::POST, "/v1/admin/config/validate",
                json!({"expected_revision":1, "config":history["config"]})).await;
            assert_eq!(stale.status(), StatusCode::CONFLICT);
            let invalid = send(Method::POST, "/v1/admin/config/validate", json!({
                "expected_revision":2,
                "config":{"upstream":{"base_url":"file:///tmp/model","model":"test","timeout_secs":1}}
            })).await;
            assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
            assert_eq!(store.history().await.unwrap().len(), 2);
            let published = send(Method::PUT, "/v1/admin/config", restore).await;
            assert_eq!(published.status(), StatusCode::OK);
            let current = store.latest().await.unwrap().unwrap();
            assert_eq!(current.metadata.revision, 3);
            assert_eq!(serde_json::to_value(current.config).unwrap(), history["config"]);
            store.replace(3, "peer", &first).await.unwrap().unwrap();
            let preview = send(Method::POST, "/v1/admin/config/policy-preview", json!({
                "expected_revision": 3, "config": first, "client": "client", "model": "model",
            })).await;
            assert_eq!(preview.status(), StatusCode::CONFLICT);
            let conflict: Value = serde_json::from_slice(&to_bytes(preview.into_body(), 4096).await.unwrap()).unwrap();
            assert_eq!(conflict["error"]["current_revision"], 4);
            let current = send(Method::GET, "/v1/admin/config", Value::Null).await;
            let current: Value = serde_json::from_slice(&to_bytes(current.into_body(), 4096).await.unwrap()).unwrap();
            assert_eq!(current["revision"], 3);
        }).await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_admin_roles_scope_access_and_audit_named_operations() {
        crate::store::tests::with_test_schema(|url| async move {
            let store = Store::connect(url.as_str()).await.unwrap();
            let config = RoutingConfig::default();
            let active = store.replace(0, "bootstrap", &config).await.unwrap().unwrap();
            let owner = "console-test-admin";
            let router = admin_router(Arc::new(Management {
                store: store.clone(),
                active: RwLock::new(Active {
                    revision: active, router: app(), gateway: None, blocked_revision: None, traffic: TrafficRegistry::default(),
                    upstream_traffic: TrafficRegistry::default(),
                }),
                recovery: watch::channel(None).0,
                updates: Mutex::new(()),
                credentials: ManagementConfig::default().credential_scope(&config, owner).unwrap(),
                admin_digest: Sha256::digest(owner.as_bytes()).into(),
                observer: Observer::new(None).unwrap(),
                vault: None,
                node_id: "test".into(),
                require_current_revision: false,
                control: None,
            }));
            let send = |key: &str, method, path: &str, body: Value| {
                let router = router.clone();
                let request = Request::builder()
                    .method(method).uri(path).header(AUTHORIZATION, format!("Bearer {key}"))
                    .header(CONTENT_TYPE, "application/json")
                    .body(Body::from(body.to_string())).unwrap();
                async move { router.oneshot(request).await.unwrap() }
            };
            let mut operators = std::collections::HashMap::new();
            for role in ["viewer", "editor", "archive", "credentials"] {
                let response = send(owner, Method::POST, "/v1/admin/operators", json!({"name": role, "role": role})).await;
                assert_eq!(response.status(), StatusCode::CREATED);
                let bytes = axum::body::to_bytes(response.into_body(), 8192).await.unwrap();
                let entry: Value = serde_json::from_slice(&bytes).unwrap();
                let key = entry["key"].as_str().unwrap().to_owned();
                assert_eq!(send(&key, Method::GET, "/v1/admin/identity", Value::Null).await.status(), StatusCode::OK);
                assert_eq!(send(&key, Method::GET, "/v1/admin/audit", Value::Null).await.status(), StatusCode::FORBIDDEN);
                operators.insert(role, (key, entry["id"].as_str().unwrap().to_owned()));
            }
            let change = json!({"expected_revision": 1, "config": {"resilience": {"max_attempts": 2}}});
            let config_path = "/v1/admin/config";
            let health_path = "/v1/admin/upstreams/health";
            assert_eq!(send("invalid", Method::GET, health_path, Value::Null).await.status(), StatusCode::UNAUTHORIZED);
            let health = send(&operators["viewer"].0, Method::GET, health_path, Value::Null).await;
            assert_eq!(health.status(), StatusCode::OK);
            assert_eq!(health.headers()[CACHE_CONTROL], "no-store");
            let body = to_bytes(health.into_body(), 4096).await.unwrap();
            assert_eq!(serde_json::from_slice::<Value>(&body).unwrap(), json!({
                "node_id": "test", "revision": 1, "blocked_revision": null, "health": null
            }));
            assert_eq!(send(&operators["viewer"].0, Method::PUT, config_path, change.clone()).await.status(), StatusCode::FORBIDDEN);
            let upstream_change = json!({"expected_revision": 1, "config": {
                "upstream": {"base_url": "https://example.invalid/v1", "model": "test", "timeout_secs": 5}
            }});
            let model_pause = json!({"expected_revision": 1, "config": {"suspended_models": ["test"]}});
            assert_eq!(send(&operators["editor"].0, Method::POST, "/v1/admin/config/validate", model_pause.clone()).await.status(), StatusCode::FORBIDDEN);
            assert_eq!(send(&operators["editor"].0, Method::PUT, config_path, model_pause).await.status(), StatusCode::FORBIDDEN);
            let preview_path = "/v1/admin/config/policy-preview";
            let mut preview = upstream_change.clone();
            preview["client"] = json!("client");
            preview["model"] = json!("test");
            assert_eq!(send(&operators["editor"].0, Method::POST, preview_path, preview).await.status(), StatusCode::FORBIDDEN);
            let mut preview = change.clone();
            preview["client"] = json!("client");
            preview["model"] = json!("test");
            assert_eq!(send(&operators["viewer"].0, Method::POST, preview_path, preview.clone()).await.status(), StatusCode::FORBIDDEN);
            assert_eq!(send(&operators["editor"].0, Method::POST, preview_path, preview).await.status(), StatusCode::NOT_FOUND);
            assert_eq!(send(&operators["editor"].0, Method::PUT, config_path, upstream_change).await.status(), StatusCode::FORBIDDEN);
            assert_eq!(send(&operators["editor"].0, Method::PUT, config_path, change).await.status(), StatusCode::OK);

            let request_id = Uuid::new_v4().to_string();
            let body_path = format!("/v1/admin/logs/{request_id}/bodies/client_response");
            assert_eq!(send(&operators["viewer"].0, Method::HEAD, &body_path, Value::Null).await.status(), StatusCode::FORBIDDEN);
            assert_eq!(send(&operators["archive"].0, Method::GET, &body_path, Value::Null).await.status(), StatusCode::NOT_FOUND);
            let credential = json!({"name": "test", "kind": "client"});
            assert_eq!(send(&operators["archive"].0, Method::POST, "/v1/admin/credentials", credential.clone()).await.status(), StatusCode::FORBIDDEN);
            assert_eq!(send(&operators["credentials"].0, Method::POST, "/v1/admin/credentials", credential).await.status(), StatusCode::BAD_REQUEST);

            let (key, id) = &operators["viewer"];
            assert_eq!(send(owner, Method::DELETE, &format!("/v1/admin/operators/{id}"), Value::Null).await.status(), StatusCode::NO_CONTENT);
            assert_eq!(send(key, Method::GET, config_path, Value::Null).await.status(), StatusCode::UNAUTHORIZED);

            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let audit = store.audit().await.unwrap();
                    assert!(audit.iter().any(|event| event["actor"] == "editor" && event["action"] == "config.publish"
                        && event["subject"] == "r2" && event["status"] == 200));
                    assert!(audit.iter().any(|event| event["actor"] == "credentials" && event["action"] == "credential.create"
                        && event["status"] == 400));
                    assert!(audit.iter().any(|event| event["action"] == "operator.revoke" && event["subject"] == id.as_str()));
                    if audit.iter().any(|event| event["actor"] == "archive" && event["action"] == "archive.body"
                        && event["subject"] == request_id && event["status"] == 404) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await.unwrap();
        }).await;
    }
}
