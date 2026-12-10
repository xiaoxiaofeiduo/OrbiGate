use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    env,
    error::Error,
    fs,
    net::SocketAddr,
    num::{NonZeroU16, NonZeroU32, NonZeroU64, NonZeroUsize},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use orbigate::{
    AccessControl, AllowedSourceNetworks, ArchiveConfig, ClientAccess, ClientLimits,
    ClientSuspension, ClusterTrafficStore, GenerationMode, ModelPrice, ModelRequestLimits,
    ModelTrafficPolicy, Protocol, QuotaAggregation, QuotaMode, QuotaRule, QuotaUsage,
    ResiliencePolicy, TenantAccess, TenantRequestLimits, TrustedProxies, Upstream,
    UpstreamInstance, UpstreamPool,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tracing_subscriber::EnvFilter;
use url::Url;

use crate::credentials::Kind;

#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Config {
    pub(crate) server: ServerConfig,
    logging: LoggingConfig,
    upstream: Option<UpstreamConfig>,
    upstreams: Vec<UpstreamConfig>,
    suspended_models: Vec<String>,
    session_affinity_models: Vec<String>,
    model_traffic_limits: BTreeMap<String, ClientLimits>,
    model_request_limits: BTreeMap<String, ModelRequestLimits>,
    access: AccessConfig,
    pub(crate) observability: ObservabilityConfig,
    resilience: ResilienceConfig,
    pub(crate) management: Option<ManagementConfig>,
}

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ManagementConfig {
    pub(crate) listen: SocketAddr,
    pub(crate) database_url_env: String,
    pub(crate) api_key_env: String,
    pub(crate) log_retention_days: Option<NonZeroU16>,
    pub(crate) body_retention_days: Option<NonZeroU16>,
    pub(crate) config_sync_interval_secs: NonZeroU16,
    pub(crate) require_current_revision: bool,
    upstream_key_envs: Vec<String>,
    client_key_envs: Vec<String>,
}

impl Default for ManagementConfig {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from(([127, 0, 0, 1], 9091)),
            database_url_env: "ORBIGATE_DATABASE_URL".into(),
            api_key_env: "ORBIGATE_ADMIN_API_KEY".into(),
            log_retention_days: None,
            body_retention_days: None,
            config_sync_interval_secs: NonZeroU16::new(2).unwrap(),
            require_current_revision: false,
            upstream_key_envs: Vec::new(),
            client_key_envs: Vec::new(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct CredentialScope {
    upstream: HashSet<String>,
    clients: HashSet<String>,
    admin_digest: [u8; 32],
    pub(crate) managed: BTreeMap<String, (Kind, String)>,
}

impl ManagementConfig {
    pub(crate) fn credential_scope(
        &self,
        bootstrap: &RoutingConfig,
        admin_key: &str,
    ) -> Result<CredentialScope, String> {
        let mut upstream: HashSet<_> = self.upstream_key_envs.iter().cloned().collect();
        upstream.extend(
            bootstrap
                .upstreams
                .iter()
                .filter_map(|source| source.api_key_env.clone()),
        );
        if let Some(source) = &bootstrap.upstream {
            upstream.insert(
                source
                    .api_key_env
                    .clone()
                    .unwrap_or_else(|| "ORBIGATE_UPSTREAM_API_KEY".into()),
            );
        }
        let mut clients: HashSet<_> = self.client_key_envs.iter().cloned().collect();
        clients.extend(
            bootstrap
                .access
                .clients
                .iter()
                .flat_map(|client| {
                    client
                        .api_key_env
                        .iter()
                        .chain(&client.rotation_api_key_env)
                })
                .cloned(),
        );
        if self.database_url_env == self.api_key_env
            || upstream.union(&clients).any(|name| {
                name == &self.database_url_env
                    || name == &self.api_key_env
                    || name == "ORBIGATE_CREDENTIAL_KEY"
            })
            || !upstream.is_disjoint(&clients)
        {
            return Err("management, PostgreSQL, upstream, and gateway clients require separate credential references".into());
        }
        Ok(CredentialScope {
            upstream,
            clients,
            admin_digest: Sha256::digest(admin_key.as_bytes()).into(),
            managed: BTreeMap::new(),
        })
    }
}

impl CredentialScope {
    pub(crate) fn environment(&self, kind: Kind) -> Vec<serde_json::Value> {
        let mut names: Vec<_> = match kind {
            Kind::Upstream => &self.upstream,
            Kind::Client => &self.clients,
        }
        .iter()
        .collect();
        names.sort();
        names.into_iter().map(|name| serde_json::json!({
            "name": name, "configured": std::env::var(name).is_ok_and(|value| !value.is_empty()),
        })).collect()
    }

    fn managed_key(&self, id: &str, kind: Kind) -> Result<String, String> {
        self.managed
            .get(id)
            .filter(|(role, _)| *role == kind)
            .map(|(_, value)| value.clone())
            .ok_or_else(|| format!("credential {id} is unavailable for {}", kind.as_str()))
    }

    fn check(&self, name: &str, upstream: bool) -> Result<(), String> {
        let allowed = if upstream {
            &self.upstream
        } else {
            &self.clients
        };
        if !allowed.contains(name) {
            return Err(format!(
                "credential reference {name} is outside the management credential scope"
            ));
        }
        Ok(())
    }

    pub(crate) fn check_value(&self, value: &str) -> Result<(), String> {
        if self.admin_digest == <[u8; 32]>::from(Sha256::digest(value.as_bytes())) {
            return Err(
                "gateway and upstream credentials must be separate from the management key".into(),
            );
        }
        Ok(())
    }
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RoutingConfig {
    upstream: Option<UpstreamConfig>,
    upstreams: Vec<UpstreamConfig>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    suspended_models: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    session_affinity_models: Vec<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    model_traffic_limits: BTreeMap<String, ClientLimits>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    model_request_limits: BTreeMap<String, ModelRequestLimits>,
    access: AccessConfig,
    resilience: ResilienceConfig,
}

impl RoutingConfig {
    pub(crate) fn same_upstream_policy(&self, other: &Self) -> bool {
        self.upstream == other.upstream
            && self.upstreams == other.upstreams
            && self.suspended_models == other.suspended_models
            && self.session_affinity_models == other.session_affinity_models
            && self.model_traffic_limits == other.model_traffic_limits
            && self.model_request_limits == other.model_request_limits
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
struct ResilienceConfig {
    max_attempts: NonZeroUsize,
    consecutive_failures: Option<NonZeroU32>,
    cooldown_secs: NonZeroU64,
}

impl Default for ResilienceConfig {
    fn default() -> Self {
        Self {
            max_attempts: NonZeroUsize::MIN,
            consecutive_failures: None,
            cooldown_secs: NonZeroU64::new(30).unwrap(),
        }
    }
}

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ObservabilityConfig {
    pub(crate) metrics_listen: Option<SocketAddr>,
    archive_dir: Option<PathBuf>,
    archive_retention_days: NonZeroU64,
    archive_max_bytes: NonZeroU64,
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            metrics_listen: None,
            archive_dir: None,
            archive_retention_days: NonZeroU64::new(7).unwrap(),
            archive_max_bytes: NonZeroU64::new(1024 * 1024 * 1024).unwrap(),
        }
    }
}

impl ObservabilityConfig {
    pub(crate) fn archive(&self) -> Result<Option<ArchiveConfig>, Box<dyn Error>> {
        let Some(directory) = &self.archive_dir else {
            return Ok(None);
        };
        if directory.as_os_str().is_empty() {
            return Err("observability.archive_dir must not be empty".into());
        }
        let seconds = self
            .archive_retention_days
            .get()
            .checked_mul(86_400)
            .ok_or("observability.archive_retention_days is too large")?;
        Ok(Some(ArchiveConfig {
            directory: directory.clone(),
            retention: Duration::from_secs(seconds),
            max_bytes: self.archive_max_bytes.get(),
        }))
    }
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct AccessConfig {
    clients: Vec<ClientConfig>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    tenants: BTreeMap<String, TenantConfig>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    model_prices: BTreeMap<String, ModelPrice>,
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
struct TenantConfig {
    quotas: Vec<QuotaRule>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    allowed_source_cidrs: Vec<String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    archive_metadata_only: bool,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    model_prices: BTreeMap<String, ModelPrice>,
    #[serde(skip_serializing_if = "ClientLimits::is_empty")]
    traffic_limits: ClientLimits,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    model_traffic_limits: BTreeMap<String, ClientLimits>,
    #[serde(skip_serializing_if = "TenantRequestLimits::is_empty")]
    request_limits: TenantRequestLimits,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    suspended: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    suspended_models: Vec<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    model_protocols: BTreeMap<String, Vec<Protocol>>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    model_generation_modes: BTreeMap<String, GenerationMode>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    model_upstreams: BTreeMap<String, Vec<String>>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    model_upstream_priorities: BTreeMap<String, BTreeMap<String, u16>>,
}

#[derive(Clone, Copy, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum TrafficScope {
    #[default]
    Node,
    Cluster,
}

impl TrafficScope {
    fn is_node(&self) -> bool {
        matches!(self, Self::Node)
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ClientConfig {
    name: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    archive_metadata_only: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    suspended: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    suspended_models: Vec<String>,
    api_key_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    credential_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rotation_api_key_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rotation_credential_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    primary_key_expires_at: Option<NonZeroU64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rotation_key_expires_at: Option<NonZeroU64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    allowed_source_cidrs: Vec<String>,
    models: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tenant: Option<String>,
    requests_per_second: Option<NonZeroU32>,
    max_concurrent_requests: Option<NonZeroUsize>,
    #[serde(default, skip_serializing_if = "TrafficScope::is_node")]
    traffic_scope: TrafficScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_request_body_bytes: Option<NonZeroUsize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_request_upload_secs: Option<NonZeroU32>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_request_body_limits: BTreeMap<String, NonZeroUsize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_output_tokens: Option<NonZeroU64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_output_limits: BTreeMap<String, NonZeroU64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_upstream_attempts: Option<NonZeroUsize>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_upstream_attempt_limits: BTreeMap<String, NonZeroUsize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_json_duration_secs: Option<NonZeroU32>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_json_duration_limits: BTreeMap<String, NonZeroU32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_json_response_bytes: Option<NonZeroU32>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_json_response_limits: BTreeMap<String, NonZeroU32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_stream_duration_secs: Option<NonZeroU32>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_stream_duration_limits: BTreeMap<String, NonZeroU32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_stream_first_output_secs: Option<NonZeroU32>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_stream_first_output_limits: BTreeMap<String, NonZeroU32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_stream_output_idle_secs: Option<NonZeroU32>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_stream_output_idle_limits: BTreeMap<String, NonZeroU32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_stream_response_bytes: Option<NonZeroU32>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_stream_response_limits: BTreeMap<String, NonZeroU32>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_traffic: BTreeMap<String, ModelTrafficPolicy>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_generation_modes: BTreeMap<String, GenerationMode>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_upstreams: BTreeMap<String, Vec<String>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_upstream_priorities: BTreeMap<String, BTreeMap<String, u16>>,
}

impl ClientConfig {
    fn load_key(
        &self,
        api_key_env: Option<&str>,
        credential_id: Option<&str>,
        scope: Option<&CredentialScope>,
        upstream_keys: &[String],
    ) -> Result<(String, String), Box<dyn Error>> {
        let (key, reference) = match (api_key_env, credential_id) {
            (Some(env), None) => {
                if let Some(scope) = scope {
                    scope.check(env, false)?;
                }
                let key = optional_env(env)?
                    .ok_or_else(|| format!("{env} must be set for gateway client {}", self.name))?;
                (key, format!("env:{env}"))
            }
            (None, Some(id)) => (
                scope
                    .ok_or("managed credentials require PostgreSQL management")?
                    .managed_key(id, Kind::Client)?,
                format!("stored:{id}"),
            ),
            _ => {
                return Err(format!(
                    "gateway client {} needs exactly one credential reference per key",
                    self.name
                )
                .into())
            }
        };
        if let Some(scope) = scope {
            scope.check_value(&key)?;
        }
        if upstream_keys.contains(&key) {
            return Err(format!(
                "gateway client {} must use a separate key from the upstream",
                self.name
            )
            .into());
        }
        Ok((key, reference))
    }
}

impl AccessConfig {
    fn load(
        &self,
        upstream_keys: &[String],
        scope: Option<&CredentialScope>,
        pool: &UpstreamPool,
        model_request_limits: &BTreeMap<String, ModelRequestLimits>,
        quota_usage: Option<Arc<dyn QuotaUsage>>,
        cluster_traffic: Option<Arc<dyn ClusterTrafficStore>>,
    ) -> Result<AccessControl, Box<dyn Error>> {
        let prices = Arc::new(self.model_prices.clone());
        let tenants = self.load_tenants(pool, quota_usage.clone(), &prices)?;
        let tenant_sources: BTreeMap<_, _> = self
            .tenants
            .iter()
            .filter(|(_, tenant)| !tenant.allowed_source_cidrs.is_empty())
            .map(|(name, tenant)| {
                let sources = AllowedSourceNetworks::new(&tenant.allowed_source_cidrs)
                    .map_err(|error| format!("tenant {name:?} allowed_source_cidrs: {error}"))?;
                Ok::<_, String>((name.as_str(), sources))
            })
            .collect::<Result<_, _>>()?;
        let mut clients = Vec::with_capacity(self.clients.len());
        for client in &self.clients {
            let (key, primary_ref) = client.load_key(
                client.api_key_env.as_deref(),
                client.credential_id.as_deref(),
                scope,
                upstream_keys,
            )?;
            let mut access = ClientAccess::new(client.name.clone(), &key, client.models.clone())?
                .with_limits(ClientLimits {
                    requests_per_second: client.requests_per_second,
                    max_concurrent_requests: client.max_concurrent_requests,
                })?
                .with_request_limits(
                    client.max_request_body_bytes,
                    client.max_output_tokens,
                    client.model_output_limits.clone(),
                )
                .map(|access| access.with_request_upload_limit(client.max_request_upload_secs))
                .and_then(|access| {
                    access.with_model_request_body_limits(client.model_request_body_limits.clone())
                })
                .and_then(|access| {
                    access.with_json_duration_limits(
                        client.max_json_duration_secs,
                        client.model_json_duration_limits.clone(),
                    )
                })
                .and_then(|access| {
                    access.with_json_response_limits(
                        client.max_json_response_bytes,
                        client.model_json_response_limits.clone(),
                    )
                })
                .and_then(|access| {
                    access.with_stream_duration_limits(
                        client.max_stream_duration_secs,
                        client.model_stream_duration_limits.clone(),
                    )
                })
                .and_then(|access| {
                    access.with_stream_first_output_limits(
                        client.max_stream_first_output_secs,
                        client.model_stream_first_output_limits.clone(),
                    )
                })
                .and_then(|access| access.with_model_traffic(client.model_traffic.clone()))
                .and_then(|access| {
                    access.with_stream_output_idle_limits(
                        client.max_stream_output_idle_secs,
                        client.model_stream_output_idle_limits.clone(),
                    )
                })
                .and_then(|access| {
                    access.with_stream_response_limits(
                        client.max_stream_response_bytes,
                        client.model_stream_response_limits.clone(),
                    )
                })
                .and_then(|access| access.with_client_suspended_models(&client.suspended_models))
                .and_then(|access| {
                    access.with_model_generation_modes(&client.model_generation_modes)
                })
                .and_then(|access| access.with_allowed_source_cidrs(&client.allowed_source_cidrs))
                .and_then(|access| {
                    access.with_upstream_attempt_limits(
                        client.max_upstream_attempts,
                        &client.model_upstream_attempt_limits,
                    )
                })
                .map_err(|error| format!("gateway client {}: {error}", client.name))?;
            let rotation_ref = if client.rotation_api_key_env.is_some()
                || client.rotation_credential_id.is_some()
            {
                let (rotation, reference) = client.load_key(
                    client.rotation_api_key_env.as_deref(),
                    client.rotation_credential_id.as_deref(),
                    scope,
                    upstream_keys,
                )?;
                access = access.with_rotation_key(&rotation)?;
                Some(reference)
            } else {
                None
            };
            access = access
                .with_credential_expirations(
                    client.primary_key_expires_at,
                    client.rotation_key_expires_at,
                )
                .map_err(|error| format!("gateway client {}: {error}", client.name))?
                .with_credential_refs(primary_ref, rotation_ref);
            access = access.with_model_prices(prices.clone());
            if let Some(usage) = &quota_usage {
                access = access.with_quota_usage(usage.clone());
            }
            if matches!(client.traffic_scope, TrafficScope::Cluster) {
                access = access.with_cluster_traffic(
                    cluster_traffic
                        .clone()
                        .ok_or("cluster traffic limits require PostgreSQL management")?,
                );
            }
            let mut upstreams = client.model_upstreams.clone();
            let mut suspension = client.suspended.then_some(ClientSuspension::Client);
            let mut archive_metadata_only = client.archive_metadata_only;
            if let Some(tenant_name) = &client.tenant {
                let tenant = tenants.get(tenant_name).ok_or_else(|| {
                    format!(
                        "gateway client {} references an unknown tenant",
                        client.name
                    )
                })?;
                let tenant_config = &self.tenants[tenant_name];
                archive_metadata_only |= tenant_config.archive_metadata_only;
                if tenant_config.suspended {
                    suspension = Some(ClientSuspension::Tenant);
                }
                for model in &client.models {
                    if let Some(allowed) = tenant_config.model_upstreams.get(model) {
                        let names = upstreams
                            .entry(model.clone())
                            .or_insert_with(|| allowed.clone());
                        if names.iter().any(|name| !allowed.contains(name)) {
                            return Err(format!("gateway client {} requests an upstream outside tenant {tenant_name:?}'s policy for model {model:?}", client.name).into());
                        }
                    }
                }
                access = access
                    .with_tenant_model_protocols(&tenant_config.model_protocols, pool)
                    .and_then(|access| {
                        access.with_tenant_generation_modes(&tenant_config.model_generation_modes)
                    })
                    .map_err(|error| format!("gateway client {}: {error}", client.name))?
                    .with_tenant_request_limits(&tenant_config.request_limits)
                    .with_tenant_suspended_models(&tenant_config.suspended_models)
                    .with_tenant_upstream_priorities(&tenant_config.model_upstream_priorities)
                    .with_tenant(tenant.clone())
                    .with_tenant_source_networks(
                        tenant_sources
                            .get(tenant_name.as_str())
                            .cloned()
                            .unwrap_or_default(),
                    )
                    .with_tenant_traffic_limits(tenant_config.traffic_limits.clone());
            }
            clients.push(
                access
                    .with_suspension(suspension)
                    .with_archive_metadata_only(archive_metadata_only)
                    .with_model_request_limits(model_request_limits)
                    .with_model_upstreams(upstreams)
                    .and_then(|access| {
                        access.with_client_upstream_priorities(
                            &client.model_upstream_priorities,
                            pool,
                        )
                    })
                    .map_err(|error| format!("gateway client {}: {error}", client.name))?,
            );
        }
        let access = AccessControl::new(clients)?;
        access.validate_upstream_policies(pool)?;
        Ok(access)
    }

    fn load_tenants(
        &self,
        pool: &UpstreamPool,
        quota_usage: Option<Arc<dyn QuotaUsage>>,
        prices: &Arc<BTreeMap<String, ModelPrice>>,
    ) -> Result<BTreeMap<String, Arc<TenantAccess>>, Box<dyn Error>> {
        let models: HashSet<_> = pool.models().collect();
        for (model, price) in prices.iter() {
            if !models.contains(model.as_str()) || !valid_currency(&price.currency) {
                return Err(format!("invalid model or currency in pricing for {model}").into());
            }
        }
        let mut tenants = BTreeMap::new();
        for (name, config) in &self.tenants {
            let usage = quota_usage
                .as_ref()
                .ok_or("tenant usage requires PostgreSQL management")?;
            if name.trim().is_empty() || name.trim() != name {
                return Err(
                    "tenant names must be nonempty with no leading or trailing whitespace".into(),
                );
            }
            config
                .request_limits
                .validate(pool)
                .map_err(|error| format!("tenant {name}: {error}"))?;
            let mut suspended_models = HashSet::new();
            for model in &config.suspended_models {
                if !models.contains(model.as_str()) || !suspended_models.insert(model) {
                    return Err(format!(
                        "tenant {name} suspended_models requires unique configured models, found {model:?}"
                    ).into());
                }
            }
            let mut tenant_prices = prices.clone();
            for (model, price) in &config.model_prices {
                if !models.contains(model.as_str()) || !valid_currency(&price.currency) {
                    return Err(format!(
                        "tenant {name} has an invalid model or currency in pricing for {model}"
                    )
                    .into());
                }
                Arc::make_mut(&mut tenant_prices).insert(model.clone(), price.clone());
            }
            config
                .traffic_limits
                .validate()
                .map_err(|error| format!("tenant {name}: {error}"))?;
            for (model, limits) in &config.model_traffic_limits {
                if !models.contains(model.as_str()) || limits.is_empty() {
                    return Err(format!("tenant {name} model_traffic_limits for {model:?} requires a configured model and at least one limit").into());
                }
                limits.validate().map_err(|error| {
                    format!("tenant {name} model_traffic_limits for {model:?}: {error}")
                })?;
            }
            if !config.traffic_limits.is_empty() || !config.model_traffic_limits.is_empty() {
                if let Some(member) = self.clients.iter().find(|client| {
                    client.tenant.as_ref() == Some(name) && client.traffic_scope.is_node()
                }) {
                    return Err(format!(
                        "tenant {name} traffic limits require gateway client {} to use cluster traffic scope",
                        member.name,
                    ).into());
                }
            }
            for (model, protocols) in &config.model_protocols {
                if protocols.is_empty()
                    || protocols.iter().collect::<HashSet<_>>().len() != protocols.len()
                {
                    return Err(format!(
                        "tenant {name} model_protocols for {model:?} must be nonempty and unique"
                    )
                    .into());
                }
                pool.validate_model_protocols(model, protocols)
                    .map_err(|error| format!("tenant {name}: {error}"))?;
            }
            for model in config.model_generation_modes.keys() {
                if !pool.models().any(|configured| configured == model) {
                    return Err(format!(
                        "tenant {name} model_generation_modes references unknown model {model:?}"
                    )
                    .into());
                }
            }
            for (model, upstreams) in &config.model_upstreams {
                let protocols = config
                    .model_protocols
                    .get(model)
                    .map(Vec::as_slice)
                    .unwrap_or(&Protocol::ALL);
                pool.validate_model_upstreams(model, upstreams, protocols)
                    .map_err(|error| format!("tenant {name}: {error}"))?;
            }
            for (model, priorities) in &config.model_upstream_priorities {
                let upstreams: Vec<_> = priorities.keys().cloned().collect();
                pool.validate_model_upstreams(model, &upstreams, &Protocol::ALL)
                    .map_err(|error| format!("tenant {name} model_upstream_priorities: {error}"))?;
                if let Some(allowed) = config.model_upstreams.get(model) {
                    if let Some(upstream) = upstreams
                        .iter()
                        .find(|upstream| !allowed.contains(upstream))
                    {
                        return Err(format!("tenant {name} cannot set priority for upstream {upstream:?} outside its allowed list for model {model:?}").into());
                    }
                }
            }
            let clients: BTreeMap<_, _> = self
                .clients
                .iter()
                .filter(|client| client.tenant.as_deref() == Some(name.as_str()))
                .map(|client| (client.name.as_str(), &client.models))
                .collect();
            for rule in &config.quotas {
                if rule.needs_reserve_input() != rule.reserve_input_tokens.is_some() {
                    return Err(format!("tenant {name} requires reserve_input_tokens only for reserve rules that budget input Tokens or cost").into());
                }
                if !rule.token_category.is_total() && rule.tokens.is_none() {
                    return Err(
                        format!("tenant {name} token_category requires a Token limit").into(),
                    );
                }
                if rule.tokens.is_none() && rule.cost_micros.is_none() && rule.requests.is_none() {
                    return Err(format!(
                        "tenant {name} quota needs requests, tokens, or cost_micros"
                    )
                    .into());
                }
                if matches!(rule.aggregation, QuotaAggregation::Each)
                    && rule.clients.is_empty()
                    && rule.models.is_empty()
                {
                    return Err(format!(
                        "tenant {name} each quota needs a clients or models scope"
                    )
                    .into());
                }
                if rule.cost_micros.is_some()
                    != rule.currency.as_deref().is_some_and(valid_currency)
                    || (rule.cost_micros.is_none() && rule.currency.is_some())
                {
                    return Err(
                        format!("tenant {name} cost quota needs a three-letter currency").into(),
                    );
                }
                if rule
                    .clients
                    .iter()
                    .any(|client| !clients.contains_key(client.as_str()))
                    || rule
                        .models
                        .iter()
                        .any(|model| !models.contains(model.as_str()))
                {
                    return Err(format!(
                        "tenant {name} quota references an unknown client or model"
                    )
                    .into());
                }
                if let Some(currency) = rule
                    .currency
                    .as_deref()
                    .filter(|_| !matches!(rule.mode, QuotaMode::Observe))
                {
                    for (client, allowed_models) in &clients {
                        for model in allowed_models.iter().filter(|model| {
                            models.contains(model.as_str()) && rule.applies(client, model)
                        }) {
                            if tenant_prices
                                .get(model)
                                .is_none_or(|price| price.currency != currency)
                            {
                                return Err(format!("tenant {name} enforced cost quota requires {currency} pricing for {model}").into());
                            }
                        }
                    }
                }
            }
            tenants.insert(
                name.clone(),
                Arc::new(TenantAccess {
                    name: name.clone(),
                    rules: config.quotas.clone(),
                    prices: tenant_prices,
                    usage: usage.clone(),
                }),
            );
        }
        Ok(tenants)
    }
}

fn valid_currency(currency: &str) -> bool {
    currency.len() == 3 && currency.bytes().all(|byte| byte.is_ascii_uppercase())
}

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ServerConfig {
    pub(crate) listen: SocketAddr,
    pub(crate) shutdown_timeout_secs: NonZeroU16,
    pub(crate) trusted_proxy_cidrs: Vec<String>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from(([127, 0, 0, 1], 8080)),
            shutdown_timeout_secs: NonZeroU16::new(30).unwrap(),
            trusted_proxy_cidrs: Vec::new(),
        }
    }
}

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct LoggingConfig {
    level: String,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NodeSettings {
    listen: SocketAddr,
    admin_listen: SocketAddr,
    metrics_listen: Option<SocketAddr>,
    log_level: String,
    shutdown_timeout_secs: NonZeroU16,
    archive_dir: Option<PathBuf>,
    archive_retention_days: NonZeroU64,
    archive_max_bytes: NonZeroU64,
    log_retention_days: Option<NonZeroU16>,
    body_retention_days: Option<NonZeroU16>,
    config_sync_interval_secs: NonZeroU16,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    require_current_revision: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    trusted_proxy_cidrs: Vec<String>,
}

impl NodeSettings {
    pub(crate) fn validate(&self) -> Result<(), Box<dyn Error>> {
        if [
            Some(self.listen),
            Some(self.admin_listen),
            self.metrics_listen,
        ]
        .into_iter()
        .flatten()
        .any(|addr| addr.port() == 0)
        {
            return Err("node listeners must use nonzero ports".into());
        }
        if self.listen == self.admin_listen
            || self
                .metrics_listen
                .is_some_and(|addr| addr == self.listen || addr == self.admin_listen)
        {
            return Err("node listeners must use distinct socket addresses".into());
        }
        EnvFilter::try_new(&self.log_level)
            .map_err(|error| format!("invalid logging.level: {error}"))?;
        TrustedProxies::new(&self.trusted_proxy_cidrs)
            .map_err(|error| format!("invalid server.trusted_proxy_cidrs: {error}"))?;
        self.observability().archive()?;
        Ok(())
    }

    fn observability(&self) -> ObservabilityConfig {
        ObservabilityConfig {
            metrics_listen: self.metrics_listen,
            archive_dir: self.archive_dir.clone(),
            archive_retention_days: self.archive_retention_days,
            archive_max_bytes: self.archive_max_bytes,
        }
    }
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: "orbigate=info,tower_http=info".into(),
        }
    }
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UpstreamConfig {
    name: Option<String>,
    base_url: Url,
    anthropic_base_url: Option<Url>,
    model: Option<String>,
    #[serde(default)]
    models: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_aliases: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    priority: Option<u16>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_priorities: BTreeMap<String, u16>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    provider_model_traffic_limits: BTreeMap<String, ClientLimits>,
    #[serde(skip_serializing_if = "Option::is_none")]
    requests_per_second: Option<NonZeroU32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_concurrent_requests: Option<NonZeroUsize>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    suspended: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    weight: Option<NonZeroU16>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    model_weights: BTreeMap<String, NonZeroU16>,
    protocols: Option<Vec<Protocol>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) token_count_protocols: Vec<Protocol>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    request_chat_stream_usage: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    messages_cache_warmup: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    recovery_probe_model: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    isolate_model_failures: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    fallback_on_rate_limit: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    retry_after_max_secs: Option<NonZeroU32>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    retry_after_by_model: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    forward_rate_limit_headers: bool,
    #[serde(default, skip_serializing_if = "TrafficScope::is_node")]
    traffic_scope: TrafficScope,
    timeout_secs: NonZeroU64,
    api_key_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) credential_id: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    without_credential: bool,
    #[serde(skip)]
    api_key: Option<String>,
}

impl UpstreamConfig {
    fn validate(&self) -> Result<(), Box<dyn Error>> {
        validate_base_url(&self.base_url, "upstream.base_url")?;
        if self.retry_after_by_model && self.retry_after_max_secs.is_none() {
            return Err("retry_after_by_model requires retry_after_max_secs".into());
        }
        if let Some(url) = &self.anthropic_base_url {
            validate_base_url(url, "upstream.anthropic_base_url")?;
        }
        let has_model = self.model.is_some();
        let has_models = !self.models.is_empty();
        if has_model == has_models {
            return Err("each upstream must configure exactly one of model or models".into());
        }
        if self
            .model
            .iter()
            .chain(&self.models)
            .any(|model| model.trim().is_empty())
        {
            return Err("upstream models must not be blank".into());
        }
        if self.protocols.as_ref().is_some_and(|protocols| {
            protocols.is_empty()
                || protocols.len() > Protocol::ALL.len()
                || protocols.iter().collect::<HashSet<_>>().len() != protocols.len()
        }) {
            return Err("upstream protocols must be nonempty and unique".into());
        }
        let protocols = self.protocols.as_deref().unwrap_or(&Protocol::ALL);
        if self
            .token_count_protocols
            .iter()
            .any(|protocol| !protocols.contains(protocol))
        {
            return Err("token_count_protocols must be enabled in upstream protocols".into());
        }
        if self.request_chat_stream_usage && !protocols.contains(&Protocol::ChatCompletions) {
            return Err("request_chat_stream_usage requires the chat_completions protocol".into());
        }
        if self.messages_cache_warmup && !protocols.contains(&Protocol::Messages) {
            return Err("messages_cache_warmup requires the messages protocol".into());
        }
        Ok(())
    }

    pub(crate) fn build(
        self,
        scope: Option<&CredentialScope>,
    ) -> Result<(UpstreamInstance, Option<String>), Box<dyn Error>> {
        self.validate()?;
        let name = self.name.unwrap_or_else(|| "default".into());
        if self.without_credential && (self.api_key_env.is_some() || self.credential_id.is_some()) {
            return Err("an upstream without credentials cannot also specify a credential".into());
        }
        let key = match (self.api_key_env, self.credential_id) {
            (Some(_), Some(_)) => {
                return Err("an upstream can reference only one credential".into())
            }
            (Some(env), None) => {
                if let Some(scope) = scope {
                    scope.check(&env, true)?;
                }
                let key = optional_env(&env)?
                    .ok_or_else(|| format!("{env} must be set for upstream {name}"))?;
                validate_key(&env, &key)?;
                Some(key)
            }
            (None, Some(id)) => Some(
                scope
                    .ok_or("managed credentials require PostgreSQL management")?
                    .managed_key(&id, Kind::Upstream)?,
            ),
            (None, None) => self.api_key,
        };
        if let (Some(scope), Some(key)) = (scope, key.as_deref()) {
            scope.check_value(key)?;
        }
        let models = match self.model {
            Some(model) => vec![model],
            None => self.models,
        };
        let protocols = self.protocols.unwrap_or_else(|| Protocol::ALL.to_vec());
        let timeout_secs = self.timeout_secs.get();
        let upstream = Upstream::with_models(
            self.base_url,
            self.anthropic_base_url,
            models,
            Duration::from_secs(timeout_secs),
            key.as_deref(),
        )?
        .with_model_aliases(self.model_aliases)?
        .with_provider_model_traffic_limits(self.provider_model_traffic_limits)?
        .with_weights(self.weight.unwrap_or(NonZeroU16::MIN), self.model_weights)?
        .with_token_counting(&self.token_count_protocols)?
        .with_chat_stream_usage(self.request_chat_stream_usage)
        .with_messages_cache_warmup(self.messages_cache_warmup)
        .with_suspension(self.suspended)
        .with_model_failure_isolation(self.isolate_model_failures)
        .with_rate_limit_fallback(self.fallback_on_rate_limit)
        .with_retry_after_limit(self.retry_after_max_secs)
        .with_model_retry_after(self.retry_after_by_model)
        .with_rate_limit_headers(self.forward_rate_limit_headers)
        .with_shared_concurrency(!self.traffic_scope.is_node())
        .with_requests_per_second(self.requests_per_second)
        .with_priority(self.priority.unwrap_or_default())
        .with_model_priorities(self.model_priorities)?;
        let upstream = match self.max_concurrent_requests {
            Some(limit) => upstream.with_max_concurrent_requests(limit),
            None => upstream,
        };
        let upstream = match self.recovery_probe_model {
            Some(model) => upstream.with_recovery_probe_model(model)?,
            None => upstream,
        };
        tracing::info!(upstream = %name, models = ?upstream.models(), ?protocols, timeout_secs, api_key_configured = key.is_some(), "Upstream configuration loaded");
        Ok((
            UpstreamInstance {
                name,
                upstream,
                protocols,
            },
            key,
        ))
    }
}

impl Config {
    pub(crate) fn node_settings(&self) -> Option<NodeSettings> {
        let management = self.management.as_ref()?;
        Some(NodeSettings {
            listen: self.server.listen,
            admin_listen: management.listen,
            metrics_listen: self.observability.metrics_listen,
            log_level: self.logging.level.clone(),
            shutdown_timeout_secs: self.server.shutdown_timeout_secs,
            archive_dir: self.observability.archive_dir.clone(),
            archive_retention_days: self.observability.archive_retention_days,
            archive_max_bytes: self.observability.archive_max_bytes,
            log_retention_days: management.log_retention_days,
            body_retention_days: management.body_retention_days,
            config_sync_interval_secs: management.config_sync_interval_secs,
            require_current_revision: management.require_current_revision,
            trusted_proxy_cidrs: self.server.trusted_proxy_cidrs.clone(),
        })
    }

    pub(crate) fn apply_node_settings(&mut self, settings: &NodeSettings) {
        if let Some(management) = self.management.as_mut() {
            self.server.listen = settings.listen;
            self.server.shutdown_timeout_secs = settings.shutdown_timeout_secs;
            self.server
                .trusted_proxy_cidrs
                .clone_from(&settings.trusted_proxy_cidrs);
            self.logging.level = settings.log_level.clone();
            self.observability = settings.observability();
            management.listen = settings.admin_listen;
            management.log_retention_days = settings.log_retention_days;
            management.body_retention_days = settings.body_retention_days;
            management.config_sync_interval_secs = settings.config_sync_interval_secs;
            management.require_current_revision = settings.require_current_revision;
        }
    }

    pub(crate) fn load() -> Result<Self, Box<dyn Error>> {
        let listen = optional_env("ORBIGATE_LISTEN")?;
        let api_key = optional_env("ORBIGATE_UPSTREAM_API_KEY")?;

        let Some(path) = env::var_os("ORBIGATE_CONFIG") else {
            return Self::parse("", listen.as_deref(), api_key);
        };

        let path = Path::new(&path);
        let input = fs::read_to_string(path).map_err(|error| {
            format!("cannot read ORBIGATE_CONFIG at {}: {error}", path.display())
        })?;
        Self::parse(&input, listen.as_deref(), api_key)
            .map_err(|error| format!("invalid configuration in {}: {error}", path.display()).into())
    }

    fn parse(
        input: &str,
        listen: Option<&str>,
        api_key: Option<String>,
    ) -> Result<Self, Box<dyn Error>> {
        let mut config: Self = toml::from_str(input).map_err(|mut error| {
            // Configuration source lines can contain credentials.
            error.set_input(None);
            error.to_string().trim_end().to_owned()
        })?;
        if let Some(listen) = listen {
            config.server.listen = listen
                .parse()
                .map_err(|_| "ORBIGATE_LISTEN must be an IP address and port")?;
        }

        validate_sources(config.upstream.as_ref(), &config.upstreams)?;
        if let Some(upstream) = &mut config.upstream {
            if upstream.api_key_env.is_none()
                && upstream.credential_id.is_none()
                && !upstream.without_credential
            {
                if let Some(key) = &api_key {
                    validate_key("ORBIGATE_UPSTREAM_API_KEY", key)?;
                }
                upstream.api_key = api_key;
            }
        }
        Ok(config)
    }

    pub(crate) fn take_routing(&mut self) -> RoutingConfig {
        RoutingConfig {
            upstream: self.upstream.take(),
            upstreams: std::mem::take(&mut self.upstreams),
            suspended_models: std::mem::take(&mut self.suspended_models),
            session_affinity_models: std::mem::take(&mut self.session_affinity_models),
            model_traffic_limits: std::mem::take(&mut self.model_traffic_limits),
            model_request_limits: std::mem::take(&mut self.model_request_limits),
            access: std::mem::take(&mut self.access),
            resilience: std::mem::take(&mut self.resilience),
        }
    }

    #[cfg(test)]
    pub(crate) fn take_routes(
        &mut self,
    ) -> Result<Option<(UpstreamPool, AccessControl)>, Box<dyn Error>> {
        self.take_routing().build(None, None, None)
    }

    pub(crate) fn log_filter(&self) -> Result<EnvFilter, Box<dyn Error>> {
        let configured = EnvFilter::try_new(&self.logging.level)
            .map_err(|error| format!("invalid logging.level: {error}"))?;
        Ok(EnvFilter::try_from_default_env().unwrap_or(configured))
    }
}

impl RoutingConfig {
    pub(crate) fn credential_ids(&self) -> Vec<String> {
        self.upstream
            .iter()
            .chain(&self.upstreams)
            .filter_map(|source| source.credential_id.as_ref())
            .chain(self.access.clients.iter().flat_map(|client| {
                client
                    .credential_id
                    .iter()
                    .chain(&client.rotation_credential_id)
            }))
            .cloned()
            .collect()
    }

    pub(crate) fn build(
        self,
        scope: Option<&CredentialScope>,
        quota_usage: Option<Arc<dyn QuotaUsage>>,
        cluster_traffic: Option<Arc<dyn ClusterTrafficStore>>,
    ) -> Result<Option<(UpstreamPool, AccessControl)>, Box<dyn Error>> {
        validate_sources(self.upstream.as_ref(), &self.upstreams)?;
        let sources = match self.upstream {
            Some(mut upstream)
                if scope.is_some()
                    && upstream.api_key_env.is_none()
                    && upstream.credential_id.is_none()
                    && !upstream.without_credential =>
            {
                if let Some(key) = optional_env("ORBIGATE_UPSTREAM_API_KEY")? {
                    if let Some(scope) = scope {
                        scope.check("ORBIGATE_UPSTREAM_API_KEY", true)?;
                    }
                    validate_key("ORBIGATE_UPSTREAM_API_KEY", &key)?;
                    upstream.api_key = Some(key);
                }
                vec![upstream]
            }
            Some(upstream) => vec![upstream],
            None => self.upstreams,
        };
        if sources.is_empty() {
            if !self.suspended_models.is_empty() {
                return Err("suspended_models requires configured upstream models".into());
            }
            if !self.model_traffic_limits.is_empty() {
                return Err("model_traffic_limits requires configured upstream models".into());
            }
            if !self.session_affinity_models.is_empty() {
                return Err("session_affinity_models requires configured upstream models".into());
            }
            if !self.model_request_limits.is_empty() {
                return Err("model_request_limits requires configured upstream models".into());
            }
            return Ok(None);
        }
        let mut instances = Vec::with_capacity(sources.len());
        let mut keys = Vec::new();
        for source in sources {
            if source.recovery_probe_model.is_some()
                && self.resilience.consecutive_failures.is_none()
            {
                return Err("recovery_probe_model requires resilience.consecutive_failures".into());
            }
            let (instance, key) = source.build(scope)?;
            instances.push(instance);
            keys.extend(key);
        }
        let pool = UpstreamPool::new_with_suspended_models(instances, self.suspended_models)?
            .with_session_affinity_models(self.session_affinity_models)?
            .with_cluster_traffic(cluster_traffic.clone())?
            .with_resilience(ResiliencePolicy {
                max_attempts: self.resilience.max_attempts,
                consecutive_failures: self.resilience.consecutive_failures,
                cooldown: Duration::from_secs(self.resilience.cooldown_secs.get()),
            });
        if !self.model_traffic_limits.is_empty() && cluster_traffic.is_none() {
            return Err("public model traffic limits require PostgreSQL management".into());
        }
        for (model, limits) in &self.model_traffic_limits {
            if limits.is_empty() || !pool.models().any(|configured| configured == model) {
                return Err(format!("model_traffic_limits for {model:?} requires a configured model and at least one limit").into());
            }
            limits
                .validate()
                .map_err(|error| format!("model_traffic_limits for {model:?}: {error}"))?;
            if let Some(client) = self
                .access
                .clients
                .iter()
                .find(|client| client.traffic_scope.is_node() && client.models.contains(model))
            {
                return Err(format!("public model traffic limits for {model:?} require gateway client {} to use cluster traffic scope", client.name).into());
            }
        }
        for (model, limits) in &self.model_request_limits {
            if !pool.models().any(|configured| configured == model) {
                return Err(
                    format!("model_request_limits references unknown model {model:?}").into(),
                );
            }
            limits
                .validate()
                .map_err(|error| format!("model_request_limits for {model:?}: {error}"))?;
        }
        let access = self.access.load(
            &keys,
            scope,
            &pool,
            &self.model_request_limits,
            quota_usage,
            cluster_traffic,
        )?;
        Ok(Some((pool, access)))
    }

    pub(crate) fn tenant_rules(
        &self,
        tenant: &str,
        client: &str,
        model: &str,
    ) -> Option<&[QuotaRule]> {
        self.access.clients.iter().find(|entry| {
            entry.name == client
                && entry.tenant.as_deref() == Some(tenant)
                && entry.models.iter().any(|allowed| allowed == model)
        })?;
        self.quotas_for_tenant(tenant)
    }

    pub(crate) fn quotas_for_tenant(&self, tenant: &str) -> Option<&[QuotaRule]> {
        Some(&self.access.tenants.get(tenant)?.quotas)
    }

    pub(crate) fn tenant_model_traffic_limits(
        &self,
        tenant: &str,
        model: &str,
    ) -> Option<&ClientLimits> {
        self.access
            .tenants
            .get(tenant)?
            .model_traffic_limits
            .get(model)
    }

    pub(crate) fn model_traffic_limits(&self, model: &str) -> Option<&ClientLimits> {
        self.model_traffic_limits.get(model)
    }

    pub(crate) fn tenant_quota_grants(&self, tenant: &str) -> BTreeMap<&String, BTreeSet<&String>> {
        let configured: HashSet<&str> = self
            .upstream
            .iter()
            .chain(&self.upstreams)
            .flat_map(|upstream| upstream.model.iter().chain(&upstream.models))
            .map(String::as_str)
            .collect();
        self.access
            .clients
            .iter()
            .filter(|client| client.tenant.as_deref() == Some(tenant))
            .map(|client| {
                let models = client
                    .models
                    .iter()
                    .filter(|model| configured.contains(model.as_str()));
                (&client.name, models.collect())
            })
            .collect()
    }
}

fn validate_sources(
    upstream: Option<&UpstreamConfig>,
    upstreams: &[UpstreamConfig],
) -> Result<(), Box<dyn Error>> {
    if let Some(upstream) = upstream {
        if !upstreams.is_empty() {
            return Err(
                "choose one upstream configuration format ([upstream] or [[upstreams]])".into(),
            );
        }
        upstream.validate()?;
    }
    for upstream in upstreams {
        if upstream
            .name
            .as_deref()
            .is_none_or(|name| name.trim().is_empty())
        {
            return Err("each [[upstreams]] entry needs a nonempty name".into());
        }
        upstream.validate()?;
    }
    Ok(())
}

fn validate_key(env: &str, value: &str) -> Result<(), Box<dyn Error>> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(
            format!("{env} must be nonempty and contain only visible ASCII characters").into(),
        );
    }
    Ok(())
}

fn validate_base_url(url: &Url, name: &str) -> Result<(), Box<dyn Error>> {
    if !matches!(url.scheme(), "http" | "https")
        || !url.has_host()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(format!(
            "{name} must be an HTTP(S) URL without credentials, a query, or a fragment"
        )
        .into());
    }
    Ok(())
}

pub(crate) fn required_env(name: &str) -> Result<String, Box<dyn Error>> {
    optional_env(name)?
        .filter(|value| !value.is_empty())
        .ok_or_else(|| format!("{name} must be set").into())
}

fn optional_env(name: &str) -> Result<Option<String>, Box<dyn Error>> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(format!("{name} must be valid UTF-8").into()),
    }
}

#[cfg(test)]
mod tests {
    use super::{Config, ManagementConfig, RoutingConfig};
    use orbigate::Protocol;

    const EXAMPLE: &str = include_str!("../config/example.toml");
    const NAMED_UPSTREAM: &str = "\n[[upstreams]]\nname = 'first'\nbase_url = 'http://127.0.0.1:8001/v1'\nmodels = ['shared', 'first-only']\nprotocols = ['chat_completions']\ntimeout_secs = 30\n";

    #[test]
    fn persistent_configuration_excludes_legacy_key_material() {
        let mut config = Config::parse(EXAMPLE, None, Some("private-test-value".into())).unwrap();
        let serialized = serde_json::to_string(&config.take_routing()).unwrap();
        assert!(!serialized.contains("private-test-value"));
        assert!(!serialized.contains("\"api_key\":"));
        let restored: RoutingConfig = serde_json::from_str(&serialized).unwrap();
        assert!(restored.upstream.unwrap().api_key.is_none());
    }

    #[test]
    fn management_limits_configuration_to_separate_bootstrap_credential_scopes() {
        let mut config = Config::parse(EXAMPLE, None, None).unwrap();
        let routing = config.take_routing();
        let settings = ManagementConfig::default();
        let scope = settings
            .credential_scope(&routing, "management-key")
            .unwrap();
        assert!(scope.check("ORBIGATE_GATEWAY_API_KEY", false).is_ok());
        assert!(scope.check("ORBIGATE_GATEWAY_API_KEY", true).is_err());
        assert!(scope.check("ORBIGATE_DATABASE_URL", true).is_err());
        assert!(scope.check("ORBIGATE_ADMIN_API_KEY", false).is_err());
        assert!(scope.check_value("management-key").is_err());
        let settings = ManagementConfig {
            upstream_key_envs: vec!["ORBIGATE_DATABASE_URL".into()],
            ..settings
        };
        assert!(settings
            .credential_scope(&routing, "management-key")
            .is_err());
    }

    #[test]
    fn empty_config_uses_existing_defaults() {
        let config = Config::parse("", None, None).unwrap();
        assert_eq!(config.server.listen.to_string(), "127.0.0.1:8080");
        assert!(config.upstream.is_none());
    }

    #[test]
    fn example_config_loads_with_environment_overrides() {
        let file = EXAMPLE.replace("127.0.0.1:8080", "127.0.0.1:9000");
        let from_file = Config::parse(&file, None, None).unwrap();
        assert_eq!(from_file.server.listen.to_string(), "127.0.0.1:9000");
        assert!(from_file.upstream.unwrap().api_key.is_none());

        let config = Config::parse(&file, Some("[::1]:8081"), Some("test-key".into())).unwrap();
        assert_eq!(config.server.listen.to_string(), "[::1]:8081");
        let upstream = config.upstream.unwrap();
        assert_eq!(upstream.base_url.as_str(), "https://api.deepseek.com/");
        assert_eq!(
            upstream.anthropic_base_url.unwrap().as_str(),
            "https://api.deepseek.com/anthropic/v1"
        );
        assert_eq!(upstream.model.as_deref(), Some("deepseek-flash"));
        assert_eq!(upstream.timeout_secs.get(), 30);
        assert_eq!(upstream.api_key.as_deref(), Some("test-key"));
    }

    #[test]
    fn named_upstreams_load_multiple_models_and_explicit_protocols() {
        let second = NAMED_UPSTREAM
            .replace("first", "second")
            .replace("8001", "8002");
        let config = Config::parse(
            &format!("{NAMED_UPSTREAM}{second}"),
            None,
            Some("legacy-key".into()),
        )
        .unwrap();
        assert_eq!(config.upstreams.len(), 2);
        assert_eq!(config.upstreams[0].models, ["shared", "first-only"]);
        assert_eq!(
            config.upstreams[0].protocols.as_deref(),
            Some([Protocol::ChatCompletions].as_slice())
        );
        assert!(config
            .upstreams
            .iter()
            .all(|upstream| upstream.api_key.is_none()));
    }

    #[test]
    fn upstream_aliases_round_trip_and_require_a_public_model() {
        let valid = format!(
            "{NAMED_UPSTREAM}priority = 10\nmodel_aliases = {{ shared = 'provider-model' }}\n"
        );
        let mut config = Config::parse(&valid, None, None).unwrap();
        let routing = serde_json::to_value(config.take_routing()).unwrap();
        assert_eq!(routing["upstreams"][0]["priority"], 10);
        assert_eq!(
            routing["upstreams"][0]["model_aliases"]["shared"],
            "provider-model"
        );
        let restored: RoutingConfig = serde_json::from_value(routing).unwrap();
        let (instance, _) = restored
            .upstreams
            .into_iter()
            .next()
            .unwrap()
            .build(None)
            .unwrap();
        assert_eq!(instance.upstream.models(), ["shared", "first-only"]);

        for mapping in ["unknown = 'provider-model'", "shared = '  '"] {
            let invalid = format!("{NAMED_UPSTREAM}model_aliases = {{ {mapping} }}\n");
            let mut config = Config::parse(&invalid, None, None).unwrap();
            assert!(config
                .take_routes()
                .err()
                .unwrap()
                .to_string()
                .contains("model alias"));
        }
    }

    #[test]
    fn upstream_model_priorities_round_trip_and_require_advertised_models() {
        let valid = format!("{NAMED_UPSTREAM}priority = 10\nmodel_priorities = {{ shared = 0 }}\n");
        let mut config = Config::parse(&valid, None, None).unwrap();
        let routing = serde_json::to_value(config.take_routing()).unwrap();
        assert_eq!(routing["upstreams"][0]["model_priorities"]["shared"], 0);
        let restored: RoutingConfig = serde_json::from_value(routing).unwrap();
        let upstream = restored.upstreams.into_iter().next().unwrap();
        assert_eq!(upstream.model_priorities["shared"], 0);
        assert_eq!(upstream.priority, Some(10));
        upstream.build(None).unwrap();

        for priority in [-1, 65_536] {
            let outside_range =
                format!("{NAMED_UPSTREAM}model_priorities = {{ shared = {priority} }}\n");
            assert!(Config::parse(&outside_range, None, None).is_err());
        }
        let unknown = format!("{NAMED_UPSTREAM}model_priorities = {{ unknown = 0 }}\n");
        let mut config = Config::parse(&unknown, None, None).unwrap();
        assert!(config
            .take_routes()
            .err()
            .unwrap()
            .to_string()
            .contains("model_priorities"));
    }

    #[test]
    fn upstream_weights_round_trip_and_require_positive_values_and_advertised_models() {
        let input = format!("{NAMED_UPSTREAM}weight = 5\nmodel_weights = {{ shared = 2 }}\n");
        let mut config = Config::parse(&input, None, None).unwrap();
        let routing = serde_json::to_value(config.take_routing()).unwrap();
        assert_eq!(routing["upstreams"][0]["weight"], 5);
        assert_eq!(routing["upstreams"][0]["model_weights"]["shared"], 2);
        let restored: RoutingConfig = serde_json::from_value(routing).unwrap();
        let upstream = restored.upstreams.into_iter().next().unwrap();
        assert_eq!(upstream.weight.unwrap().get(), 5);
        assert_eq!(upstream.model_weights["shared"].get(), 2);
        upstream.build(None).unwrap();

        for invalid in [
            "weight = 0",
            "weight = 65536",
            "model_weights = { shared = 0 }",
        ] {
            assert!(Config::parse(&format!("{NAMED_UPSTREAM}{invalid}\n"), None, None).is_err());
        }
        let input = format!("{NAMED_UPSTREAM}model_weights = {{ unknown = 3 }}\n");
        let mut config = Config::parse(&input, None, None).unwrap();
        assert!(config
            .take_routes()
            .err()
            .unwrap()
            .to_string()
            .contains("model_weights"));
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_validates_cost_quotas_against_effective_tenant_prices() {
        crate::store::tests::with_test_schema(|url| async move {
            let input = format!(
                "{NAMED_UPSTREAM}
[[access.clients]]
name = 'service'
credential_id = 'client-key'
models = ['shared', 'first-only']
tenant = 'team'

[access.model_prices.shared]
currency = 'CNY'
input_micros_per_million = 1000000
output_micros_per_million = 2000000

[access.model_prices.first-only]
currency = 'CNY'
input_micros_per_million = 1000000
output_micros_per_million = 2000000

[access.tenants.other]

[access.tenants.team.model_prices.shared]
currency = 'USD'
input_micros_per_million = 4000000
cached_input_micros_per_million = 2000000
output_micros_per_million = 7000000

[[access.tenants.team.quotas]]
period = 'day'
mode = 'reserve'
models = ['shared']
cost_micros = 100
currency = 'USD'
reserve_input_tokens = 8
"
            );
            let routing = Config::parse(&input, None, None).unwrap().take_routing();
            let mut scope = ManagementConfig::default()
                .credential_scope(&routing, "owner-key")
                .unwrap();
            scope.managed.insert(
                "client-key".into(),
                (crate::credentials::Kind::Client, "client-value".into()),
            );
            let store =
                std::sync::Arc::new(crate::store::Store::connect(url.as_str()).await.unwrap());
            let build =
                |config: RoutingConfig| config.build(Some(&scope), Some(store.clone()), None);
            let (pool, _) = build(routing.clone()).unwrap().unwrap();
            let tenants = routing
                .access
                .load_tenants(
                    &pool,
                    Some(store.clone()),
                    &std::sync::Arc::new(routing.access.model_prices.clone()),
                )
                .unwrap();
            assert_eq!(tenants["team"].prices["shared"].currency, "USD");
            assert_eq!(tenants["team"].prices["first-only"].currency, "CNY");
            assert_eq!(tenants["other"].prices["shared"].currency, "CNY");

            let mut missing_override = routing.clone();
            missing_override
                .access
                .tenants
                .get_mut("team")
                .unwrap()
                .model_prices
                .clear();
            assert!(build(missing_override)
                .err()
                .unwrap()
                .to_string()
                .contains("enforced cost quota requires USD pricing for shared"));

            let mut invalid = routing;
            let prices = &mut invalid.access.tenants.get_mut("team").unwrap().model_prices;
            let price = prices.remove("shared").unwrap();
            prices.insert("unknown".into(), price);
            assert!(build(invalid)
                .err()
                .unwrap()
                .to_string()
                .contains("invalid model or currency in pricing for unknown"));
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "requires ORBIGATE_TEST_DATABASE_URL pointing to a PostgreSQL test database"]
    async fn postgres_validates_tenant_and_client_upstream_policies() {
        crate::store::tests::with_test_schema(|url| async move {
            let input = format!("{NAMED_UPSTREAM}[[upstreams]]\nname = 'other'\nbase_url = 'http://127.0.0.1:8002'\nmodel = 'shared'\ntimeout_secs = 5\n\
                [[access.clients]]\nname = 'service'\ncredential_id = 'client-key'\nmodels = ['shared']\ntenant = 'team'\n\
                [access.tenants.team.model_upstreams]\nshared = ['first']\n");
            let routing = Config::parse(&input, None, None).unwrap().take_routing();
            let mut scope = ManagementConfig::default().credential_scope(&routing, "owner-key").unwrap();
            scope.managed.insert("client-key".into(), (crate::credentials::Kind::Client, "client-value".into()));
            let store = std::sync::Arc::new(crate::store::Store::connect(url.as_str()).await.unwrap());
            let build = |config: RoutingConfig| config.build(Some(&scope), Some(store.clone()), None);
            assert!(build(routing.clone()).unwrap().is_some());

            let mut widened = routing.clone();
            widened.access.clients[0].model_upstreams.insert("shared".into(), vec!["other".into()]);
            assert!(build(widened).err().unwrap().to_string().contains("outside tenant"));

            let with_priority = |name: &str| {
                let mut candidate = routing.clone();
                candidate.access.tenants.get_mut("team").unwrap().model_upstream_priorities
                    .insert("shared".into(), [(name.into(), 0)].into());
                candidate
            };
            assert!(build(with_priority("first")).unwrap().is_some());
            assert!(build(with_priority("other")).err().unwrap().to_string().contains("outside its allowed list"));
            assert!(build(with_priority("missing")).err().unwrap().to_string().contains("does not serve model"));

            let with_client_priority = |model: &str, name: &str| {
                let mut candidate = routing.clone();
                candidate.access.clients[0].model_upstream_priorities
                    .insert(model.into(), [(name.into(), 0)].into());
                candidate
            };
            assert!(build(with_client_priority("shared", "first")).unwrap().is_some());
            assert!(build(with_client_priority("ungranted", "first")).err().unwrap().to_string().contains("outside the client's model access"));
            assert!(build(with_client_priority("shared", "missing")).err().unwrap().to_string().contains("does not serve model"));
            assert!(build(with_client_priority("shared", "other")).err().unwrap().to_string().contains("outside the client's allowed list"));
            let mut narrower = with_client_priority("shared", "first");
            narrower.access.tenants.get_mut("team").unwrap().model_upstreams.get_mut("shared").unwrap().push("other".into());
            narrower.access.clients[0].model_upstreams.insert("shared".into(), vec!["other".into()]);
            assert!(build(narrower).err().unwrap().to_string().contains("outside the client's allowed list"));

            let mut incompatible = routing.clone();
            incompatible.access.clients[0].model_traffic.entry("shared".into()).or_default()
                .protocols = Some(vec![Protocol::Responses]);
            assert!(build(incompatible).err().unwrap().to_string().contains("no permitted generation protocol"));

            let mut invalid = routing.clone();
            invalid.access.tenants.get_mut("team").unwrap().model_upstreams
                .insert("shared".into(), vec!["mistyped".into()]);
            assert!(build(invalid).err().unwrap().to_string().contains("does not serve model"));

            let with_protocols = |protocols| {
                let mut config = routing.clone();
                config.access.tenants.get_mut("team").unwrap().model_protocols
                    .insert("shared".into(), protocols);
                config
            };
            assert!(build(with_protocols(vec![Protocol::ChatCompletions])).unwrap().is_some());
            let outside_upstream = with_protocols(vec![Protocol::Responses]);
            assert!(build(outside_upstream).err().unwrap().to_string().contains("no permitted generation protocol"));
            for protocols in [vec![], vec![Protocol::Responses, Protocol::Responses]] {
                assert!(build(with_protocols(protocols)).err().unwrap().to_string().contains("nonempty and unique"));
            }
            let mut incompatible = with_protocols(vec![Protocol::ChatCompletions]);
            incompatible.access.clients[0].model_traffic.entry("shared".into()).or_default()
                .protocols = Some(vec![Protocol::Responses]);
            assert!(build(incompatible).err().unwrap().to_string().contains("conflicts with the client's allowed protocols"));
        }).await;
    }

    #[test]
    fn rejects_ambiguous_upstream_configs_and_duplicate_instance_names() {
        let mixed = format!("{EXAMPLE}{NAMED_UPSTREAM}");
        assert!(Config::parse(&mixed, None, None).is_err());
        let mixed_models = NAMED_UPSTREAM.replace("models =", "model = 'shared'\nmodels =");
        assert!(Config::parse(&mixed_models, None, None).is_err());
        let unknown_protocol = NAMED_UPSTREAM.replace("chat_completions", "streaming");
        assert!(Config::parse(&unknown_protocol, None, None).is_err());
        let mut duplicate = Config::parse(&NAMED_UPSTREAM.repeat(2), None, None).unwrap();
        let error = duplicate.take_routes().err().unwrap();
        assert!(error.to_string().contains("upstream instance names"));
    }

    #[test]
    fn invalid_file_values_are_rejected() {
        for input in [
            "[server",
            "[server]\nlisten = 'bad-address'",
            "[upstream]\nmodel = 'example'",
            "[serve]\nlisten = '127.0.0.1:8080'",
        ] {
            assert!(Config::parse(input, None, None).is_err(), "{input}");
        }

        for (original, invalid) in [
            ("https://api.deepseek.com\"", "ftp://localhost/v1\""),
            (
                "https://api.deepseek.com\"",
                "http://user:pass@localhost/v1\"",
            ),
            (
                "https://api.deepseek.com/anthropic/v1",
                "http://localhost/v1?token=test",
            ),
            ("deepseek-flash", " "),
            ("timeout_secs = 30", "timeout_secs = 0"),
        ] {
            let input = EXAMPLE.replace(original, invalid);
            assert!(Config::parse(&input, None, None).is_err(), "{invalid}");
        }
        let input = EXAMPLE.replace(
            "timeout_secs = 30",
            "timeout_secs = 30\napi_key = 'test-key'",
        );
        let error = Config::parse(&input, None, None).err().unwrap();
        assert!(error.to_string().contains("api_key"));
        assert!(!error.to_string().contains("test-key"));
    }

    #[test]
    fn invalid_environment_overrides_are_rejected() {
        let error = Config::parse(EXAMPLE, Some("localhost"), None)
            .err()
            .unwrap();
        assert!(error.to_string().contains("ORBIGATE_LISTEN"));
        let error = Config::parse(EXAMPLE, None, Some("invalid key".into()))
            .err()
            .unwrap();
        assert!(error.to_string().contains("ORBIGATE_UPSTREAM_API_KEY"));
        assert!(!error.to_string().contains("invalid key"));
    }
}
