use std::{
    collections::{BTreeMap, HashSet},
    net::IpAddr,
    num::{NonZeroU32, NonZeroU64, NonZeroUsize},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::{
    cluster_traffic::{ClusterAdmission, ClusterPermit, ClusterTrafficStore},
    network::AllowedSourceNetworks,
    routing::{ModelRoutes, UpstreamPool},
    traffic::{ClientLimits, Permits, Traffic, TrafficDenied, TrafficRegistry, TrafficRejection},
    upstream::{Endpoint, MAX_JSON_RESPONSE_BYTES},
};
use crate::{ModelPrice, Protocol, QuotaUsage, TenantAccess};

pub(crate) const DEFAULT_REQUEST_BODY_BYTES: usize = 2 * 1024 * 1024;

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct TenantRequestLimits {
    #[serde(skip_serializing_if = "Option::is_none")]
    max_request_body_bytes: Option<NonZeroUsize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_request_upload_secs: Option<NonZeroU32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_output_tokens: Option<NonZeroU64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_upstream_attempts: Option<NonZeroUsize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_json_duration_secs: Option<NonZeroU32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_json_response_bytes: Option<NonZeroU32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_stream_duration_secs: Option<NonZeroU32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_stream_first_output_secs: Option<NonZeroU32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_stream_output_idle_secs: Option<NonZeroU32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_stream_response_bytes: Option<NonZeroU32>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    models: BTreeMap<String, ModelRequestLimits>,
}

#[derive(Clone, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ModelRequestLimits {
    #[serde(skip_serializing_if = "Option::is_none")]
    max_request_body_bytes: Option<NonZeroUsize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_output_tokens: Option<NonZeroU64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_upstream_attempts: Option<NonZeroUsize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_json_duration_secs: Option<NonZeroU32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_json_response_bytes: Option<NonZeroU32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_stream_duration_secs: Option<NonZeroU32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_stream_first_output_secs: Option<NonZeroU32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_stream_output_idle_secs: Option<NonZeroU32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_stream_response_bytes: Option<NonZeroU32>,
}

impl ModelRequestLimits {
    pub fn validate(&self) -> Result<(), String> {
        validate_body_limit(self.max_request_body_bytes)?;
        validate_json_response_limit(self.max_json_response_bytes)?;
        if self == &Self::default() {
            return Err("requires at least one limit".into());
        }
        Ok(())
    }
}

impl TenantRequestLimits {
    pub fn is_empty(&self) -> bool {
        self.max_request_body_bytes.is_none()
            && self.max_request_upload_secs.is_none()
            && self.max_output_tokens.is_none()
            && self.max_upstream_attempts.is_none()
            && self.max_json_duration_secs.is_none()
            && self.max_json_response_bytes.is_none()
            && self.max_stream_duration_secs.is_none()
            && self.max_stream_first_output_secs.is_none()
            && self.max_stream_output_idle_secs.is_none()
            && self.max_stream_response_bytes.is_none()
            && self.models.is_empty()
    }

    pub fn validate(&self, pool: &UpstreamPool) -> Result<(), String> {
        validate_body_limit(self.max_request_body_bytes)?;
        validate_json_response_limit(self.max_json_response_bytes)?;
        for (model, limits) in &self.models {
            if !pool.models().any(|configured| configured == model) {
                return Err(format!("request_limits references unknown model {model:?}"));
            }
            limits
                .validate()
                .map_err(|error| format!("request_limits for {model:?}: {error}"))?;
        }
        Ok(())
    }
}

fn validate_body_limit(limit: Option<NonZeroUsize>) -> Result<(), String> {
    if limit.is_some_and(|limit| limit.get() > DEFAULT_REQUEST_BODY_BYTES) {
        return Err(format!(
            "max_request_body_bytes must be at most {DEFAULT_REQUEST_BODY_BYTES}"
        ));
    }
    Ok(())
}

fn validate_json_response_limit(limit: Option<NonZeroU32>) -> Result<(), String> {
    if limit.is_some_and(|limit| limit.get() > MAX_JSON_RESPONSE_BYTES) {
        return Err(format!(
            "max_json_response_bytes must be at most {MAX_JSON_RESPONSE_BYTES}"
        ));
    }
    Ok(())
}

fn tighten_model_limit<T: Copy + Ord>(
    limits: &mut BTreeMap<String, T>,
    model: &str,
    policy: Option<T>,
) {
    if let Some(limit) = policy {
        limits
            .entry(model.to_owned())
            .and_modify(|value| *value = (*value).min(limit))
            .or_insert(limit);
    }
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ModelTrafficPolicy {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub protocols: Option<Vec<Protocol>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requests_per_second: Option<NonZeroU32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_concurrent_requests: Option<NonZeroUsize>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum GenerationMode {
    Json,
    Streaming,
}

#[derive(Clone, Default)]
struct ModelTraffic {
    protocols: Option<Vec<Protocol>>,
    generation_mode: Option<GenerationMode>,
    max_upstream_attempts: Option<NonZeroUsize>,
    client_suspended: bool,
    tenant_suspended: bool,
    traffic: Traffic,
    upstreams: Option<Vec<String>>,
    upstream_priorities: BTreeMap<String, u16>,
    restricted_routes: Option<Arc<ModelRoutes>>,
}

#[derive(Clone)]
pub struct ClientAccess {
    name: String,
    key_digest: [u8; 32],
    rotation_digest: Option<[u8; 32]>,
    primary_key_ref: Option<String>,
    rotation_key_ref: Option<String>,
    primary_expires_at: Option<NonZeroU64>,
    rotation_expires_at: Option<NonZeroU64>,
    allowed_source_cidrs: AllowedSourceNetworks,
    tenant_allowed_source_cidrs: AllowedSourceNetworks,
    traffic: Traffic,
    model_traffic: BTreeMap<String, ModelTraffic>,
    pub(crate) max_request_body_bytes: Option<NonZeroUsize>,
    max_request_upload_secs: Option<NonZeroU32>,
    model_request_body_limits: BTreeMap<String, NonZeroUsize>,
    max_output_tokens: Option<NonZeroU64>,
    model_output_limits: BTreeMap<String, NonZeroU64>,
    max_upstream_attempts: Option<NonZeroUsize>,
    max_json_duration_secs: Option<NonZeroU32>,
    model_json_duration_limits: BTreeMap<String, NonZeroU32>,
    max_json_response_bytes: Option<NonZeroU32>,
    model_json_response_limits: BTreeMap<String, NonZeroU32>,
    max_stream_duration_secs: Option<NonZeroU32>,
    model_stream_duration_limits: BTreeMap<String, NonZeroU32>,
    max_stream_first_output_secs: Option<NonZeroU32>,
    model_stream_first_output_limits: BTreeMap<String, NonZeroU32>,
    max_stream_output_idle_secs: Option<NonZeroU32>,
    model_stream_output_idle_limits: BTreeMap<String, NonZeroU32>,
    max_stream_response_bytes: Option<NonZeroU32>,
    model_stream_response_limits: BTreeMap<String, NonZeroU32>,
    cluster_traffic: Option<Arc<dyn ClusterTrafficStore>>,
    quota_usage: Option<Arc<dyn QuotaUsage>>,
    revision: i64,
    tenant: Option<Arc<TenantAccess>>,
    model_prices: Arc<BTreeMap<String, ModelPrice>>,
    tenant_traffic_limits: ClientLimits,
    suspension: Option<ClientSuspension>,
    archive_metadata_only: bool,
}

#[derive(Clone, Copy)]
pub enum ClientSuspension {
    Client,
    Tenant,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum SourceDenial {
    Client,
    Tenant,
}

#[derive(Clone, Copy)]
pub(crate) enum CredentialSlot {
    Primary,
    Rotation,
}

impl CredentialSlot {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::Rotation => "rotation",
        }
    }
}

impl ClientAccess {
    pub fn new(name: String, api_key: &str, models: Vec<String>) -> Result<Self, String> {
        if name.trim().is_empty() {
            return Err("gateway client name must not be blank".into());
        }
        let key_digest = client_key_digest(&name, api_key)?;
        Ok(Self {
            name,
            key_digest,
            rotation_digest: None,
            primary_key_ref: None,
            rotation_key_ref: None,
            primary_expires_at: None,
            rotation_expires_at: None,
            allowed_source_cidrs: AllowedSourceNetworks::default(),
            tenant_allowed_source_cidrs: AllowedSourceNetworks::default(),
            traffic: Traffic::default(),
            model_traffic: models
                .into_iter()
                .map(|model| (model, ModelTraffic::default()))
                .collect(),
            max_request_body_bytes: None,
            max_request_upload_secs: None,
            model_request_body_limits: BTreeMap::new(),
            max_output_tokens: None,
            model_output_limits: BTreeMap::new(),
            max_upstream_attempts: None,
            max_json_duration_secs: None,
            model_json_duration_limits: BTreeMap::new(),
            max_json_response_bytes: None,
            model_json_response_limits: BTreeMap::new(),
            max_stream_duration_secs: None,
            model_stream_duration_limits: BTreeMap::new(),
            max_stream_first_output_secs: None,
            model_stream_first_output_limits: BTreeMap::new(),
            max_stream_output_idle_secs: None,
            model_stream_output_idle_limits: BTreeMap::new(),
            max_stream_response_bytes: None,
            model_stream_response_limits: BTreeMap::new(),
            cluster_traffic: None,
            quota_usage: None,
            revision: 0,
            tenant: None,
            model_prices: Arc::default(),
            tenant_traffic_limits: ClientLimits::default(),
            suspension: None,
            archive_metadata_only: false,
        })
    }

    /// Whether to skip HTTP capture while retaining request and usage records.
    pub fn with_archive_metadata_only(mut self, metadata_only: bool) -> Self {
        self.archive_metadata_only = metadata_only;
        self
    }

    pub(crate) fn archive_metadata_only(&self) -> bool {
        self.archive_metadata_only
    }

    /// Adds a temporary second key that uses this client's existing policies and counters.
    pub fn with_rotation_key(mut self, api_key: &str) -> Result<Self, String> {
        self.rotation_digest = Some(client_key_digest(&self.name, api_key)?);
        Ok(self)
    }

    /// Restrict both client keys to the listed source networks.
    pub fn with_allowed_source_cidrs(mut self, cidrs: &[String]) -> Result<Self, String> {
        self.allowed_source_cidrs = AllowedSourceNetworks::new(cidrs)?;
        Ok(self)
    }

    /// Require the client to pass the tenant's source allowlist as well as its own.
    pub fn with_tenant_source_networks(mut self, sources: AllowedSourceNetworks) -> Self {
        self.tenant_allowed_source_cidrs = sources;
        self
    }

    pub(crate) fn source_denial(&self, peer: Option<IpAddr>) -> Option<SourceDenial> {
        if !self.tenant_allowed_source_cidrs.allows(peer) {
            Some(SourceDenial::Tenant)
        } else if !self.allowed_source_cidrs.allows(peer) {
            Some(SourceDenial::Client)
        } else {
            None
        }
    }

    /// Attaches non-secret configuration references used for request attribution.
    pub fn with_credential_refs(mut self, primary: String, rotation: Option<String>) -> Self {
        self.primary_key_ref = Some(primary);
        self.rotation_key_ref = rotation;
        self
    }

    /// Sets absolute credential cutoffs as Unix timestamps in seconds.
    pub fn with_credential_expirations(
        mut self,
        primary: Option<NonZeroU64>,
        rotation: Option<NonZeroU64>,
    ) -> Result<Self, String> {
        if rotation.is_some() && self.rotation_digest.is_none() {
            return Err("rotation_key_expires_at requires a rotation key".into());
        }
        if primary
            .into_iter()
            .chain(rotation)
            .any(|expiry| expiry.get() > 253_402_300_799)
        {
            return Err(
                "credential expiry must be a Unix timestamp in seconds through year 9999".into(),
            );
        }
        self.primary_expires_at = primary;
        self.rotation_expires_at = rotation;
        Ok(self)
    }

    pub(crate) fn credential_expired(&self, slot: CredentialSlot) -> bool {
        let expires_at = match slot {
            CredentialSlot::Primary => self.primary_expires_at,
            CredentialSlot::Rotation => self.rotation_expires_at,
        };
        expires_at.is_some_and(|expiry| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(true, |now| now.as_secs() >= expiry.get())
        })
    }

    pub(crate) fn credential_ref(&self, slot: CredentialSlot) -> Option<&str> {
        match slot {
            CredentialSlot::Primary => self.primary_key_ref.as_deref(),
            CredentialSlot::Rotation => self.rotation_key_ref.as_deref(),
        }
    }

    pub fn with_limits(mut self, limits: ClientLimits) -> Result<Self, String> {
        self.traffic = Traffic::new(limits)?;
        Ok(self)
    }

    /// Adds protocol grants and traffic limits for selected public models.
    pub fn with_model_traffic(
        mut self,
        policies: BTreeMap<String, ModelTrafficPolicy>,
    ) -> Result<Self, String> {
        for policy in self.model_traffic.values_mut() {
            policy.protocols = None;
            policy.traffic = Traffic::default();
        }
        for (model, policy) in policies {
            let model_policy = self.model_traffic.get_mut(&model).ok_or_else(|| format!("model_traffic references {model:?}, which is outside the client's model access"))?;
            if policy.protocols.as_ref().is_some_and(|protocols| {
                protocols.is_empty()
                    || protocols.iter().collect::<HashSet<_>>().len() != protocols.len()
            }) {
                return Err(format!("model_traffic for {model:?} must allow at least one protocol with no duplicates"));
            }
            let traffic = Traffic::new(ClientLimits {
                requests_per_second: policy.requests_per_second,
                max_concurrent_requests: policy.max_concurrent_requests,
            })
            .map_err(|error| format!("model_traffic for {model:?}: {error}"))?;
            model_policy.protocols = policy.protocols;
            model_policy.traffic = traffic;
        }
        Ok(self)
    }

    /// Applies a tenant ceiling to the client's existing model protocol grants.
    pub fn with_tenant_model_protocols(
        mut self,
        restrictions: &BTreeMap<String, Vec<Protocol>>,
        pool: &UpstreamPool,
    ) -> Result<Self, String> {
        for (model, policy) in &mut self.model_traffic {
            let Some(allowed) = restrictions.get(model) else {
                continue;
            };
            let protocols = policy.protocols.get_or_insert_with(|| allowed.clone());
            protocols.retain(|protocol| allowed.contains(protocol));
            if protocols.is_empty() {
                return Err(format!("tenant model_protocols for {model:?} conflicts with the client's allowed protocols"));
            }
            pool.validate_model_protocols(model, protocols)?;
        }
        Ok(self)
    }

    /// Restricts a client's allowed generation mode for each configured model.
    pub fn with_model_generation_modes(
        mut self,
        modes: &BTreeMap<String, GenerationMode>,
    ) -> Result<Self, String> {
        if let Some(model) = modes.keys().find(|model| !self.allows(model)) {
            return Err(format!("model_generation_modes references {model:?}, which is outside the client's model access"));
        }
        for (model, policy) in &mut self.model_traffic {
            policy.generation_mode = modes.get(model).copied();
        }
        Ok(self)
    }

    /// Inherits the tenant's mode and rejects client policies that share no allowed mode.
    pub fn with_tenant_generation_modes(
        mut self,
        modes: &BTreeMap<String, GenerationMode>,
    ) -> Result<Self, String> {
        for (model, policy) in &mut self.model_traffic {
            if let Some(&mode) = modes.get(model) {
                if *policy.generation_mode.get_or_insert(mode) != mode {
                    return Err(format!("tenant generation mode for {model:?} conflicts with the client's generation mode"));
                }
            }
        }
        Ok(self)
    }

    /// Restricts the upstream instances for selected public models.
    pub fn with_model_upstreams(
        mut self,
        policies: BTreeMap<String, Vec<String>>,
    ) -> Result<Self, String> {
        for policy in self.model_traffic.values_mut() {
            policy.upstreams = None;
            policy.restricted_routes = None;
        }
        for (model, mut upstreams) in policies {
            let policy = self.model_traffic.get_mut(&model).ok_or_else(|| format!("model_upstreams references {model:?}, which is outside the client's model access"))?;
            upstreams.sort_unstable();
            if upstreams.is_empty()
                || upstreams.iter().any(|name| name.trim().is_empty())
                || upstreams.windows(2).any(|pair| pair[0] == pair[1])
            {
                return Err(format!(
                    "model_upstreams for {model:?} requires nonempty, unique upstream names"
                ));
            }
            policy.upstreams = Some(upstreams);
        }
        Ok(self)
    }

    /// Overrides upstream priority within the routes available to each authorized model.
    pub fn with_tenant_upstream_priorities(
        mut self,
        priorities: &BTreeMap<String, BTreeMap<String, u16>>,
    ) -> Self {
        for (model, policy) in &mut self.model_traffic {
            policy.upstream_priorities = priorities.get(model).cloned().unwrap_or_default();
            policy.restricted_routes = None;
        }
        self
    }

    /// Overrides the inherited priority for instances within the client's effective grant.
    pub fn with_client_upstream_priorities(
        mut self,
        priorities: &BTreeMap<String, BTreeMap<String, u16>>,
        pool: &UpstreamPool,
    ) -> Result<Self, String> {
        for (model, overrides) in priorities {
            let policy = self.model_traffic.get_mut(model).ok_or_else(|| format!(
                "model_upstream_priorities references {model:?}, which is outside the client's model access"
            ))?;
            let names: Vec<_> = overrides.keys().cloned().collect();
            pool.validate_model_upstreams(model, &names, &Protocol::ALL)?;
            if let Some(name) = policy
                .upstreams
                .as_ref()
                .and_then(|allowed| names.iter().find(|name| !allowed.contains(name)))
            {
                return Err(format!(
                    "cannot set priority for upstream {name:?} outside the client's allowed list for model {model:?}"
                ));
            }
            policy.upstream_priorities.extend(overrides.clone());
            policy.restricted_routes = None;
        }
        Ok(self)
    }

    /// Adds request-scoped limits to an authenticated client's generation routes.
    pub fn with_request_limits(
        mut self,
        max_request_body_bytes: Option<NonZeroUsize>,
        max_output_tokens: Option<NonZeroU64>,
        model_output_limits: BTreeMap<String, NonZeroU64>,
    ) -> Result<Self, String> {
        validate_body_limit(max_request_body_bytes)?;
        if let Some(model) = model_output_limits.keys().find(|model| !self.allows(model)) {
            return Err(format!("model_output_limits references {model:?}, which is outside the client's model access"));
        }
        self.max_request_body_bytes = max_request_body_bytes;
        self.max_output_tokens = max_output_tokens;
        self.model_output_limits = model_output_limits;
        Ok(self)
    }

    pub(crate) fn output_limit(&self, model: &str) -> Option<NonZeroU64> {
        self.max_output_tokens
            .into_iter()
            .chain(self.model_output_limits.get(model).copied())
            .min()
    }

    /// Bounds request body bytes for individual models granted to this client.
    pub fn with_model_request_body_limits(
        mut self,
        limits: BTreeMap<String, NonZeroUsize>,
    ) -> Result<Self, String> {
        for (model, &limit) in &limits {
            if !self.allows(model) {
                return Err(format!("model_request_body_limits references {model:?}, which is outside the client's model access"));
            }
            validate_body_limit(Some(limit)).map_err(|error| format!("{model:?}: {error}"))?;
        }
        self.model_request_body_limits = limits;
        Ok(self)
    }

    pub(crate) fn has_model_request_body_limits(&self) -> bool {
        !self.model_request_body_limits.is_empty()
    }

    pub(crate) fn model_request_body_limit(&self, model: &str) -> Option<usize> {
        self.model_request_body_limits
            .get(model)
            .map(|limit| limit.get())
    }

    /// Applies the JSON forwarding deadline and optional tighter limits by public model.
    pub fn with_json_duration_limits(
        mut self,
        max_json_duration_secs: Option<NonZeroU32>,
        model_json_duration_limits: BTreeMap<String, NonZeroU32>,
    ) -> Result<Self, String> {
        if let Some(model) = model_json_duration_limits
            .keys()
            .find(|model| !self.allows(model))
        {
            return Err(format!("model_json_duration_limits references {model:?}, which is outside the client's model access"));
        }
        self.max_json_duration_secs = max_json_duration_secs;
        self.model_json_duration_limits = model_json_duration_limits;
        Ok(self)
    }

    pub(crate) fn json_duration_limit(&self, model: &str) -> Option<Duration> {
        self.max_json_duration_secs
            .into_iter()
            .chain(self.model_json_duration_limits.get(model).copied())
            .min()
            .map(|secs| Duration::from_secs(secs.get().into()))
    }

    /// Caps successful JSON responses overall and for individual public models.
    pub fn with_json_response_limits(
        mut self,
        limit: Option<NonZeroU32>,
        model_limits: BTreeMap<String, NonZeroU32>,
    ) -> Result<Self, String> {
        validate_json_response_limit(limit)?;
        for (model, &limit) in &model_limits {
            if !self.allows(model) {
                return Err(format!("model_json_response_limits references {model:?}, which is outside the client's model access"));
            }
            validate_json_response_limit(Some(limit))
                .map_err(|error| format!("{model:?}: {error}"))?;
        }
        self.max_json_response_bytes = limit;
        self.model_json_response_limits = model_limits;
        Ok(self)
    }

    pub(crate) fn json_response_limit(&self, model: &str) -> Option<NonZeroU32> {
        self.max_json_response_bytes
            .into_iter()
            .chain(self.model_json_response_limits.get(model).copied())
            .min()
    }

    /// Applies a client's overall streaming limit and optional tighter limits by model.
    pub fn with_stream_duration_limits(
        mut self,
        max_stream_duration_secs: Option<NonZeroU32>,
        model_stream_duration_limits: BTreeMap<String, NonZeroU32>,
    ) -> Result<Self, String> {
        if let Some(model) = model_stream_duration_limits
            .keys()
            .find(|model| !self.allows(model))
        {
            return Err(format!("model_stream_duration_limits references {model:?}, which is outside the client's model access"));
        }
        self.max_stream_duration_secs = max_stream_duration_secs;
        self.model_stream_duration_limits = model_stream_duration_limits;
        Ok(self)
    }

    pub(crate) fn stream_duration_limit(&self, model: &str) -> Option<Duration> {
        self.max_stream_duration_secs
            .into_iter()
            .chain(self.model_stream_duration_limits.get(model).copied())
            .min()
            .map(|secs| Duration::from_secs(secs.get().into()))
    }

    /// Bounds how long a stream may wait for its first model output.
    pub fn with_stream_first_output_limits(
        mut self,
        max_stream_first_output_secs: Option<NonZeroU32>,
        model_stream_first_output_limits: BTreeMap<String, NonZeroU32>,
    ) -> Result<Self, String> {
        if let Some(model) = model_stream_first_output_limits
            .keys()
            .find(|model| !self.allows(model))
        {
            return Err(format!("model_stream_first_output_limits references {model:?}, which is outside the client's model access"));
        }
        self.max_stream_first_output_secs = max_stream_first_output_secs;
        self.model_stream_first_output_limits = model_stream_first_output_limits;
        Ok(self)
    }

    pub(crate) fn stream_first_output_limit(&self, model: &str) -> Option<Duration> {
        self.max_stream_first_output_secs
            .into_iter()
            .chain(self.model_stream_first_output_limits.get(model).copied())
            .min()
            .map(|secs| Duration::from_secs(secs.get().into()))
    }

    /// Tightens the client's request limits with its validated tenant policy.
    /// Caps how many upstream attempts a request can make, including the initial attempt.
    pub fn with_upstream_attempt_limits(
        mut self,
        limit: Option<NonZeroUsize>,
        model_limits: &BTreeMap<String, NonZeroUsize>,
    ) -> Result<Self, String> {
        if let Some(model) = model_limits.keys().find(|model| !self.allows(model)) {
            return Err(format!("model_upstream_attempt_limits references {model:?}, which is outside the client's model access"));
        }
        self.max_upstream_attempts = limit;
        for (model, policy) in &mut self.model_traffic {
            policy.max_upstream_attempts = model_limits.get(model).copied();
        }
        Ok(self)
    }

    pub(crate) fn upstream_attempt_limit(&self, model: &str, global: usize) -> usize {
        self.max_upstream_attempts
            .into_iter()
            .chain(
                self.model_traffic
                    .get(model)
                    .and_then(|policy| policy.max_upstream_attempts),
            )
            .map(NonZeroUsize::get)
            .fold(global, usize::min)
    }

    /// Limits how long an authenticated client can take to send an inference body.
    pub fn with_request_upload_limit(mut self, limit: Option<NonZeroU32>) -> Self {
        self.max_request_upload_secs = limit;
        self
    }

    pub(crate) fn request_upload_limit(&self) -> Option<Duration> {
        self.max_request_upload_secs
            .map(|seconds| Duration::from_secs(seconds.get().into()))
    }

    /// Limits the gap between model output events after streaming starts.
    pub fn with_stream_output_idle_limits(
        mut self,
        limit: Option<NonZeroU32>,
        model_limits: BTreeMap<String, NonZeroU32>,
    ) -> Result<Self, String> {
        if let Some(model) = model_limits.keys().find(|model| !self.allows(model)) {
            return Err(format!("model_stream_output_idle_limits references {model:?}, which is outside the client's model access"));
        }
        self.max_stream_output_idle_secs = limit;
        self.model_stream_output_idle_limits = model_limits;
        Ok(self)
    }

    pub(crate) fn stream_output_idle_limit(&self, model: &str) -> Option<Duration> {
        self.max_stream_output_idle_secs
            .into_iter()
            .chain(self.model_stream_output_idle_limits.get(model).copied())
            .min()
            .map(|seconds| Duration::from_secs(seconds.get().into()))
    }

    pub fn with_stream_response_limits(
        mut self,
        limit: Option<NonZeroU32>,
        model_limits: BTreeMap<String, NonZeroU32>,
    ) -> Result<Self, String> {
        if let Some(model) = model_limits.keys().find(|model| !self.allows(model)) {
            return Err(format!("model_stream_response_limits references {model:?}, which is outside the client's model access"));
        }
        self.max_stream_response_bytes = limit;
        self.model_stream_response_limits = model_limits;
        Ok(self)
    }

    pub(crate) fn stream_response_limit(&self, model: &str) -> Option<NonZeroU32> {
        self.max_stream_response_bytes
            .into_iter()
            .chain(self.model_stream_response_limits.get(model).copied())
            .min()
    }

    pub fn with_tenant_request_limits(mut self, policy: &TenantRequestLimits) -> Self {
        self.max_request_body_bytes = self
            .max_request_body_bytes
            .into_iter()
            .chain(policy.max_request_body_bytes)
            .min();
        self.max_request_upload_secs = self
            .max_request_upload_secs
            .into_iter()
            .chain(policy.max_request_upload_secs)
            .min();
        self.max_output_tokens = self
            .max_output_tokens
            .into_iter()
            .chain(policy.max_output_tokens)
            .min();
        self.max_upstream_attempts = self
            .max_upstream_attempts
            .into_iter()
            .chain(policy.max_upstream_attempts)
            .min();
        self.max_json_duration_secs = self
            .max_json_duration_secs
            .into_iter()
            .chain(policy.max_json_duration_secs)
            .min();
        self.max_json_response_bytes = self
            .max_json_response_bytes
            .into_iter()
            .chain(policy.max_json_response_bytes)
            .min();
        self.max_stream_duration_secs = self
            .max_stream_duration_secs
            .into_iter()
            .chain(policy.max_stream_duration_secs)
            .min();
        self.max_stream_first_output_secs = self
            .max_stream_first_output_secs
            .into_iter()
            .chain(policy.max_stream_first_output_secs)
            .min();
        self.max_stream_output_idle_secs = self
            .max_stream_output_idle_secs
            .into_iter()
            .chain(policy.max_stream_output_idle_secs)
            .min();
        self.max_stream_response_bytes = self
            .max_stream_response_bytes
            .into_iter()
            .chain(policy.max_stream_response_bytes)
            .min();
        self.with_model_request_limits(&policy.models)
    }

    /// Tightens per-request caps for the models granted to this client.
    pub fn with_model_request_limits(
        mut self,
        policy: &BTreeMap<String, ModelRequestLimits>,
    ) -> Self {
        for (model, limits) in policy {
            if let Some(model_policy) = self.model_traffic.get_mut(model) {
                model_policy.max_upstream_attempts = model_policy
                    .max_upstream_attempts
                    .into_iter()
                    .chain(limits.max_upstream_attempts)
                    .min();
                tighten_model_limit(
                    &mut self.model_request_body_limits,
                    model,
                    limits.max_request_body_bytes,
                );
                tighten_model_limit(
                    &mut self.model_output_limits,
                    model,
                    limits.max_output_tokens,
                );
                tighten_model_limit(
                    &mut self.model_json_duration_limits,
                    model,
                    limits.max_json_duration_secs,
                );
                tighten_model_limit(
                    &mut self.model_json_response_limits,
                    model,
                    limits.max_json_response_bytes,
                );
                tighten_model_limit(
                    &mut self.model_stream_duration_limits,
                    model,
                    limits.max_stream_duration_secs,
                );
                tighten_model_limit(
                    &mut self.model_stream_first_output_limits,
                    model,
                    limits.max_stream_first_output_secs,
                );
                tighten_model_limit(
                    &mut self.model_stream_output_idle_limits,
                    model,
                    limits.max_stream_output_idle_secs,
                );
                tighten_model_limit(
                    &mut self.model_stream_response_limits,
                    model,
                    limits.max_stream_response_bytes,
                );
            }
        }
        self
    }

    pub fn with_tenant(mut self, tenant: Arc<TenantAccess>) -> Self {
        self.tenant = Some(tenant);
        self
    }

    /// Default model prices for a client without tenant-specific pricing.
    pub fn with_model_prices(mut self, prices: Arc<BTreeMap<String, ModelPrice>>) -> Self {
        self.model_prices = prices;
        self
    }

    /// Sets shared limits for the tenant of a cluster-scoped client.
    pub fn with_tenant_traffic_limits(mut self, limits: ClientLimits) -> Self {
        self.tenant_traffic_limits = limits;
        self
    }

    pub fn with_suspension(mut self, suspension: Option<ClientSuspension>) -> Self {
        self.suspension = suspension;
        self
    }

    /// Pauses model grants for this client while retaining their policies.
    pub fn with_client_suspended_models(mut self, models: &[String]) -> Result<Self, String> {
        for policy in self.model_traffic.values_mut() {
            policy.client_suspended = false;
        }
        for model in models {
            let policy = self.model_traffic.get_mut(model).ok_or_else(|| {
                format!("suspended_models references {model:?}, which is outside the client's model access")
            })?;
            if std::mem::replace(&mut policy.client_suspended, true) {
                return Err(format!(
                    "suspended_models contains duplicate model {model:?}"
                ));
            }
        }
        Ok(self)
    }

    /// Pauses selected grants without changing their limits or routing policy.
    pub fn with_tenant_suspended_models(mut self, models: &[String]) -> Self {
        for (model, policy) in &mut self.model_traffic {
            policy.tenant_suspended = models.contains(model);
        }
        self
    }

    pub(crate) fn suspension(&self) -> Option<ClientSuspension> {
        self.suspension
    }

    pub fn with_cluster_traffic(mut self, store: Arc<dyn ClusterTrafficStore>) -> Self {
        self.cluster_traffic = Some(store);
        self
    }

    pub fn with_quota_usage(mut self, usage: Arc<dyn QuotaUsage>) -> Self {
        self.quota_usage = Some(usage);
        self
    }

    pub(crate) async fn quota_needs_newer_policy(&self, model: &str) -> bool {
        // Shared traffic already checks the revision in PostgreSQL during admission.
        let Some(usage) = self
            .quota_usage
            .as_ref()
            .filter(|_| self.cluster_traffic.is_none())
        else {
            return false;
        };
        tokio::time::timeout(
            Duration::from_millis(100),
            usage.needs_newer_policy(&self.name, model, self.revision),
        )
        .await
        .unwrap_or(false)
    }

    pub(crate) fn tenant(&self) -> Option<&TenantAccess> {
        self.tenant.as_deref()
    }

    pub(crate) fn model_price(&self, model: &str) -> Option<&ModelPrice> {
        self.tenant()
            .map_or(&self.model_prices, |tenant| &tenant.prices)
            .get(model)
    }

    pub(crate) fn revision(&self) -> i64 {
        self.revision
    }

    pub(crate) fn shares_traffic_counters(&self) -> bool {
        self.cluster_traffic.is_some()
    }

    pub(crate) async fn admit(&self, model: &str) -> Result<Permits, TrafficRejection> {
        let traffic = self.model_traffic.get(model).map(|policy| &policy.traffic);
        if let Some(store) = &self.cluster_traffic {
            let permit = ClusterPermit::acquire(
                store,
                ClusterAdmission {
                    id: uuid::Uuid::new_v4(),
                    client: &self.name,
                    model,
                    revision: self.revision,
                    client_limits: self.traffic.limits(),
                    model_limits: traffic.map(Traffic::limits),
                    tenant: self
                        .tenant()
                        .map(|tenant| (tenant.name.as_str(), &self.tenant_traffic_limits)),
                },
            )
            .await?;
            Ok(Permits::Cluster(permit))
        } else {
            let permits = self.traffic.enter(traffic)?;
            Ok(Permits::Local { _permits: permits })
        }
    }

    pub(crate) fn allows_protocol(&self, model: &str, protocol: Protocol) -> bool {
        self.model_traffic
            .get(model)
            .and_then(|policy| policy.protocols.as_ref())
            .is_none_or(|protocols| protocols.contains(&protocol))
    }

    pub(crate) fn model_suspension(&self, model: &str) -> Option<ClientSuspension> {
        let policy = self.model_traffic.get(model)?;
        if policy.tenant_suspended {
            Some(ClientSuspension::Tenant)
        } else {
            policy.client_suspended.then_some(ClientSuspension::Client)
        }
    }

    pub(crate) fn allows_generation_mode(&self, model: &str, stream: bool) -> bool {
        self.model_traffic
            .get(model)
            .and_then(|policy| policy.generation_mode)
            .is_none_or(|mode| (mode == GenerationMode::Streaming) == stream)
    }

    pub(crate) fn restricted_routes(&self, model: &str) -> Option<&ModelRoutes> {
        self.model_traffic.get(model)?.restricted_routes.as_deref()
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn allows(&self, model: &str) -> bool {
        self.model_traffic.contains_key(model)
    }
}

pub struct AccessControl {
    clients: Vec<Arc<ClientAccess>>,
    revision_store: Option<Arc<dyn ClusterTrafficStore>>,
}

fn client_key_digest(name: &str, api_key: &str) -> Result<[u8; 32], String> {
    if api_key.is_empty() || !api_key.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(format!("gateway client {name} must have a nonempty API key containing only visible ASCII characters"));
    }
    Ok(Sha256::digest(api_key.as_bytes()).into())
}

impl AccessControl {
    /// Read the admission counters on this node for a node-scoped client.
    pub fn local_model_traffic(&self, client: &str, model: &str) -> Option<Value> {
        let client = self.clients.iter().find(|entry| entry.name == client)?;
        let policy = client.model_traffic.get(model)?;
        if client.cluster_traffic.is_some() {
            return None;
        }
        let (client, client_model) = client.traffic.client_model_usage(&policy.traffic);
        Some(json!({"client": client, "client_model": client_model}))
    }

    /// Reports the configured policy of a model granted to an authenticated client.
    pub fn model_policy(&self, pool: &UpstreamPool, client: &str, model: &str) -> Option<Value> {
        let client = self.clients.iter().find(|entry| entry.name == client)?;
        let policy = client.model_traffic.get(model)?;
        let routes = client
            .restricted_routes(model)
            .or_else(|| pool.routes_for(model))?;
        let endpoints: Vec<_> = Endpoint::ALL
            .into_iter()
            .filter(|endpoint| client.allows_protocol(model, endpoint.protocol()))
            .filter_map(|endpoint| {
                let route = &routes[endpoint as usize];
                (!route.is_empty()).then(|| {
                    json!({
                        "endpoint": endpoint.name(),
                        "upstreams": route.configured_upstreams(model),
                    })
                })
            })
            .collect();
        let tenant = client.tenant();
        let quota_rules: Vec<_> = tenant
            .into_iter()
            .flat_map(|tenant| tenant.rules.iter().enumerate())
            .filter(|(_, rule)| rule.applies(&client.name, model))
            .map(|(index, rule)| json!({"index": index, "rule": rule}))
            .collect();
        let token_budget = tenant.is_some_and(|tenant| {
            tenant.reservation_input(&client.name, model).is_some()
                || tenant.reserves_output(&client.name, model)
        });
        let body_limit = client
            .max_request_body_bytes
            .map(|bytes| bytes.get())
            .into_iter()
            .chain(client.model_request_body_limit(model))
            .min()
            .unwrap_or(DEFAULT_REQUEST_BODY_BYTES);
        Some(json!({
            "client": client.name, "model": model, "tenant": tenant.map(|tenant| tenant.name.as_str()),
            "archive_metadata_only": client.archive_metadata_only(),
            "session_affinity": pool.session_affinity_enabled(model),
            "suspension": match client.suspension() {
                Some(ClientSuspension::Client) => Some("client"),
                Some(ClientSuspension::Tenant) => Some("tenant"),
                None if pool.model_suspended(model) => Some("global_model"),
                None => client.model_suspension(model).map(|source| match source {
                    ClientSuspension::Client => "client_model",
                    ClientSuspension::Tenant => "tenant_model",
                }),
            },
            "generation_mode": policy.generation_mode,
            "allowed_source_cidrs": client.allowed_source_cidrs.cidrs(),
            "tenant_allowed_source_cidrs": client.tenant_allowed_source_cidrs.cidrs(),
            "max_attempts": if token_budget { 1 } else { client.upstream_attempt_limit(model, pool.policy.max_attempts.get()) },
            "request_limits": {
                "max_request_body_bytes": body_limit,
                "max_request_upload_secs": client.max_request_upload_secs,
                "max_output_tokens": client.output_limit(model),
                "max_json_duration_secs": client.json_duration_limit(model).map(|limit| limit.as_secs()),
                "max_json_response_bytes": client.json_response_limit(model),
                "max_stream_duration_secs": client.stream_duration_limit(model).map(|limit| limit.as_secs()),
                "max_stream_first_output_secs": client.stream_first_output_limit(model).map(|limit| limit.as_secs()),
                "max_stream_output_idle_secs": client.stream_output_idle_limit(model).map(|limit| limit.as_secs()),
                "max_stream_response_bytes": client.stream_response_limit(model),
            },
            "traffic_limits": {
                "scope": if client.cluster_traffic.is_some() { "cluster" } else { "node" },
                "client": client.traffic.limits(),
                "client_model": policy.traffic.limits(),
                "tenant": tenant.map(|_| &client.tenant_traffic_limits),
            },
            "endpoints": endpoints,
            "quota_rules": quota_rules,
            "price": client.model_price(model),
        }))
    }

    pub fn new(clients: Vec<ClientAccess>) -> Result<Self, String> {
        if clients.is_empty() {
            return Err(
                "configure at least one [[access.clients]] entry to enable upstream routes".into(),
            );
        }

        let mut names = HashSet::new();
        let mut keys = HashSet::new();
        for client in &clients {
            if !names.insert(&client.name) {
                return Err(format!("duplicate gateway client name: {}", client.name));
            }
            if std::iter::once(client.key_digest)
                .chain(client.rotation_digest)
                .any(|digest| !keys.insert(digest))
            {
                return Err("gateway client API keys must be unique".into());
            }
        }

        Ok(Self {
            clients: clients.into_iter().map(Arc::new).collect(),
            revision_store: None,
        })
    }

    /// Require a fresh revision check after authenticating each request.
    pub fn with_revision_store(mut self, store: Arc<dyn ClusterTrafficStore>) -> Self {
        self.revision_store = Some(store);
        self
    }

    pub(crate) async fn revision_is_current(&self, expected: i64) -> Result<bool, TrafficDenied> {
        match &self.revision_store {
            None => Ok(true),
            Some(store) => Ok(store.published_config_revision().await? == expected),
        }
    }

    /// Binds a newly built access policy to this node's active traffic counters.
    pub fn with_traffic_registry(mut self, registry: &mut TrafficRegistry) -> Self {
        registry.prune();
        for client in &mut self.clients {
            let client = Arc::make_mut(client);
            registry.attach(&client.name, None, &mut client.traffic);
            for (model, policy) in &mut client.model_traffic {
                registry.attach(&client.name, Some(model), &mut policy.traffic);
            }
        }
        self
    }

    pub fn with_revision(mut self, revision: i64) -> Self {
        for client in &mut self.clients {
            Arc::make_mut(client).revision = revision;
        }
        self
    }

    /// Validates upstream grants against the same pool used to dispatch requests.
    pub fn validate_upstream_policies(&self, pool: &UpstreamPool) -> Result<(), String> {
        for client in &self.clients {
            for (model, policy) in &client.model_traffic {
                if let Some(upstreams) = &policy.upstreams {
                    pool.validate_model_upstreams(
                        model,
                        upstreams,
                        policy.protocols.as_deref().unwrap_or(&Protocol::ALL),
                    )
                    .map_err(|error| format!("gateway client {}: {error}", client.name))?;
                }
            }
        }
        Ok(())
    }

    /// Compiles the per-client routes for dispatch or inspection with this pool.
    pub fn with_upstream_routes(mut self, pool: &UpstreamPool) -> Self {
        let mut shared = BTreeMap::new();
        for client in &mut self.clients {
            for (model, policy) in &mut Arc::make_mut(client).model_traffic {
                if policy.upstreams.is_some() || !policy.upstream_priorities.is_empty() {
                    let routes = shared
                        .entry((
                            model.clone(),
                            policy.upstreams.clone(),
                            policy.upstream_priorities.clone(),
                        ))
                        .or_insert_with(|| {
                            Arc::new(pool.policy_routes(
                                model,
                                policy.upstreams.as_deref(),
                                &policy.upstream_priorities,
                            ))
                        });
                    policy.restricted_routes = Some(routes.clone());
                }
            }
        }
        self
    }

    /// Locates a key for expiry checks and attribution before admitting the request.
    pub(crate) fn match_credential(
        &self,
        api_key: &[u8],
    ) -> Option<(Arc<ClientAccess>, CredentialSlot)> {
        let digest: [u8; 32] = Sha256::digest(api_key).into();
        self.clients.iter().find_map(|client| {
            let primary = bool::from(client.key_digest.ct_eq(&digest));
            let rotation = client
                .rotation_digest
                .as_ref()
                .is_some_and(|key| bool::from(key.ct_eq(&digest)));
            if primary {
                Some((client.clone(), CredentialSlot::Primary))
            } else if rotation {
                Some((client.clone(), CredentialSlot::Rotation))
            } else {
                None
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_cidrs_match_both_families_and_reject_invalid_networks() {
        let client = ClientAccess::new("client".into(), "key", vec!["model".into()]).unwrap();
        assert_eq!(client.source_denial(None), None);
        for cidr in [
            "192.0.2.0/33",
            "192.0.2.1/24",
            "2001:db8::/129",
            "::ffff:192.0.2.0/120",
        ] {
            assert!(
                client
                    .clone()
                    .with_allowed_source_cidrs(&[cidr.into()])
                    .is_err(),
                "{cidr}"
            );
        }
        let client = client
            .with_allowed_source_cidrs(&["192.0.2.0/24".into(), "2001:db8::/32".into()])
            .unwrap();
        for ip in ["192.0.2.255", "::ffff:192.0.2.2", "2001:db8::1"] {
            assert_eq!(
                client.source_denial(Some(ip.parse().unwrap())),
                None,
                "{ip}"
            );
        }
        for ip in ["192.0.3.0", "::ffff:192.0.3.0", "2001:db9::1"] {
            assert_eq!(
                client.source_denial(Some(ip.parse().unwrap())),
                Some(SourceDenial::Client),
                "{ip}"
            );
        }
        assert_eq!(client.source_denial(None), Some(SourceDenial::Client));
    }

    #[test]
    fn tenant_and_client_source_allowlists_both_apply() {
        let sources =
            AllowedSourceNetworks::new(&["192.0.2.0/25".into(), "198.51.100.0/24".into()]).unwrap();
        let tenant_only = ClientAccess::new("member".into(), "key", vec![])
            .unwrap()
            .with_tenant_source_networks(sources);
        let combined = tenant_only
            .clone()
            .with_allowed_source_cidrs(&["192.0.2.0/24".into()])
            .unwrap();
        let shared = Some("::ffff:192.0.2.7".parse().unwrap());
        assert_eq!(tenant_only.source_denial(shared), None);
        assert_eq!(combined.source_denial(shared), None);
        let tenant_match = Some("198.51.100.7".parse().unwrap());
        assert_eq!(tenant_only.source_denial(tenant_match), None);
        assert_eq!(
            combined.source_denial(tenant_match),
            Some(SourceDenial::Client)
        );
        let client_match = Some("192.0.2.135".parse().unwrap());
        assert_eq!(
            tenant_only.source_denial(client_match),
            Some(SourceDenial::Tenant)
        );
        assert_eq!(
            combined.source_denial(client_match),
            Some(SourceDenial::Tenant)
        );
        assert_eq!(combined.source_denial(None), Some(SourceDenial::Tenant));
    }

    #[tokio::test]
    async fn rotation_key_shares_client_concurrency_and_cannot_be_reused() {
        let client = ClientAccess::new("client".into(), "primary", vec!["model".into()])
            .unwrap()
            .with_rotation_key("rotation")
            .unwrap()
            .with_limits(ClientLimits {
                max_concurrent_requests: NonZeroUsize::new(1),
                ..Default::default()
            })
            .unwrap();
        let duplicate =
            ClientAccess::new("other".into(), "rotation", vec!["model".into()]).unwrap();
        assert!(AccessControl::new(vec![client.clone(), duplicate]).is_err());
        let same_key = client.clone().with_rotation_key("primary").unwrap();
        assert!(AccessControl::new(vec![same_key]).is_err());

        let access = AccessControl::new(vec![client]).unwrap();
        let (primary, primary_slot) = access.match_credential(b"primary").unwrap();
        let (rotation, rotation_slot) = access.match_credential(b"rotation").unwrap();
        assert_eq!(primary_slot.as_str(), "primary");
        assert_eq!(rotation_slot.as_str(), "rotation");
        assert!(Arc::ptr_eq(&primary, &rotation));
        let permit = primary.admit("model").await.unwrap();
        assert!(matches!(
            rotation.admit("model").await,
            Err(TrafficRejection {
                reason: crate::TrafficDenied::Concurrency,
                ..
            })
        ));
        drop(permit);
        assert!(rotation.admit("model").await.is_ok());
    }

    #[test]
    fn credential_expiry_is_independent_for_each_bound_key() {
        let client = ClientAccess::new("client".into(), "primary", vec!["model".into()]).unwrap();
        assert!(!client.credential_expired(CredentialSlot::Primary));
        assert!(client
            .clone()
            .with_credential_expirations(None, Some(NonZeroU64::MIN))
            .is_err());
        assert!(client
            .clone()
            .with_credential_expirations(NonZeroU64::new(u64::MAX), None)
            .is_err());

        let overlapping = client.with_rotation_key("rotation").unwrap();
        let old_expired = overlapping
            .clone()
            .with_credential_expirations(Some(NonZeroU64::MIN), None)
            .unwrap();
        assert!(old_expired.credential_expired(CredentialSlot::Primary));
        assert!(!old_expired.credential_expired(CredentialSlot::Rotation));
        let rotation_expired = overlapping
            .with_credential_expirations(None, Some(NonZeroU64::MIN))
            .unwrap();
        assert!(!rotation_expired.credential_expired(CredentialSlot::Primary));
        assert!(rotation_expired.credential_expired(CredentialSlot::Rotation));
    }

    #[test]
    fn model_traffic_requires_an_existing_model_grant_and_valid_protocols() {
        let create = || ClientAccess::new("client".into(), "key", vec!["a".into()]).unwrap();
        assert!(create()
            .with_model_traffic([("outside".into(), ModelTrafficPolicy::default())].into())
            .is_err());
        for protocols in [vec![], vec![Protocol::Messages, Protocol::Messages]] {
            assert!(create()
                .with_model_traffic(
                    [(
                        "a".into(),
                        ModelTrafficPolicy {
                            protocols: Some(protocols),
                            ..Default::default()
                        }
                    )]
                    .into()
                )
                .is_err());
        }
        let client = create()
            .with_model_traffic(
                [(
                    "a".into(),
                    ModelTrafficPolicy {
                        protocols: Some(vec![Protocol::Messages]),
                        ..Default::default()
                    },
                )]
                .into(),
            )
            .unwrap();
        assert!(client.allows_protocol("a", Protocol::Messages));
        assert!(!client.allows_protocol("a", Protocol::ChatCompletions));
    }

    #[test]
    fn model_output_limits_only_tighten_client_limits_and_require_a_model_grant() {
        let client =
            ClientAccess::new("client".into(), "key", vec!["a".into(), "b".into()]).unwrap();
        let client = client
            .with_request_limits(
                None,
                NonZeroU64::new(64),
                [
                    ("a".into(), NonZeroU64::new(32).unwrap()),
                    ("b".into(), NonZeroU64::new(128).unwrap()),
                ]
                .into(),
            )
            .unwrap();
        assert_eq!(client.output_limit("a"), NonZeroU64::new(32));
        assert_eq!(client.output_limit("b"), NonZeroU64::new(64));
        assert!(client
            .with_request_limits(
                None,
                None,
                [("outside".into(), NonZeroU64::new(32).unwrap())].into()
            )
            .is_err());
    }

    #[test]
    fn tenant_request_limits_tighten_members_without_changing_model_grants() {
        let policy = serde_json::from_value(serde_json::json!({
            "max_request_body_bytes": 1024,
            "max_output_tokens": 80,
            "max_upstream_attempts": 4,
            "max_json_duration_secs": 20,
            "max_stream_duration_secs": 40,
            "max_stream_first_output_secs": 8,
            "models": {
                "a": {"max_request_body_bytes": 256, "max_output_tokens": 60, "max_upstream_attempts": 2, "max_json_duration_secs": 8, "max_stream_duration_secs": 15, "max_stream_first_output_secs": 3},
                "restricted": {"max_request_body_bytes": 128, "max_output_tokens": 1}
            }
        })).unwrap();
        let access =
            || ClientAccess::new("client".into(), "key", vec!["a".into(), "b".into()]).unwrap();
        let inherited = access().with_tenant_request_limits(&policy);
        assert_eq!(inherited.max_request_body_bytes, NonZeroUsize::new(1024));
        assert_eq!(inherited.model_request_body_limit("a"), Some(256));
        assert_eq!(inherited.model_request_body_limit("b"), None);
        assert_eq!(inherited.model_request_body_limit("restricted"), None);
        assert_eq!(inherited.output_limit("a"), NonZeroU64::new(60));
        assert_eq!(inherited.output_limit("b"), NonZeroU64::new(80));
        assert_eq!(inherited.upstream_attempt_limit("a", 5), 2);
        assert_eq!(inherited.upstream_attempt_limit("b", 5), 4);
        assert_eq!(inherited.upstream_attempt_limit("a", 1), 1);
        assert_eq!(
            inherited.json_duration_limit("a"),
            Some(Duration::from_secs(8))
        );
        assert_eq!(
            inherited.json_duration_limit("b"),
            Some(Duration::from_secs(20))
        );
        assert_eq!(
            inherited.stream_duration_limit("a"),
            Some(Duration::from_secs(15))
        );
        assert_eq!(
            inherited.stream_duration_limit("b"),
            Some(Duration::from_secs(40))
        );
        assert_eq!(
            inherited.stream_first_output_limit("a"),
            Some(Duration::from_secs(3))
        );
        assert_eq!(
            inherited.stream_first_output_limit("b"),
            Some(Duration::from_secs(8))
        );
        assert!(!inherited.allows("restricted"));
        assert!(!inherited.model_output_limits.contains_key("restricted"));

        let stricter = access()
            .with_request_limits(
                NonZeroUsize::new(512),
                NonZeroU64::new(50),
                [("a".into(), NonZeroU64::new(32).unwrap())].into(),
            )
            .unwrap()
            .with_model_request_body_limits([("a".into(), NonZeroUsize::new(192).unwrap())].into())
            .unwrap()
            .with_json_duration_limits(
                NonZeroU32::new(12),
                [("a".into(), NonZeroU32::new(6).unwrap())].into(),
            )
            .unwrap()
            .with_stream_duration_limits(NonZeroU32::new(10), BTreeMap::new())
            .unwrap()
            .with_stream_first_output_limits(NonZeroU32::new(2), BTreeMap::new())
            .unwrap()
            .with_upstream_attempt_limits(
                NonZeroUsize::new(3),
                &[("a".into(), NonZeroUsize::MIN)].into(),
            )
            .unwrap()
            .with_tenant_request_limits(&policy);
        assert_eq!(stricter.max_request_body_bytes, NonZeroUsize::new(512));
        assert_eq!(stricter.model_request_body_limit("a"), Some(192));
        assert_eq!(stricter.output_limit("a"), NonZeroU64::new(32));
        assert_eq!(stricter.output_limit("b"), NonZeroU64::new(50));
        assert_eq!(stricter.upstream_attempt_limit("a", 5), 1);
        assert_eq!(stricter.upstream_attempt_limit("b", 5), 3);
        assert_eq!(
            stricter.json_duration_limit("a"),
            Some(Duration::from_secs(6))
        );
        assert_eq!(
            stricter.json_duration_limit("b"),
            Some(Duration::from_secs(12))
        );
        assert_eq!(
            stricter.stream_duration_limit("a"),
            Some(Duration::from_secs(10))
        );
        assert_eq!(
            stricter.stream_first_output_limit("a"),
            Some(Duration::from_secs(2))
        );

        let public = serde_json::from_value(json!({
            "a": {"max_request_body_bytes": 168, "max_output_tokens": 40, "max_upstream_attempts": 2,
                  "max_stream_first_output_secs": 1, "max_stream_response_bytes": 500},
            "restricted": {"max_output_tokens": 1}
        })).unwrap();
        let combined = stricter.with_model_request_limits(&public);
        assert_eq!(combined.model_request_body_limit("a"), Some(168));
        assert_eq!(combined.output_limit("a"), NonZeroU64::new(32));
        assert_eq!(combined.output_limit("b"), NonZeroU64::new(50));
        assert_eq!(combined.upstream_attempt_limit("a", 5), 1);
        assert_eq!(combined.upstream_attempt_limit("b", 5), 3);
        assert_eq!(
            combined.stream_first_output_limit("a"),
            Some(Duration::from_secs(1))
        );
        assert_eq!(combined.stream_response_limit("a"), NonZeroU32::new(500));
        assert!(!combined.allows("restricted"));
        let without_tenant = access().with_model_request_limits(&public);
        assert_eq!(without_tenant.output_limit("a"), NonZeroU64::new(40));
        assert_eq!(without_tenant.output_limit("b"), None);
    }
}
