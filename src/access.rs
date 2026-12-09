use std::{
    collections::{BTreeMap, HashSet},
    num::{NonZeroU32, NonZeroU64, NonZeroUsize},
    sync::Arc,
    time::Duration,
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::{
    cluster_traffic::{ClusterAdmission, ClusterPermit, ClusterTrafficStore},
    routing::{ModelRoutes, UpstreamPool},
    traffic::{ClientLimits, Permits, Traffic, TrafficDenied, TrafficRegistry},
};
use crate::{Protocol, TenantAccess};

const DEFAULT_REQUEST_BODY_BYTES: usize = 2 * 1024 * 1024;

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

#[derive(Clone, Default)]
struct ModelTraffic {
    protocols: Option<Vec<Protocol>>,
    traffic: Traffic,
    upstreams: Option<Vec<String>>,
    restricted_routes: Option<Arc<ModelRoutes>>,
}

#[derive(Clone)]
pub struct ClientAccess {
    name: String,
    key_digest: [u8; 32],
    rotation_digest: Option<[u8; 32]>,
    primary_key_ref: Option<String>,
    rotation_key_ref: Option<String>,
    traffic: Traffic,
    model_traffic: BTreeMap<String, ModelTraffic>,
    pub(crate) max_request_body_bytes: Option<NonZeroUsize>,
    max_output_tokens: Option<NonZeroU64>,
    model_output_limits: BTreeMap<String, NonZeroU64>,
    max_stream_duration_secs: Option<NonZeroU32>,
    model_stream_duration_limits: BTreeMap<String, NonZeroU32>,
    cluster_traffic: Option<Arc<dyn ClusterTrafficStore>>,
    revision: i64,
    tenant: Option<Arc<TenantAccess>>,
    tenant_traffic_limits: ClientLimits,
    suspension: Option<ClientSuspension>,
}

#[derive(Clone, Copy)]
pub enum ClientSuspension {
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
            traffic: Traffic::default(),
            model_traffic: models
                .into_iter()
                .map(|model| (model, ModelTraffic::default()))
                .collect(),
            max_request_body_bytes: None,
            max_output_tokens: None,
            model_output_limits: BTreeMap::new(),
            max_stream_duration_secs: None,
            model_stream_duration_limits: BTreeMap::new(),
            cluster_traffic: None,
            revision: 0,
            tenant: None,
            tenant_traffic_limits: ClientLimits::default(),
            suspension: None,
        })
    }

    /// Adds a temporary second key that uses this client's existing policies and counters.
    pub fn with_rotation_key(mut self, api_key: &str) -> Result<Self, String> {
        self.rotation_digest = Some(client_key_digest(&self.name, api_key)?);
        Ok(self)
    }

    /// Attaches non-secret configuration references used for request attribution.
    pub fn with_credential_refs(mut self, primary: String, rotation: Option<String>) -> Self {
        self.primary_key_ref = Some(primary);
        self.rotation_key_ref = rotation;
        self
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

    /// Adds request-scoped limits to an authenticated client's generation routes.
    pub fn with_request_limits(
        mut self,
        max_request_body_bytes: Option<NonZeroUsize>,
        max_output_tokens: Option<NonZeroU64>,
        model_output_limits: BTreeMap<String, NonZeroU64>,
    ) -> Result<Self, String> {
        if max_request_body_bytes.is_some_and(|limit| limit.get() > DEFAULT_REQUEST_BODY_BYTES) {
            return Err(format!(
                "max_request_body_bytes must be at most {DEFAULT_REQUEST_BODY_BYTES}"
            ));
        }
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

    pub fn with_tenant(mut self, tenant: Arc<TenantAccess>) -> Self {
        self.tenant = Some(tenant);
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

    pub(crate) fn suspension(&self) -> Option<ClientSuspension> {
        self.suspension
    }

    pub fn with_cluster_traffic(mut self, store: Arc<dyn ClusterTrafficStore>) -> Self {
        self.cluster_traffic = Some(store);
        self
    }

    pub(crate) fn tenant(&self) -> Option<&TenantAccess> {
        self.tenant.as_deref()
    }

    pub(crate) fn revision(&self) -> i64 {
        self.revision
    }

    pub(crate) async fn admit(&self, model: &str) -> Result<Permits, TrafficDenied> {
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
}

fn client_key_digest(name: &str, api_key: &str) -> Result<[u8; 32], String> {
    if api_key.is_empty() || !api_key.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(format!("gateway client {name} must have a nonempty API key containing only visible ASCII characters"));
    }
    Ok(Sha256::digest(api_key.as_bytes()).into())
}

impl AccessControl {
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
        })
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

    pub(crate) fn with_upstream_routes(mut self, pool: &UpstreamPool) -> Self {
        let mut shared = BTreeMap::new();
        for client in &mut self.clients {
            for (model, policy) in &mut Arc::make_mut(client).model_traffic {
                if let Some(upstreams) = &policy.upstreams {
                    let routes = shared
                        .entry((model.clone(), upstreams.clone()))
                        .or_insert_with(|| Arc::new(pool.restricted_routes(model, upstreams)));
                    policy.restricted_routes = Some(routes.clone());
                }
            }
        }
        self
    }

    pub(crate) fn authenticate(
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
        let (primary, primary_slot) = access.authenticate(b"primary").unwrap();
        let (rotation, rotation_slot) = access.authenticate(b"rotation").unwrap();
        assert_eq!(primary_slot.as_str(), "primary");
        assert_eq!(rotation_slot.as_str(), "rotation");
        assert!(Arc::ptr_eq(&primary, &rotation));
        let permit = primary.admit("model").await.unwrap();
        assert!(matches!(
            rotation.admit("model").await,
            Err(TrafficDenied::Concurrency)
        ));
        drop(permit);
        assert!(rotation.admit("model").await.is_ok());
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
}
