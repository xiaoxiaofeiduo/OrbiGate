use std::{
    collections::{BTreeMap, HashSet},
    num::{NonZeroU32, NonZeroUsize},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use futures_util::{stream, StreamExt};
use serde::Serialize;
use tokio::time::{interval, MissedTickBehavior};

use crate::{
    cluster_traffic::ClusterPermit,
    resilience::{Circuit, CircuitSnapshot, HealthAttempt},
    traffic::{ClientLimits, Permits, Traffic, TrafficRegistry, UpstreamAdmission},
    upstream::{Endpoint, RetryAfterRecorder},
    ClusterTrafficStore, Protocol, ResiliencePolicy, TrafficDenied, Upstream,
};

pub(crate) type ModelRoutes = [Route; Endpoint::ALL.len()];

pub struct UpstreamInstance {
    pub name: String,
    pub upstream: Upstream,
    pub protocols: Vec<Protocol>,
}

#[derive(Clone)]
pub struct UpstreamPool {
    routes: Arc<BTreeMap<String, ModelRoutes>>,
    instances: Arc<[Arc<Instance>]>,
    recovery: Arc<Vec<(Arc<Instance>, Endpoint)>>,
    capacity: Arc<BTreeMap<String, Traffic>>,
    cluster_traffic: Option<Arc<dyn ClusterTrafficStore>>,
    revision: i64,
    pub(crate) policy: ResiliencePolicy,
}

#[derive(Serialize)]
struct UpstreamHealth<'a> {
    failure_threshold: Option<NonZeroU32>,
    instances: Vec<UpstreamCapacity<'a>>,
    endpoints: Vec<EndpointHealth<'a>>,
}

#[derive(Serialize)]
struct UpstreamCapacity<'a> {
    instance: &'a str,
    active_requests: usize,
    max_concurrent_requests: Option<NonZeroUsize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    requests_per_second: Option<NonZeroU32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    requests_in_window: Option<u64>,
    suspended: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    shared_concurrency: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    shared_retry_after: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    rate_limit_remaining_secs: Option<u64>,
}

#[derive(Serialize)]
struct EndpointHealth<'a> {
    instance: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<&'a str>,
    endpoint: &'static str,
    recovery_probe_model: Option<&'a str>,
    #[serde(flatten)]
    circuit: CircuitSnapshot,
}

#[derive(Default)]
pub(crate) struct Route {
    priorities: BTreeMap<u16, RoundRobin>,
}

#[derive(Default)]
pub(crate) struct RoundRobin {
    instances: Vec<WeightedInstance>,
    different_weights: bool,
    admission_limited: bool,
    next: AtomicUsize,
    weights: Mutex<Vec<WeightState>>,
}

#[derive(Clone)]
pub(crate) struct WeightedInstance {
    pub(crate) instance: Arc<Instance>,
    circuit: Arc<Circuit>,
    weight: u16,
}

struct WeightState {
    available: bool,
    current: i64,
}

pub(crate) struct Instance {
    pub(crate) config: UpstreamInstance,
    circuits: HealthCircuits,
}

type EndpointCircuits = [Arc<Circuit>; Endpoint::ALL.len()];

enum HealthCircuits {
    Shared(EndpointCircuits),
    ByModel(BTreeMap<String, EndpointCircuits>),
}

impl Instance {
    fn new(config: UpstreamInstance) -> Self {
        let name: Arc<str> = config.name.as_str().into();
        let probe_model = config.upstream.recovery_probe_model.as_deref();
        let endpoints = |model: Option<&str>| {
            let active = probe_model.is_some_and(|probe| model.is_none_or(|model| model == probe));
            let model = model.map(Arc::<str>::from);
            Endpoint::ALL
                .map(|endpoint| Circuit::new(name.clone(), model.clone(), endpoint, active))
        };
        let circuits = if config.upstream.isolate_model_failures {
            HealthCircuits::ByModel(
                config
                    .upstream
                    .models()
                    .iter()
                    .map(|model| (model.clone(), endpoints(Some(model))))
                    .collect(),
            )
        } else {
            HealthCircuits::Shared(endpoints(None))
        };
        Self { config, circuits }
    }

    fn endpoints(&self) -> impl Iterator<Item = Endpoint> + Clone + '_ {
        Endpoint::ALL.into_iter().filter(|endpoint| {
            self.config.protocols.contains(&endpoint.protocol())
                && self.config.upstream.url(*endpoint).is_some()
        })
    }

    fn circuit(&self, model: &str, endpoint: Endpoint) -> &Arc<Circuit> {
        let endpoints = match &self.circuits {
            HealthCircuits::Shared(endpoints) => endpoints,
            HealthCircuits::ByModel(by_model) => &by_model[model],
        };
        &endpoints[endpoint as usize]
    }

    fn health(&self, policy: ResiliencePolicy) -> impl Iterator<Item = EndpointHealth<'_>> {
        let (shared, by_model) = match &self.circuits {
            HealthCircuits::Shared(endpoints) => (Some(endpoints), None),
            HealthCircuits::ByModel(by_model) => (None, Some(by_model)),
        };
        let probe_model = self.config.upstream.recovery_probe_model.as_deref();
        shared
            .into_iter()
            .map(|endpoints| (None, endpoints))
            .chain(
                by_model
                    .into_iter()
                    .flatten()
                    .map(|(model, endpoints)| (Some(model.as_str()), endpoints)),
            )
            .flat_map(move |(model, endpoints)| {
                self.endpoints().map(move |endpoint| EndpointHealth {
                    instance: &self.config.name,
                    model,
                    endpoint: endpoint.name(),
                    recovery_probe_model: probe_model
                        .filter(|probe| model.is_none_or(|model| model == *probe)),
                    circuit: endpoints[endpoint as usize].snapshot(policy),
                })
            })
    }
}

impl WeightedInstance {
    pub(crate) fn admit(&self, policy: ResiliencePolicy) -> Option<HealthAttempt> {
        if self.instance.config.upstream.suspended {
            return None;
        }
        self.circuit.admit(policy)
    }
}

impl UpstreamPool {
    pub fn new(instances: Vec<UpstreamInstance>) -> Result<Self, String> {
        if instances.is_empty() {
            return Err("at least one upstream instance is required".into());
        }
        let mut names = HashSet::new();
        for instance in &instances {
            if instance.name.trim().is_empty() || !names.insert(&instance.name) {
                return Err("upstream instance names must be nonempty and unique".into());
            }
            let protocols: HashSet<_> = instance.protocols.iter().collect();
            if protocols.is_empty() || protocols.len() != instance.protocols.len() {
                return Err(format!(
                    "protocols for upstream {} must be nonempty and unique",
                    instance.name
                ));
            }
        }

        let mut routes = BTreeMap::<String, ModelRoutes>::new();
        let mut routed_instances = Vec::with_capacity(instances.len());
        let mut recovery = Vec::new();
        let mut capacity = BTreeMap::new();
        for config in instances {
            let traffic = Traffic::new(ClientLimits {
                max_concurrent_requests: config.upstream.max_concurrent_requests,
                requests_per_second: if config.upstream.shared_concurrency {
                    None
                } else {
                    config.upstream.requests_per_second
                },
            })
            .map_err(|error| format!("upstream {}: {error}", config.name))?
            .with_upstream_retry_after(config.upstream.retry_after_max_secs.is_some());
            traffic.set_upstream_suspended(config.upstream.suspended);
            capacity.insert(config.name.clone(), traffic);
            let active_recovery = config.upstream.recovery_probe_model.is_some();
            let instance = Arc::new(Instance::new(config));
            if active_recovery && !instance.config.upstream.suspended {
                recovery.extend(
                    instance
                        .endpoints()
                        .map(|endpoint| (instance.clone(), endpoint)),
                );
            }
            for model in instance.config.upstream.models() {
                let by_endpoint = routes.entry(model.clone()).or_default();
                let priority = instance.config.upstream.priority_for(model);
                for endpoint in instance.endpoints() {
                    by_endpoint[endpoint as usize]
                        .priorities
                        .entry(priority)
                        .or_default()
                        .add(WeightedInstance {
                            instance: instance.clone(),
                            circuit: instance.circuit(model, endpoint).clone(),
                            weight: instance.config.upstream.weight_for(model),
                        });
                }
            }
            routed_instances.push(instance);
        }
        Ok(Self {
            routes: Arc::new(routes),
            instances: routed_instances.into(),
            recovery: Arc::new(recovery),
            capacity: Arc::new(capacity),
            cluster_traffic: None,
            revision: 0,
            policy: ResiliencePolicy::default(),
        })
    }

    pub fn with_resilience(mut self, policy: ResiliencePolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Keeps the node's live upstream counters when replacing its routing configuration.
    pub fn with_traffic_registry(mut self, registry: &mut TrafficRegistry) -> Self {
        registry.prune();
        let capacity = Arc::make_mut(&mut self.capacity);
        for instance in self.instances.iter() {
            let name = &instance.config.name;
            let traffic = capacity.get_mut(name).unwrap();
            registry.attach(name, None, traffic);
            // Old routers can still attempt new dispatches after a revision is activated.
            traffic.set_upstream_suspended(instance.config.upstream.suspended);
        }
        self
    }

    pub fn with_cluster_traffic(
        mut self,
        store: Option<Arc<dyn ClusterTrafficStore>>,
    ) -> Result<Self, String> {
        if self.has_shared_upstreams() && store.is_none() {
            return Err("shared upstream concurrency requires PostgreSQL management".into());
        }
        self.cluster_traffic = store;
        Ok(self)
    }

    pub fn with_revision(mut self, revision: i64) -> Self {
        self.revision = revision;
        self
    }

    pub fn has_shared_upstreams(&self) -> bool {
        self.instances
            .iter()
            .any(|instance| instance.config.upstream.shared_concurrency)
    }

    pub(crate) fn upstream_suspended(&self, instance: &Instance) -> bool {
        instance.config.upstream.suspended || self.upstream_traffic(instance).upstream_status().0
    }

    pub(crate) fn upstream_traffic(&self, instance: &Instance) -> &Traffic {
        &self.capacity[&instance.config.name]
    }

    pub(crate) fn retry_after_recorder<'a>(
        &'a self,
        instance: &'a Instance,
    ) -> Option<RetryAfterRecorder<'a>> {
        let upstream = &instance.config.upstream;
        upstream.retry_after_max_secs.map(|_| RetryAfterRecorder {
            upstream: &instance.config.name,
            local: self.upstream_traffic(instance),
            shared: if upstream.shared_concurrency {
                self.cluster_traffic.as_deref()
            } else {
                None
            },
        })
    }

    pub(crate) async fn upstream_permit(
        &self,
        instance: &Instance,
    ) -> Result<Permits, UpstreamAdmission> {
        if instance.config.upstream.suspended {
            return Err(UpstreamAdmission::Suspended);
        }
        let upstream = &instance.config.upstream;
        let local = self
            .upstream_traffic(instance)
            .enter_upstream(!upstream.shared_concurrency)?;
        if !upstream.shared_concurrency {
            return Ok(Permits::Local { _permits: local });
        }
        let store = self
            .cluster_traffic
            .as_ref()
            .ok_or(UpstreamAdmission::Unavailable)?;
        let lease = ClusterPermit::acquire_upstream(
            store,
            &instance.config.name,
            self.revision,
            upstream.max_concurrent_requests,
            upstream.requests_per_second,
            upstream.retry_after_max_secs.is_some(),
        )
        .await
        .map_err(|reason| match reason {
            TrafficDenied::Concurrency => UpstreamAdmission::Busy,
            TrafficDenied::Rate => UpstreamAdmission::RateLimited(1),
            TrafficDenied::UpstreamCooldown(seconds) => UpstreamAdmission::RateLimited(seconds),
            _ => UpstreamAdmission::Unavailable,
        })?;
        Ok(Permits::SharedUpstream {
            _local: local,
            lease,
        })
    }

    /// Reports the live circuit states for this pool's configured endpoints.
    pub fn health_snapshot(&self) -> impl Serialize + '_ {
        let mut instances: Vec<_> = self
            .instances
            .iter()
            .map(|instance| {
                let traffic = self.upstream_traffic(instance);
                let upstream = &instance.config.upstream;
                let (suspended, active_requests) = traffic.upstream_status();
                UpstreamCapacity {
                    instance: &instance.config.name,
                    active_requests,
                    max_concurrent_requests: traffic.limits().max_concurrent_requests,
                    requests_per_second: upstream.requests_per_second,
                    requests_in_window: traffic
                        .limits()
                        .requests_per_second
                        .map(|_| traffic.requests_in_window()),
                    suspended,
                    shared_concurrency: instance.config.upstream.shared_concurrency,
                    shared_retry_after: upstream.shared_concurrency
                        && upstream.retry_after_max_secs.is_some(),
                    rate_limit_remaining_secs: traffic.upstream_retry_after(),
                }
            })
            .collect();
        instances.sort_unstable_by_key(|instance| instance.instance);
        UpstreamHealth {
            failure_threshold: self.policy.consecutive_failures,
            instances,
            endpoints: self
                .instances
                .iter()
                .flat_map(|instance| instance.health(self.policy))
                .collect(),
        }
    }

    /// Checks ejected endpoints configured for active recovery until the future is dropped.
    pub async fn run_recovery(&self) {
        if self.recovery.is_empty() || self.policy.consecutive_failures.is_none() {
            return;
        }
        let mut ticks = interval(Duration::from_secs(1));
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            ticks.tick().await;
            stream::iter(0..self.recovery.len())
                .map(|index| async move {
                    let (instance, endpoint) = &self.recovery[index];
                    let upstream = &instance.config.upstream;
                    let model = upstream.recovery_probe_model.as_deref().unwrap();
                    let Some(attempt) = instance
                        .circuit(model, *endpoint)
                        .admit_recovery(self.policy)
                    else {
                        return;
                    };
                    let Ok(permit) = self.upstream_permit(instance).await else {
                        return;
                    };
                    let mut permit = Some(permit);
                    let probe = upstream.probe_endpoint(
                        *endpoint,
                        model,
                        self.retry_after_recorder(instance),
                    );
                    let (status, error) = tokio::select! {
                        biased;
                        _ = Permits::expired(&mut permit) => return,
                        result = probe => result,
                    };
                    attempt.finish(
                        error.is_none() && status.is_some_and(|code| (200..300).contains(&code)),
                    );
                })
                .buffer_unordered(8)
                .for_each(|()| async {})
                .await;
        }
    }

    pub(crate) fn single(upstream: Upstream) -> Self {
        Self::new(vec![UpstreamInstance {
            name: "default".into(),
            upstream,
            protocols: Protocol::ALL.to_vec(),
        }])
        .expect("default instance and protocol list are valid")
    }

    pub fn models(&self) -> impl Iterator<Item = &str> {
        self.routes.keys().map(String::as_str)
    }

    pub(crate) fn routes_for(&self, model: &str) -> Option<&ModelRoutes> {
        self.routes.get(model)
    }

    /// Checks that at least one allowed protocol can generate for the model.
    pub fn validate_model_protocols(
        &self,
        model: &str,
        protocols: &[Protocol],
    ) -> Result<(), String> {
        let routes = self
            .routes_for(model)
            .ok_or_else(|| format!("protocol policy references unknown model {model:?}"))?;
        if !protocols
            .iter()
            .any(|protocol| !routes[Endpoint::generation(*protocol) as usize].is_empty())
        {
            return Err(format!(
                "protocol policy for model {model:?} leaves no permitted generation route"
            ));
        }
        Ok(())
    }

    /// Checks that each named instance serves the model and that the grant leaves a generation route.
    pub fn validate_model_upstreams(
        &self,
        model: &str,
        allowed: &[String],
        protocols: &[Protocol],
    ) -> Result<(), String> {
        if allowed.is_empty() || allowed.iter().collect::<HashSet<_>>().len() != allowed.len() {
            return Err(format!(
                "upstreams for model {model:?} must be nonempty and unique"
            ));
        }
        let routes = self
            .routes_for(model)
            .ok_or_else(|| format!("upstream policy references unknown model {model:?}"))?;
        for name in allowed {
            if !Protocol::ALL
                .iter()
                .any(|protocol| routes[Endpoint::generation(*protocol) as usize].has_upstream(name))
            {
                return Err(format!("upstream {name:?} does not serve model {model:?}"));
            }
        }
        if !protocols.iter().any(|protocol| {
            let route = &routes[Endpoint::generation(*protocol) as usize];
            allowed.iter().any(|name| route.has_upstream(name))
        }) {
            return Err(format!(
                "upstream policy for model {model:?} leaves no permitted generation protocol"
            ));
        }
        Ok(())
    }

    pub(crate) fn policy_routes(
        &self,
        model: &str,
        allowed: Option<&[String]>,
        priorities: &BTreeMap<String, u16>,
    ) -> ModelRoutes {
        let all = self.routes_for(model);
        std::array::from_fn(|index| {
            let mut selected = Route::default();
            if let Some(all) = all {
                for (&priority, group) in &all[index].priorities {
                    for target in &group.instances {
                        let name = &target.instance.config.name;
                        if allowed.is_none_or(|allowed| allowed.binary_search(name).is_ok()) {
                            selected
                                .priorities
                                .entry(priorities.get(name).copied().unwrap_or(priority))
                                .or_default()
                                .add(target.clone());
                        }
                    }
                }
            }
            selected
        })
    }
}

impl Route {
    fn has_upstream(&self, name: &str) -> bool {
        self.priorities.values().any(|group| {
            group
                .instances
                .iter()
                .any(|target| target.instance.config.name == name)
        })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.priorities.is_empty()
    }

    pub(crate) fn candidates<'a>(
        &'a self,
        pool: &'a UpstreamPool,
    ) -> impl Iterator<Item = &'a WeightedInstance> {
        self.priorities
            .values()
            .flat_map(move |group| group.candidates(pool))
    }
}

impl RoundRobin {
    fn add(&mut self, target: WeightedInstance) {
        self.different_weights |= self
            .instances
            .first()
            .is_some_and(|first| first.weight != target.weight);
        self.admission_limited |= target
            .instance
            .config
            .upstream
            .max_concurrent_requests
            .is_some()
            || target
                .instance
                .config
                .upstream
                .requests_per_second
                .is_some()
            || target.instance.config.upstream.suspended
            || target
                .instance
                .config
                .upstream
                .retry_after_max_secs
                .is_some();
        self.instances.push(target);
        self.weights.get_mut().unwrap().push(WeightState {
            available: true,
            current: 0,
        });
    }

    fn candidates<'a>(&'a self, pool: &UpstreamPool) -> impl Iterator<Item = &'a WeightedInstance> {
        let start = self.start(pool);
        self.instances[start..]
            .iter()
            .chain(&self.instances[..start])
    }

    fn start(&self, pool: &UpstreamPool) -> usize {
        if self.instances.len() == 1 {
            return 0;
        }
        if !self.different_weights
            && !self.admission_limited
            && pool.policy.consecutive_failures.is_none()
        {
            return self.next.fetch_add(1, Ordering::Relaxed) % self.instances.len();
        }

        let mut weights = self.weights.lock().unwrap();
        let mut changed = false;
        for (target, state) in self.instances.iter().zip(weights.iter_mut()) {
            let available = !target.instance.config.upstream.suspended
                && target.circuit.available(pool.policy)
                && pool.upstream_traffic(&target.instance).upstream_available();
            changed |= state.available != available;
            state.available = available;
        }
        // Smooth weighted round-robin over the healthy instances with capacity.
        let mut total = 0;
        let mut best = None;
        for (index, (target, state)) in self.instances.iter().zip(weights.iter_mut()).enumerate() {
            if changed {
                state.current = 0;
            }
            if state.available {
                total += i64::from(target.weight);
                state.current += i64::from(target.weight);
                if best.is_none_or(|(_, current)| state.current > current) {
                    best = Some((index, state.current));
                }
            }
        }
        let Some((index, _)) = best else {
            return 0;
        };
        weights[index].current -= total;
        index
    }
}
