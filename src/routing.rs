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
    resilience::{Circuit, CircuitSnapshot, HealthAttempt},
    traffic::{ClientLimits, Permits, Traffic, TrafficRegistry},
    upstream::Endpoint,
    Protocol, ResiliencePolicy, Upstream,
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
}

#[derive(Serialize)]
struct EndpointHealth<'a> {
    instance: &'a str,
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
    capacity_limited: bool,
    next: AtomicUsize,
    weights: Mutex<Vec<WeightState>>,
}

struct WeightedInstance {
    instance: Arc<Instance>,
    weight: u16,
}

struct WeightState {
    available: bool,
    current: i64,
}

pub(crate) struct Instance {
    pub(crate) config: UpstreamInstance,
    circuits: [Arc<Circuit>; Endpoint::ALL.len()],
}

impl Instance {
    fn endpoints(&self) -> impl Iterator<Item = Endpoint> + Clone + '_ {
        Endpoint::ALL.into_iter().filter(|endpoint| {
            self.config.protocols.contains(&endpoint.protocol())
                && self.config.upstream.url(*endpoint).is_some()
        })
    }

    pub(crate) fn admit(
        &self,
        endpoint: Endpoint,
        policy: ResiliencePolicy,
    ) -> Option<HealthAttempt> {
        self.circuits[endpoint as usize].admit(policy)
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
                ..Default::default()
            })
            .map_err(|error| format!("upstream {}: {error}", config.name))?;
            capacity.insert(config.name.clone(), traffic);
            let name: Arc<str> = config.name.as_str().into();
            let active_recovery = config.upstream.recovery_probe_model.is_some();
            let circuits =
                Endpoint::ALL.map(|endpoint| Circuit::new(name.clone(), endpoint, active_recovery));
            let instance = Arc::new(Instance { config, circuits });
            if active_recovery {
                recovery.extend(
                    instance
                        .endpoints()
                        .map(|endpoint| (instance.clone(), endpoint)),
                );
            }
            for model in instance.config.upstream.models() {
                let by_endpoint = routes.entry(model.clone()).or_default();
                for endpoint in instance.endpoints() {
                    by_endpoint[endpoint as usize]
                        .priorities
                        .entry(instance.config.upstream.priority)
                        .or_default()
                        .add(instance.clone(), instance.config.upstream.weight_for(model));
                }
            }
            routed_instances.push(instance);
        }
        Ok(Self {
            routes: Arc::new(routes),
            instances: routed_instances.into(),
            recovery: Arc::new(recovery),
            capacity: Arc::new(capacity),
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
        for (name, traffic) in Arc::make_mut(&mut self.capacity) {
            registry.attach(name, None, traffic);
        }
        self
    }

    pub(crate) fn upstream_permit(&self, instance: &Instance) -> Option<Permits> {
        self.capacity[&instance.config.name]
            .enter(None)
            .ok()
            .map(|permit| Permits::Local { _permits: permit })
    }

    /// Reports the live circuit states for this pool's configured endpoints.
    pub fn health_snapshot(&self) -> impl Serialize + '_ {
        UpstreamHealth {
            failure_threshold: self.policy.consecutive_failures,
            instances: self
                .capacity
                .iter()
                .map(|(name, traffic)| UpstreamCapacity {
                    instance: name,
                    active_requests: traffic.active_requests(),
                    max_concurrent_requests: traffic.limits().max_concurrent_requests,
                })
                .collect(),
            endpoints: self
                .instances
                .iter()
                .flat_map(|instance| {
                    instance.endpoints().map(|endpoint| EndpointHealth {
                        instance: &instance.config.name,
                        endpoint: endpoint.name(),
                        recovery_probe_model: instance
                            .config
                            .upstream
                            .recovery_probe_model
                            .as_deref(),
                        circuit: instance.circuits[endpoint as usize].snapshot(self.policy),
                    })
                })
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
                    let Some(attempt) =
                        instance.circuits[*endpoint as usize].admit_recovery(self.policy)
                    else {
                        return;
                    };
                    let Some(_permit) = self.upstream_permit(instance) else {
                        return;
                    };
                    let upstream = &instance.config.upstream;
                    let model = upstream.recovery_probe_model.as_deref().unwrap();
                    let (status, error) = upstream.probe_endpoint(*endpoint, model).await;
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

    pub(crate) fn restricted_routes(&self, model: &str, allowed: &[String]) -> ModelRoutes {
        let all = self.routes_for(model);
        std::array::from_fn(|index| {
            let mut selected = Route::default();
            if let Some(all) = all {
                for (&priority, group) in &all[index].priorities {
                    for target in &group.instances {
                        if allowed.binary_search(&target.instance.config.name).is_ok() {
                            selected
                                .priorities
                                .entry(priority)
                                .or_default()
                                .add(target.instance.clone(), target.weight);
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
        endpoint: Endpoint,
        pool: &'a UpstreamPool,
    ) -> impl Iterator<Item = &'a Instance> {
        self.priorities
            .values()
            .flat_map(move |group| group.candidates(endpoint, pool))
    }
}

impl RoundRobin {
    fn add(&mut self, instance: Arc<Instance>, weight: u16) {
        self.different_weights |= self
            .instances
            .first()
            .is_some_and(|first| first.weight != weight);
        self.capacity_limited |= instance.config.upstream.max_concurrent_requests.is_some();
        self.instances.push(WeightedInstance { instance, weight });
        self.weights.get_mut().unwrap().push(WeightState {
            available: true,
            current: 0,
        });
    }

    fn candidates<'a>(
        &'a self,
        endpoint: Endpoint,
        pool: &UpstreamPool,
    ) -> impl Iterator<Item = &'a Instance> {
        let start = self.start(endpoint, pool);
        self.instances[start..]
            .iter()
            .chain(&self.instances[..start])
            .map(|target| target.instance.as_ref())
    }

    fn start(&self, endpoint: Endpoint, pool: &UpstreamPool) -> usize {
        if self.instances.len() == 1 {
            return 0;
        }
        if !self.different_weights
            && !self.capacity_limited
            && pool.policy.consecutive_failures.is_none()
        {
            return self.next.fetch_add(1, Ordering::Relaxed) % self.instances.len();
        }

        let mut weights = self.weights.lock().unwrap();
        let mut changed = false;
        for (target, state) in self.instances.iter().zip(weights.iter_mut()) {
            let available = target.instance.circuits[endpoint as usize].available(pool.policy)
                && pool.capacity[&target.instance.config.name].concurrency_available();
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
