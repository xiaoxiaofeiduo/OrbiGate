use std::{
    collections::{BTreeMap, HashSet},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
};

use crate::{
    resilience::{Circuit, HealthAttempt},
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
    pub(crate) policy: ResiliencePolicy,
}

#[derive(Default)]
pub(crate) struct Route {
    priorities: BTreeMap<u16, RoundRobin>,
}

#[derive(Default)]
pub(crate) struct RoundRobin {
    instances: Vec<WeightedInstance>,
    different_weights: bool,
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
        for config in instances {
            let name: Arc<str> = config.name.as_str().into();
            let circuits = Endpoint::ALL.map(|endpoint| Circuit::new(name.clone(), endpoint));
            let instance = Arc::new(Instance { config, circuits });
            for model in instance.config.upstream.models() {
                let by_endpoint = routes.entry(model.clone()).or_default();
                for endpoint in Endpoint::ALL.into_iter().filter(|endpoint| {
                    instance.config.protocols.contains(&endpoint.protocol())
                        && instance.config.upstream.url(*endpoint).is_some()
                }) {
                    by_endpoint[endpoint as usize]
                        .priorities
                        .entry(instance.config.upstream.priority)
                        .or_default()
                        .add(instance.clone(), instance.config.upstream.weight_for(model));
                }
            }
        }
        Ok(Self {
            routes: Arc::new(routes),
            policy: ResiliencePolicy::default(),
        })
    }

    pub fn with_resilience(mut self, policy: ResiliencePolicy) -> Self {
        self.policy = policy;
        self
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

    pub(crate) fn candidates(
        &self,
        endpoint: Endpoint,
        policy: ResiliencePolicy,
    ) -> impl Iterator<Item = &Instance> {
        self.priorities
            .values()
            .flat_map(move |group| group.candidates(endpoint, policy))
    }
}

impl RoundRobin {
    fn add(&mut self, instance: Arc<Instance>, weight: u16) {
        self.different_weights |= self
            .instances
            .first()
            .is_some_and(|first| first.weight != weight);
        self.instances.push(WeightedInstance { instance, weight });
        self.weights.get_mut().unwrap().push(WeightState {
            available: true,
            current: 0,
        });
    }

    fn candidates(
        &self,
        endpoint: Endpoint,
        policy: ResiliencePolicy,
    ) -> impl Iterator<Item = &Instance> {
        self.start(endpoint, policy)
            .into_iter()
            .flat_map(move |start| {
                self.instances[start..]
                    .iter()
                    .chain(&self.instances[..start])
                    .map(|target| target.instance.as_ref())
            })
    }

    fn start(&self, endpoint: Endpoint, policy: ResiliencePolicy) -> Option<usize> {
        if self.instances.len() == 1 {
            return Some(0);
        }
        if !self.different_weights && policy.consecutive_failures.is_none() {
            return Some(self.next.fetch_add(1, Ordering::Relaxed) % self.instances.len());
        }

        let mut weights = self.weights.lock().unwrap();
        let mut changed = false;
        for (target, state) in self.instances.iter().zip(weights.iter_mut()) {
            let available = target.instance.circuits[endpoint as usize].available(policy);
            changed |= state.available != available;
            state.available = available;
        }
        // Smooth weighted round-robin over the current healthy set.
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
        let (index, _) = best?;
        weights[index].current -= total;
        Some(index)
    }
}
