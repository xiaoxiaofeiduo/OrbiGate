use std::{
    collections::{BTreeMap, HashSet},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

use crate::{
    resilience::{Circuit, HealthAttempt},
    Protocol, ResiliencePolicy, Upstream,
};

pub struct UpstreamInstance {
    pub name: String,
    pub upstream: Upstream,
    pub protocols: Vec<Protocol>,
}

#[derive(Clone)]
pub struct UpstreamPool {
    routes: Arc<BTreeMap<String, [Route; Protocol::ALL.len()]>>,
    pub(crate) policy: ResiliencePolicy,
}

#[derive(Default)]
pub(crate) struct Route {
    priorities: BTreeMap<u16, RoundRobin>,
}

#[derive(Default)]
pub(crate) struct RoundRobin {
    instances: Vec<Arc<Instance>>,
    next: AtomicUsize,
}

pub(crate) struct Instance {
    pub(crate) config: UpstreamInstance,
    circuits: [Arc<Circuit>; Protocol::ALL.len()],
}

impl Instance {
    pub(crate) fn admit(
        &self,
        protocol: Protocol,
        policy: ResiliencePolicy,
    ) -> Option<HealthAttempt> {
        self.circuits[protocol as usize].admit(policy)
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

        let mut routes = BTreeMap::<String, [Route; Protocol::ALL.len()]>::new();
        for config in instances {
            let name: Arc<str> = config.name.as_str().into();
            let circuits = Protocol::ALL.map(|protocol| Circuit::new(name.clone(), protocol));
            let instance = Arc::new(Instance { config, circuits });
            for model in instance.config.upstream.models() {
                let by_protocol = routes.entry(model.clone()).or_default();
                for &protocol in &instance.config.protocols {
                    by_protocol[protocol as usize]
                        .priorities
                        .entry(instance.config.upstream.priority)
                        .or_default()
                        .instances
                        .push(instance.clone());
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

    pub(crate) fn routes_for(&self, model: &str) -> Option<&[Route; Protocol::ALL.len()]> {
        self.routes.get(model)
    }
}

impl Route {
    pub(crate) fn is_empty(&self) -> bool {
        self.priorities.is_empty()
    }

    pub(crate) fn candidates(&self) -> impl Iterator<Item = &Instance> {
        self.priorities.values().flat_map(RoundRobin::candidates)
    }
}

impl RoundRobin {
    fn candidates(&self) -> impl Iterator<Item = &Instance> {
        let start = self.next.fetch_add(1, Ordering::Relaxed) % self.instances.len();
        self.instances[start..]
            .iter()
            .chain(&self.instances[..start])
            .map(Arc::as_ref)
    }
}
