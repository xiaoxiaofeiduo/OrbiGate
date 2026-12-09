use std::{
    collections::{BTreeMap, HashSet},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

use crate::{Protocol, Upstream};

pub struct UpstreamInstance {
    pub name: String,
    pub upstream: Upstream,
    pub protocols: Vec<Protocol>,
}

#[derive(Clone)]
pub struct UpstreamPool(Arc<BTreeMap<String, [RoundRobin; Protocol::ALL.len()]>>);

#[derive(Default)]
pub(crate) struct RoundRobin {
    instances: Vec<Arc<UpstreamInstance>>,
    next: AtomicUsize,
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

        let mut routes = BTreeMap::<String, [RoundRobin; Protocol::ALL.len()]>::new();
        for instance in instances {
            let instance = Arc::new(instance);
            for model in instance.upstream.models() {
                let by_protocol = routes.entry(model.clone()).or_default();
                for &protocol in &instance.protocols {
                    by_protocol[protocol as usize]
                        .instances
                        .push(instance.clone());
                }
            }
        }
        Ok(Self(Arc::new(routes)))
    }

    pub(crate) fn single(upstream: Upstream) -> Self {
        Self::new(vec![UpstreamInstance {
            name: "default".into(),
            upstream,
            protocols: Protocol::ALL.to_vec(),
        }])
        .expect("default instance and protocol list are valid")
    }

    pub(crate) fn models(&self) -> impl Iterator<Item = &str> {
        self.0.keys().map(String::as_str)
    }

    pub(crate) fn routes_for(&self, model: &str) -> Option<&[RoundRobin; Protocol::ALL.len()]> {
        self.0.get(model)
    }
}

impl RoundRobin {
    pub(crate) fn select(&self) -> Option<&UpstreamInstance> {
        if self.instances.is_empty() {
            return None;
        }
        let index = self.next.fetch_add(1, Ordering::Relaxed) % self.instances.len();
        Some(&self.instances[index])
    }
}
