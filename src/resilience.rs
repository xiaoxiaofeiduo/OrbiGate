use std::{
    num::{NonZeroU32, NonZeroUsize},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use crate::upstream::Endpoint;

#[derive(Clone, Copy)]
pub struct ResiliencePolicy {
    pub max_attempts: NonZeroUsize,
    pub consecutive_failures: Option<NonZeroU32>,
    pub cooldown: Duration,
}

impl Default for ResiliencePolicy {
    fn default() -> Self {
        Self {
            max_attempts: NonZeroUsize::MIN,
            consecutive_failures: None,
            cooldown: Duration::from_secs(30),
        }
    }
}

pub(crate) struct Circuit {
    upstream: Arc<str>,
    endpoint: Endpoint,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    failures: u32,
    opened: Option<Instant>,
    probing: bool,
    generation: u64,
}

pub(crate) struct HealthAttempt(Option<Lease>);

struct Lease {
    circuit: Arc<Circuit>,
    threshold: u32,
    generation: u64,
    probe: bool,
}

impl Circuit {
    pub(crate) fn new(upstream: Arc<str>, endpoint: Endpoint) -> Arc<Self> {
        Arc::new(Self {
            upstream,
            endpoint,
            state: Mutex::new(State::default()),
        })
    }

    pub(crate) fn admit(self: &Arc<Self>, policy: ResiliencePolicy) -> Option<HealthAttempt> {
        let Some(threshold) = policy.consecutive_failures else {
            return Some(HealthAttempt(None));
        };
        let mut state = self.state.lock().unwrap();
        if !state.can_attempt(policy.cooldown) {
            return None;
        }
        let probe = state.opened.is_some();
        state.probing = probe;
        Some(HealthAttempt(Some(Lease {
            circuit: self.clone(),
            threshold: threshold.get(),
            generation: state.generation,
            probe,
        })))
    }

    pub(crate) fn available(&self, policy: ResiliencePolicy) -> bool {
        policy.consecutive_failures.is_none()
            || self.state.lock().unwrap().can_attempt(policy.cooldown)
    }
}

impl State {
    fn can_attempt(&self, cooldown: Duration) -> bool {
        self.opened
            .is_none_or(|opened| !self.probing && opened.elapsed() >= cooldown)
    }
}

impl HealthAttempt {
    pub(crate) fn finish(mut self, healthy: bool) {
        let Some(lease) = self.0.take() else { return };
        let mut state = lease.circuit.state.lock().unwrap();
        // In-flight requests from before ejection cannot change the current circuit.
        if state.generation != lease.generation {
            return;
        }
        if healthy {
            state.failures = 0;
            if lease.probe {
                state.opened = None;
                state.probing = false;
                state.generation = state.generation.wrapping_add(1);
                tracing::info!(upstream = %lease.circuit.upstream, protocol = ?lease.circuit.endpoint.protocol(), endpoint = lease.circuit.endpoint.name(), "Upstream returned to service");
            }
        } else {
            state.failures = state.failures.saturating_add(1);
            if lease.probe || state.failures >= lease.threshold {
                state.opened = Some(Instant::now());
                state.probing = false;
                state.generation = state.generation.wrapping_add(1);
                tracing::warn!(upstream = %lease.circuit.upstream, protocol = ?lease.circuit.endpoint.protocol(), endpoint = lease.circuit.endpoint.name(), "Upstream temporarily removed from routing");
            }
        }
    }
}

impl Drop for HealthAttempt {
    fn drop(&mut self) {
        if let Some(lease) = self.0.as_ref().filter(|lease| lease.probe) {
            let mut state = lease.circuit.state.lock().unwrap();
            if state.generation == lease.generation {
                state.probing = false;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permits_only_one_recovery_probe_and_ignores_stale_results() {
        let circuit = Circuit::new("example".into(), Endpoint::ChatCompletions);
        let policy = ResiliencePolicy {
            consecutive_failures: NonZeroU32::new(1),
            cooldown: Duration::ZERO,
            ..Default::default()
        };
        let stale = circuit.admit(policy).unwrap();
        circuit.admit(policy).unwrap().finish(false);
        let probe = circuit.admit(policy).unwrap();
        stale.finish(true);
        assert!(circuit.admit(policy).is_none());
        drop(probe);
        circuit.admit(policy).unwrap().finish(true);
        let one = circuit.admit(policy);
        let two = circuit.admit(policy);
        assert!(one.is_some() && two.is_some());
    }
}
