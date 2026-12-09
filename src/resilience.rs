use std::{
    num::{NonZeroU32, NonZeroUsize},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use serde::Serialize;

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
    model: Option<Arc<str>>,
    endpoint: Endpoint,
    active_recovery: bool,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    failures: u32,
    opened: Option<Instant>,
    probing: bool,
    generation: u64,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum CircuitState {
    Disabled,
    Available,
    Cooldown,
    AwaitingProbe,
    AwaitingRequest,
    Probing,
}

#[derive(Serialize)]
pub(crate) struct CircuitSnapshot {
    state: CircuitState,
    consecutive_failures: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    cooldown_remaining_secs: Option<u64>,
}

pub(crate) struct HealthAttempt(Option<Lease>);

struct Lease {
    circuit: Arc<Circuit>,
    threshold: u32,
    generation: u64,
    probe: bool,
}

impl Circuit {
    pub(crate) fn new(
        upstream: Arc<str>,
        model: Option<Arc<str>>,
        endpoint: Endpoint,
        active_recovery: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            upstream,
            model,
            endpoint,
            active_recovery,
            state: Mutex::new(State::default()),
        })
    }

    pub(crate) fn admit(self: &Arc<Self>, policy: ResiliencePolicy) -> Option<HealthAttempt> {
        self.admit_attempt(policy, false)
    }

    pub(crate) fn admit_recovery(
        self: &Arc<Self>,
        policy: ResiliencePolicy,
    ) -> Option<HealthAttempt> {
        self.admit_attempt(policy, true)
    }

    fn admit_attempt(
        self: &Arc<Self>,
        policy: ResiliencePolicy,
        recovery: bool,
    ) -> Option<HealthAttempt> {
        let Some(threshold) = policy.consecutive_failures else {
            return (!recovery).then_some(HealthAttempt(None));
        };
        let mut state = self.state.lock().unwrap();
        let probe = state.opened.is_some();
        if recovery != (probe && self.active_recovery) || !state.can_attempt(policy.cooldown) {
            return None;
        }
        state.probing = probe;
        Some(HealthAttempt(Some(Lease {
            circuit: self.clone(),
            threshold: threshold.get(),
            generation: state.generation,
            probe,
        })))
    }

    pub(crate) fn available(&self, policy: ResiliencePolicy) -> bool {
        if policy.consecutive_failures.is_none() {
            return true;
        }
        let state = self.state.lock().unwrap();
        (!self.active_recovery || state.opened.is_none()) && state.can_attempt(policy.cooldown)
    }

    pub(crate) fn snapshot(&self, policy: ResiliencePolicy) -> CircuitSnapshot {
        let state = self.state.lock().unwrap();
        let mut cooldown_remaining_secs = None;
        let phase = match (policy.consecutive_failures, state.opened) {
            (None, _) => CircuitState::Disabled,
            (_, None) => CircuitState::Available,
            (_, Some(_)) if state.probing => CircuitState::Probing,
            (_, Some(opened)) => {
                let remaining = policy.cooldown.saturating_sub(opened.elapsed());
                if remaining.is_zero() {
                    if self.active_recovery {
                        CircuitState::AwaitingProbe
                    } else {
                        CircuitState::AwaitingRequest
                    }
                } else {
                    cooldown_remaining_secs = Some(
                        remaining
                            .as_secs()
                            .saturating_add(u64::from(remaining.subsec_nanos() > 0)),
                    );
                    CircuitState::Cooldown
                }
            }
        };
        CircuitSnapshot {
            state: phase,
            consecutive_failures: state.failures,
            cooldown_remaining_secs,
        }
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
                tracing::info!(upstream = %lease.circuit.upstream, model = lease.circuit.model.as_deref(), protocol = ?lease.circuit.endpoint.protocol(), endpoint = lease.circuit.endpoint.name(), "Upstream returned to service");
            }
        } else {
            state.failures = state.failures.saturating_add(1);
            if lease.probe || state.failures >= lease.threshold {
                state.opened = Some(Instant::now());
                state.probing = false;
                state.generation = state.generation.wrapping_add(1);
                tracing::warn!(upstream = %lease.circuit.upstream, model = lease.circuit.model.as_deref(), protocol = ?lease.circuit.endpoint.protocol(), endpoint = lease.circuit.endpoint.name(), "Upstream temporarily removed from routing");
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
        let circuit = Circuit::new("example".into(), None, Endpoint::ChatCompletions, false);
        let policy = ResiliencePolicy {
            consecutive_failures: NonZeroU32::new(1),
            cooldown: Duration::ZERO,
            ..Default::default()
        };
        let stale = circuit.admit(policy).unwrap();
        circuit.admit(policy).unwrap().finish(false);
        assert_eq!(
            circuit.snapshot(policy).state,
            CircuitState::AwaitingRequest
        );
        let probe = circuit.admit(policy).unwrap();
        stale.finish(true);
        assert!(circuit.admit(policy).is_none());
        assert_eq!(circuit.snapshot(policy).state, CircuitState::Probing);
        drop(probe);
        circuit.admit(policy).unwrap().finish(true);
        assert_eq!(circuit.snapshot(policy).state, CircuitState::Available);
        let one = circuit.admit(policy);
        let two = circuit.admit(policy);
        assert!(one.is_some() && two.is_some());
    }

    #[test]
    fn active_health_snapshot_tracks_cooldown_probe_and_recovery() {
        let circuit = Circuit::new("example".into(), None, Endpoint::ChatCompletions, true);
        let disabled = ResiliencePolicy::default();
        assert_eq!(circuit.snapshot(disabled).state, CircuitState::Disabled);
        let policy = ResiliencePolicy {
            consecutive_failures: NonZeroU32::new(2),
            cooldown: Duration::ZERO,
            ..disabled
        };
        circuit.admit(policy).unwrap().finish(false);
        let below_threshold = circuit.snapshot(policy);
        assert_eq!(below_threshold.state, CircuitState::Available);
        assert_eq!(below_threshold.consecutive_failures, 1);
        circuit.admit(policy).unwrap().finish(false);
        let cooling = circuit.snapshot(ResiliencePolicy {
            cooldown: Duration::from_secs(30),
            ..policy
        });
        assert_eq!(cooling.state, CircuitState::Cooldown);
        assert_eq!(cooling.consecutive_failures, 2);
        assert!(cooling.cooldown_remaining_secs.is_some_and(|secs| secs > 0));
        assert_eq!(circuit.snapshot(policy).state, CircuitState::AwaitingProbe);
        assert!(!circuit.available(policy));
        let probe = circuit.admit_recovery(policy).unwrap();
        assert_eq!(circuit.snapshot(policy).state, CircuitState::Probing);
        probe.finish(true);
        let recovered = circuit.snapshot(policy);
        assert_eq!(recovered.state, CircuitState::Available);
        assert_eq!(recovered.consecutive_failures, 0);
        assert_eq!(recovered.cooldown_remaining_secs, None);
        assert!(circuit.available(policy));
    }
}
