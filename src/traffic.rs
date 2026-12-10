use std::{
    collections::BTreeMap,
    num::{NonZeroU32, NonZeroUsize},
    pin::Pin,
    sync::{Arc, Mutex, Weak},
    task::{Context, Poll},
    time::{Duration, Instant},
};

use axum::{
    body::{Body, Bytes},
    response::Response,
};
use http_body::{Body as HttpBody, Frame, SizeHint};
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;

use crate::{cluster_traffic::ClusterPermit, observe::Observation};

pub(crate) const TRAFFIC_STATE_UNAVAILABLE: &str = "traffic_state_unavailable";

#[derive(Clone, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ClientLimits {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requests_per_second: Option<NonZeroU32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_concurrent_requests: Option<NonZeroUsize>,
}

impl ClientLimits {
    pub fn is_empty(&self) -> bool {
        self.requests_per_second.is_none() && self.max_concurrent_requests.is_none()
    }

    pub fn validate(&self) -> Result<(), String> {
        if self
            .max_concurrent_requests
            .is_some_and(|limit| limit.get() > Semaphore::MAX_PERMITS)
        {
            return Err("max_concurrent_requests exceeds the supported permit count".into());
        }
        Ok(())
    }
}

#[derive(Clone, Default)]
pub(crate) struct Traffic {
    limits: ClientLimits,
    counters: Arc<Mutex<Counters>>,
    respect_upstream_retry_after: bool,
}

/// Reuses node-local counters across published configuration revisions.
#[derive(Default)]
pub struct TrafficRegistry {
    scopes: BTreeMap<(String, Option<String>), Weak<Mutex<Counters>>>,
}

#[derive(Default)]
struct Counters {
    active: usize,
    window: Option<Window>,
    upstream_suspended: bool,
    upstream_retry_at: Option<Instant>,
    upstream_model_retry_at: BTreeMap<String, Instant>,
}

struct Window {
    start: Instant,
    used: u64,
}

#[derive(Serialize)]
pub(crate) struct TrafficUsage {
    active_requests: usize,
    requests_in_window: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrafficDenied {
    Rate,
    Concurrency,
    ModelRate,
    ModelConcurrency,
    TenantRate,
    TenantConcurrency,
    TenantModelRate,
    TenantModelConcurrency,
    GlobalModelRate,
    GlobalModelConcurrency,
    UpstreamCooldown(u64),
    Unavailable,
}

#[derive(Debug, PartialEq, Eq)]
pub struct TrafficRejection {
    pub reason: TrafficDenied,
    /// The observed count and configured limit from the same admission decision.
    pub occupancy: Option<(u64, u64)>,
}

impl TrafficRejection {
    pub fn at_limit(reason: TrafficDenied, used: u64, limit: u64) -> Self {
        Self {
            reason,
            occupancy: Some((used, limit)),
        }
    }
}

impl From<TrafficDenied> for TrafficRejection {
    fn from(reason: TrafficDenied) -> Self {
        Self {
            reason,
            occupancy: None,
        }
    }
}

pub(crate) enum UpstreamAdmission {
    Suspended,
    Busy,
    RateLimited,
    ModelBusy,
    ModelRateLimited,
    Cooldown(u64),
    Unavailable,
}

pub(crate) struct LocalPermits {
    client: Arc<Mutex<Counters>>,
    model: Option<Arc<Mutex<Counters>>>,
}

pub(crate) enum Permits {
    Local {
        _permits: LocalPermits,
    },
    Cluster(ClusterPermit),
    SharedUpstream {
        _local: LocalPermits,
        lease: ClusterPermit,
    },
}

impl TrafficRegistry {
    pub(crate) fn prune(&mut self) {
        // Old scopes are kept only while an old router or a live response still uses them.
        self.scopes
            .retain(|_, counters| counters.strong_count() > 0);
    }

    pub(crate) fn attach(&mut self, client: &str, model: Option<&str>, traffic: &mut Traffic) {
        let scope = (client.to_owned(), model.map(str::to_owned));
        let previous = self.scopes.entry(scope).or_default();
        if let Some(counters) = previous.upgrade() {
            traffic.counters = counters;
        } else {
            *previous = Arc::downgrade(&traffic.counters);
        }
    }
}

impl Traffic {
    pub(crate) fn new(limits: ClientLimits) -> Result<Self, String> {
        limits.validate()?;
        Ok(Self {
            limits,
            ..Self::default()
        })
    }

    pub(crate) fn limits(&self) -> &ClientLimits {
        &self.limits
    }

    pub(crate) fn upstream_status(&self) -> (bool, usize) {
        let counts = self.counters.lock().unwrap();
        (counts.upstream_suspended, counts.active)
    }

    pub(crate) fn with_upstream_retry_after(mut self, enabled: bool) -> Self {
        self.respect_upstream_retry_after = enabled;
        self
    }

    pub(crate) fn upstream_available(&self, cooldown_model: Option<&str>, model: &Self) -> bool {
        let counts = self.counters.lock().unwrap();
        let per_model = model.counters.lock().unwrap();
        let now = Instant::now();
        !counts.upstream_suspended
            && !counts.at_concurrency_limit(&self.limits)
            && !counts.at_rate_limit(&self.limits, now)
            && !per_model.at_concurrency_limit(&model.limits)
            && !per_model.at_rate_limit(&model.limits, now)
            && (!self.respect_upstream_retry_after
                || counts.upstream_retry_after(cooldown_model).is_none())
    }

    pub(crate) fn requests_in_window(&self) -> u64 {
        self.counters
            .lock()
            .unwrap()
            .requests_in_window(Instant::now())
    }

    pub(crate) fn usage(&self) -> TrafficUsage {
        self.counters.lock().unwrap().usage(Instant::now())
    }

    pub(crate) fn client_model_usage(&self, model: &Self) -> (TrafficUsage, TrafficUsage) {
        // Take both readings under the same locks used for admission.
        let client = self.counters.lock().unwrap();
        let model = model.counters.lock().unwrap();
        let now = Instant::now();
        (client.usage(now), model.usage(now))
    }

    pub(crate) fn upstream_retry_after(&self) -> Option<u64> {
        if self.respect_upstream_retry_after {
            self.counters.lock().unwrap().upstream_retry_after(None)
        } else {
            None
        }
    }

    pub(crate) fn upstream_model_cooldowns(&self) -> BTreeMap<String, u64> {
        let now = Instant::now();
        self.counters
            .lock()
            .unwrap()
            .upstream_model_retry_at
            .iter()
            .filter_map(|(model, &until)| {
                retry_seconds(until, now).map(|seconds| (model.clone(), seconds))
            })
            .collect()
    }

    pub(crate) fn extend_upstream_cooldown(&self, provider_model: Option<&str>, delay: Duration) {
        if !delay.is_zero() {
            let now = Instant::now();
            let until = now + delay;
            let mut counts = self.counters.lock().unwrap();
            if let Some(model) = provider_model {
                let cooldowns = &mut counts.upstream_model_retry_at;
                cooldowns.retain(|_, time| *time > now);
                let retry_at = cooldowns.entry(model.into()).or_insert(until);
                *retry_at = (*retry_at).max(until);
            } else {
                counts.upstream_retry_at = counts.upstream_retry_at.max(Some(until));
            }
        }
    }

    pub(crate) fn set_upstream_suspended(&self, suspended: bool) {
        self.counters.lock().unwrap().upstream_suspended = suspended;
    }

    pub(crate) fn enter_upstream(
        &self,
        count_locally: bool,
        cooldown_model: Option<&str>,
        model: &Self,
    ) -> Result<LocalPermits, UpstreamAdmission> {
        let mut counts = self.counters.lock().unwrap();
        if counts.upstream_suspended {
            return Err(UpstreamAdmission::Suspended);
        }
        if self.respect_upstream_retry_after {
            if let Some(seconds) = counts.upstream_retry_after(cooldown_model) {
                return Err(UpstreamAdmission::Cooldown(seconds));
            }
        }
        if counts.at_concurrency_limit(&self.limits) {
            return Err(UpstreamAdmission::Busy);
        }
        let mut per_model = model.counters.lock().unwrap();
        if per_model.at_concurrency_limit(&model.limits) {
            return Err(UpstreamAdmission::ModelBusy);
        }
        if count_locally {
            let now = Instant::now();
            if counts.at_rate_limit(&self.limits, now) {
                return Err(UpstreamAdmission::RateLimited);
            }
            if per_model.at_rate_limit(&model.limits, now) {
                return Err(UpstreamAdmission::ModelRateLimited);
            }
            counts.record_admission(now);
            per_model.record_admission(now);
        } else {
            counts.active += 1;
            per_model.active += 1;
        }
        Ok(LocalPermits {
            client: self.counters.clone(),
            model: Some(model.counters.clone()),
        })
    }

    pub(crate) fn enter(&self, model: Option<&Self>) -> Result<LocalPermits, TrafficRejection> {
        // Keep the lock order client then model. Charge both scopes only after both pass.
        let mut client_counts = self.counters.lock().unwrap();
        let mut model_counts = model.map(|traffic| traffic.counters.lock().unwrap());
        let now = Instant::now();
        if let Some(error) =
            client_counts.concurrency_denial(&self.limits, TrafficDenied::Concurrency)
        {
            return Err(error);
        }
        if let Some((model, counts)) = model.zip(model_counts.as_deref()) {
            if let Some(error) =
                counts.concurrency_denial(&model.limits, TrafficDenied::ModelConcurrency)
            {
                return Err(error);
            }
        }
        if let Some(error) = client_counts.rate_denial(&self.limits, now, TrafficDenied::Rate) {
            return Err(error);
        }
        if let Some((model, counts)) = model.zip(model_counts.as_deref()) {
            if let Some(error) = counts.rate_denial(&model.limits, now, TrafficDenied::ModelRate) {
                return Err(error);
            }
        }
        client_counts.record_admission(now);
        if let Some(counts) = model_counts.as_deref_mut() {
            counts.record_admission(now);
        }
        Ok(LocalPermits {
            client: self.counters.clone(),
            model: model.map(|traffic| traffic.counters.clone()),
        })
    }
}

impl Counters {
    fn requests_in_window(&self, now: Instant) -> u64 {
        self.window
            .as_ref()
            .filter(|window| window.current(now))
            .map_or(0, |window| window.used)
    }

    fn usage(&self, now: Instant) -> TrafficUsage {
        TrafficUsage {
            active_requests: self.active,
            requests_in_window: self.requests_in_window(now),
        }
    }

    fn upstream_retry_after(&self, provider_model: Option<&str>) -> Option<u64> {
        let model_retry_at = provider_model
            .and_then(|model| self.upstream_model_retry_at.get(model))
            .copied();
        retry_seconds(self.upstream_retry_at.max(model_retry_at)?, Instant::now())
    }

    fn at_concurrency_limit(&self, limits: &ClientLimits) -> bool {
        self.concurrency_denial(limits, TrafficDenied::Concurrency)
            .is_some()
    }

    fn concurrency_denial(
        &self,
        limits: &ClientLimits,
        reason: TrafficDenied,
    ) -> Option<TrafficRejection> {
        let limit = limits.max_concurrent_requests?.get();
        (self.active >= limit)
            .then(|| TrafficRejection::at_limit(reason, self.active as u64, limit as u64))
    }

    fn at_rate_limit(&self, limits: &ClientLimits, now: Instant) -> bool {
        self.rate_denial(limits, now, TrafficDenied::Rate).is_some()
    }

    fn rate_denial(
        &self,
        limits: &ClientLimits,
        now: Instant,
        reason: TrafficDenied,
    ) -> Option<TrafficRejection> {
        let limit = u64::from(limits.requests_per_second?.get());
        let used = self.requests_in_window(now);
        (used >= limit).then(|| TrafficRejection::at_limit(reason, used, limit))
    }

    fn record_admission(&mut self, now: Instant) {
        self.active += 1;
        match &mut self.window {
            Some(window) if window.current(now) => window.used += 1,
            _ => {
                self.window = Some(Window {
                    start: now,
                    used: 1,
                })
            }
        }
    }
}

fn retry_seconds(until: Instant, now: Instant) -> Option<u64> {
    let remaining = until.checked_duration_since(now)?;
    (!remaining.is_zero()).then(|| remaining.as_secs() + u64::from(remaining.subsec_nanos() > 0))
}

impl Window {
    fn current(&self, now: Instant) -> bool {
        now.duration_since(self.start) < Duration::from_secs(1)
    }
}

impl Drop for LocalPermits {
    fn drop(&mut self) {
        let mut client = self.client.lock().unwrap();
        if let Some(model) = &self.model {
            model.lock().unwrap().active -= 1;
        }
        client.active -= 1;
    }
}

pub(crate) fn hold(
    response: Response,
    permits: Option<Permits>,
    observation: Option<Observation>,
) -> Response {
    let Some(permits) = permits else {
        return response;
    };
    let (parts, body) = response.into_parts();
    if body.is_end_stream() {
        return Response::from_parts(parts, body);
    }
    Response::from_parts(
        parts,
        Body::new(PermittedBody {
            body,
            permits: Some(permits),
            observation,
        }),
    )
}

struct PermittedBody {
    body: Body,
    permits: Option<Permits>,
    observation: Option<Observation>,
}

impl HttpBody for PermittedBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        if let Some(permits) = &mut self.permits {
            if permits.poll_expired(context).is_ready() {
                if let Some(observation) = &self.observation {
                    observation.outcome(TRAFFIC_STATE_UNAVAILABLE);
                }
                self.body = Body::empty();
                self.permits.take();
                return Poll::Ready(Some(Err(axum::Error::new(std::io::Error::other(
                    "cluster traffic lease expired",
                )))));
            }
        }
        let frame = Pin::new(&mut self.body).poll_frame(context);
        if matches!(frame, Poll::Ready(None | Some(Err(_)))) || self.body.is_end_stream() {
            self.permits.take();
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

impl Permits {
    fn poll_expired(&mut self, context: &mut Context<'_>) -> Poll<()> {
        match self {
            Self::Cluster(lease) | Self::SharedUpstream { lease, .. } => {
                lease.poll_expired(context)
            }
            Self::Local { .. } => Poll::Pending,
        }
    }

    pub(crate) async fn expired(permits: &mut Option<Self>) {
        match permits {
            Some(permits) => std::future::poll_fn(|cx| permits.poll_expired(cx)).await,
            None => std::future::pending::<()>().await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tightening_concurrency_counts_responses_from_an_earlier_policy() {
        let mut registry = TrafficRegistry::default();
        let mut client = Traffic::default();
        let mut model = Traffic::default();
        registry.attach("app", None, &mut client);
        registry.attach("app", Some("chat"), &mut model);
        let first = client.enter(Some(&model)).ok().unwrap();
        let second = client.enter(Some(&model)).ok().unwrap();
        drop(client);
        drop(model);
        registry.prune();

        let mut client = Traffic::new(ClientLimits {
            max_concurrent_requests: NonZeroUsize::new(2),
            ..Default::default()
        })
        .unwrap();
        let mut model = Traffic::new(ClientLimits {
            max_concurrent_requests: NonZeroUsize::new(1),
            ..Default::default()
        })
        .unwrap();
        registry.attach("app", None, &mut client);
        registry.attach("app", Some("chat"), &mut model);
        assert!(matches!(
            client.enter(Some(&model)),
            Err(TrafficRejection {
                reason: TrafficDenied::Concurrency,
                occupancy: Some((2, 2))
            })
        ));
        drop(first);
        assert!(matches!(
            client.enter(Some(&model)),
            Err(TrafficRejection {
                reason: TrafficDenied::ModelConcurrency,
                occupancy: Some((1, 1))
            })
        ));
        drop(second);
        assert!(client.enter(Some(&model)).is_ok());
    }

    #[test]
    fn new_rate_limit_uses_existing_window_and_rejected_model_does_not_charge_client() {
        let mut registry = TrafficRegistry::default();
        let mut client = Traffic::default();
        let mut model = Traffic::default();
        registry.attach("app", None, &mut client);
        registry.attach("app", Some("chat"), &mut model);
        drop(client.enter(Some(&model)).ok().unwrap());

        let mut new_client = Traffic::new(ClientLimits {
            requests_per_second: NonZeroU32::new(2),
            ..Default::default()
        })
        .unwrap();
        let mut new_model = Traffic::new(ClientLimits {
            requests_per_second: NonZeroU32::new(1),
            ..Default::default()
        })
        .unwrap();
        registry.attach("app", None, &mut new_client);
        registry.attach("app", Some("chat"), &mut new_model);
        assert!(matches!(
            new_client.enter(Some(&new_model)),
            Err(TrafficRejection {
                reason: TrafficDenied::ModelRate,
                occupancy: Some((1, 1))
            })
        ));
        assert!(new_client.enter(None).is_ok());
        assert!(matches!(
            new_client.enter(None),
            Err(TrafficRejection {
                reason: TrafficDenied::Rate,
                occupancy: Some((2, 2))
            })
        ));
    }
}
