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

#[derive(Clone, Default, Deserialize, Serialize)]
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
}

struct Window {
    start: Instant,
    used: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrafficDenied {
    Rate,
    Concurrency,
    ModelRate,
    ModelConcurrency,
    TenantRate,
    TenantConcurrency,
    Unavailable,
}

pub(crate) struct LocalPermits {
    client: Arc<Mutex<Counters>>,
    model: Option<Arc<Mutex<Counters>>>,
}

pub(crate) enum Permits {
    Local { _permits: LocalPermits },
    Cluster(ClusterPermit),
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

    pub(crate) fn active_requests(&self) -> usize {
        self.counters.lock().unwrap().active
    }

    pub(crate) fn concurrency_available(&self) -> bool {
        self.limits
            .max_concurrent_requests
            .is_none_or(|limit| self.active_requests() < limit.get())
    }

    pub(crate) fn enter(&self, model: Option<&Self>) -> Result<LocalPermits, TrafficDenied> {
        // Keep the lock order client then model. Charge both scopes only after both pass.
        let mut client_counts = self.counters.lock().unwrap();
        let mut model_counts = model.map(|traffic| traffic.counters.lock().unwrap());
        let now = Instant::now();
        if client_counts.at_concurrency_limit(&self.limits) {
            return Err(TrafficDenied::Concurrency);
        }
        if let Some((model, counts)) = model.zip(model_counts.as_deref()) {
            if counts.at_concurrency_limit(&model.limits) {
                return Err(TrafficDenied::ModelConcurrency);
            }
        }
        if client_counts.at_rate_limit(&self.limits, now) {
            return Err(TrafficDenied::Rate);
        }
        if let Some((model, counts)) = model.zip(model_counts.as_deref()) {
            if counts.at_rate_limit(&model.limits, now) {
                return Err(TrafficDenied::ModelRate);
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
    fn at_concurrency_limit(&self, limits: &ClientLimits) -> bool {
        limits
            .max_concurrent_requests
            .is_some_and(|limit| self.active >= limit.get())
    }

    fn at_rate_limit(&self, limits: &ClientLimits, now: Instant) -> bool {
        limits
            .requests_per_second
            .zip(self.window.as_ref())
            .is_some_and(|(limit, window)| {
                window.current(now) && window.used >= u64::from(limit.get())
            })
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
        if let Some(Permits::Cluster(lease)) = &mut self.permits {
            if lease.poll_expired(context).is_ready() {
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
    pub(crate) async fn expired(permits: &mut Option<Self>) {
        match permits {
            Some(Self::Cluster(permit)) => std::future::poll_fn(|cx| permit.poll_expired(cx)).await,
            _ => std::future::pending::<()>().await,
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
            Err(TrafficDenied::Concurrency)
        ));
        drop(first);
        assert!(matches!(
            client.enter(Some(&model)),
            Err(TrafficDenied::ModelConcurrency)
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
            Err(TrafficDenied::ModelRate)
        ));
        assert!(new_client.enter(None).is_ok());
        assert!(matches!(new_client.enter(None), Err(TrafficDenied::Rate)));
    }
}
