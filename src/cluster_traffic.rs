use std::{
    future::Future,
    num::{NonZeroU32, NonZeroUsize},
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};

use futures_util::future::BoxFuture;
use tokio::{
    sync::oneshot,
    time::{sleep_until, timeout, timeout_at, Instant},
};
use uuid::Uuid;

use crate::{ClientLimits, TrafficDenied, TrafficRejection};

pub const CLUSTER_LEASE_SECONDS: i32 = 30;
const LEASE_DURATION: Duration = Duration::from_secs(CLUSTER_LEASE_SECONDS as u64);
const RENEW_AFTER: Duration = Duration::from_secs(10);
const RETRY_AFTER: Duration = Duration::from_secs(1);
const ADMISSION_TIMEOUT: Duration = Duration::from_secs(2);

pub struct ClusterAdmission<'a> {
    pub id: Uuid,
    pub client: &'a str,
    pub model: &'a str,
    pub revision: i64,
    pub client_limits: &'a ClientLimits,
    pub model_limits: Option<&'a ClientLimits>,
    /// The tenant and its shared limits, when the client has a tenant.
    pub tenant: Option<(&'a str, &'a ClientLimits)>,
}

pub struct UpstreamClusterAdmission<'a> {
    pub id: Uuid,
    pub upstream: &'a str,
    pub provider_model: &'a str,
    pub revision: i64,
    pub instance_limits: ClientLimits,
    pub model_limits: &'a ClientLimits,
    pub retry_after: bool,
    pub retry_after_by_model: bool,
}

pub trait ClusterTrafficStore: Send + Sync {
    /// Read the published routing revision for a node that requires current policies.
    fn published_config_revision(&self) -> BoxFuture<'_, Result<i64, TrafficDenied>> {
        Box::pin(async { Err(TrafficDenied::Unavailable) })
    }

    fn admit<'a>(
        &'a self,
        request: ClusterAdmission<'a>,
    ) -> BoxFuture<'a, Result<(), TrafficDenied>>;

    /// Report limit occupancy when the store can return it from the admission decision.
    fn admit_with_details<'a>(
        &'a self,
        request: ClusterAdmission<'a>,
    ) -> BoxFuture<'a, Result<(), TrafficRejection>> {
        Box::pin(async move { self.admit(request).await.map_err(TrafficRejection::from) })
    }

    fn renew<'a>(&'a self, id: Uuid, client: &'a str)
        -> BoxFuture<'a, Result<bool, TrafficDenied>>;
    fn release(&self, id: Uuid) -> BoxFuture<'_, ()>;

    fn admit_upstream<'a>(
        &'a self,
        _id: Uuid,
        _upstream: &'a str,
        _revision: i64,
        _max_concurrent: Option<NonZeroUsize>,
    ) -> BoxFuture<'a, Result<(), TrafficDenied>> {
        Box::pin(async { Err(TrafficDenied::Unavailable) })
    }

    fn renew_upstream<'a>(
        &'a self,
        _id: Uuid,
        _upstream: &'a str,
    ) -> BoxFuture<'a, Result<bool, TrafficDenied>> {
        Box::pin(async { Err(TrafficDenied::Unavailable) })
    }

    fn admit_upstream_with_rate<'a>(
        &'a self,
        id: Uuid,
        upstream: &'a str,
        revision: i64,
        max_concurrent: Option<NonZeroUsize>,
        requests_per_second: Option<NonZeroU32>,
    ) -> BoxFuture<'a, Result<(), TrafficDenied>> {
        if requests_per_second.is_some() {
            Box::pin(async { Err(TrafficDenied::Unavailable) })
        } else {
            self.admit_upstream(id, upstream, revision, max_concurrent)
        }
    }

    fn release_upstream(&self, _id: Uuid) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    fn admit_upstream_with_cooldown<'a>(
        &'a self,
        _id: Uuid,
        _upstream: &'a str,
        _revision: i64,
        _max_concurrent: Option<NonZeroUsize>,
        _requests_per_second: Option<NonZeroU32>,
    ) -> BoxFuture<'a, Result<(), TrafficDenied>> {
        Box::pin(async { Err(TrafficDenied::Unavailable) })
    }

    fn defer_upstream<'a>(
        &'a self,
        _upstream: &'a str,
        _delay: Duration,
    ) -> BoxFuture<'a, Result<(), TrafficDenied>> {
        Box::pin(async { Err(TrafficDenied::Unavailable) })
    }

    fn admit_upstream_with_model_cooldown<'a>(
        &'a self,
        _id: Uuid,
        _upstream: &'a str,
        _provider_model: &'a str,
        _revision: i64,
        _max_concurrent: Option<NonZeroUsize>,
        _requests_per_second: Option<NonZeroU32>,
    ) -> BoxFuture<'a, Result<(), TrafficDenied>> {
        Box::pin(async { Err(TrafficDenied::Unavailable) })
    }

    fn defer_upstream_model<'a>(
        &'a self,
        _upstream: &'a str,
        _provider_model: &'a str,
        _delay: Duration,
    ) -> BoxFuture<'a, Result<(), TrafficDenied>> {
        Box::pin(async { Err(TrafficDenied::Unavailable) })
    }

    /// Admits one attempt under the instance and provider-model limits together.
    fn admit_upstream_scoped<'a>(
        &'a self,
        request: UpstreamClusterAdmission<'a>,
    ) -> BoxFuture<'a, Result<(), TrafficDenied>> {
        if !request.model_limits.is_empty() {
            return Box::pin(async { Err(TrafficDenied::Unavailable) });
        }
        let UpstreamClusterAdmission {
            id,
            upstream,
            provider_model,
            revision,
            instance_limits,
            retry_after,
            retry_after_by_model,
            ..
        } = request;
        let ClientLimits {
            max_concurrent_requests,
            requests_per_second,
        } = instance_limits;
        match (retry_after, retry_after_by_model) {
            (true, true) => self.admit_upstream_with_model_cooldown(
                id,
                upstream,
                provider_model,
                revision,
                max_concurrent_requests,
                requests_per_second,
            ),
            (true, false) => self.admit_upstream_with_cooldown(
                id,
                upstream,
                revision,
                max_concurrent_requests,
                requests_per_second,
            ),
            (false, _) => self.admit_upstream_with_rate(
                id,
                upstream,
                revision,
                max_concurrent_requests,
                requests_per_second,
            ),
        }
    }
}

enum LeaseScope {
    Client(String),
    Upstream(String),
}

pub(crate) struct ClusterPermit {
    deadline: Arc<Mutex<Instant>>,
    expired: oneshot::Receiver<()>,
    _stop: oneshot::Sender<()>,
}

impl ClusterPermit {
    pub(crate) async fn acquire(
        store: &Arc<dyn ClusterTrafficStore>,
        request: ClusterAdmission<'_>,
    ) -> Result<Self, TrafficRejection> {
        let id = request.id;
        let scope = LeaseScope::Client(request.client.to_owned());
        let started = Instant::now();
        timeout(ADMISSION_TIMEOUT, store.admit_with_details(request))
            .await
            .map_err(|_| TrafficDenied::Unavailable)??;
        Ok(Self::start(store, id, scope, started))
    }

    pub(crate) async fn acquire_upstream(
        store: &Arc<dyn ClusterTrafficStore>,
        request: UpstreamClusterAdmission<'_>,
    ) -> Result<Self, TrafficDenied> {
        let id = request.id;
        let scope = LeaseScope::Upstream(request.upstream.to_owned());
        let started = Instant::now();
        timeout(ADMISSION_TIMEOUT, store.admit_upstream_scoped(request))
            .await
            .map_err(|_| TrafficDenied::Unavailable)??;
        Ok(Self::start(store, id, scope, started))
    }

    fn start(
        store: &Arc<dyn ClusterTrafficStore>,
        id: Uuid,
        scope: LeaseScope,
        started: Instant,
    ) -> Self {
        let (stop, stopped) = oneshot::channel();
        let (lose, expired) = oneshot::channel();
        let deadline = Arc::new(Mutex::new(started + LEASE_DURATION));
        tokio::spawn(maintain(
            store.clone(),
            id,
            scope,
            deadline.clone(),
            started + RENEW_AFTER,
            stopped,
            lose,
        ));
        Self {
            deadline,
            expired,
            _stop: stop,
        }
    }

    pub(crate) fn poll_expired(&mut self, context: &mut Context<'_>) -> Poll<()> {
        if Instant::now() >= *self.deadline.lock().unwrap() {
            return Poll::Ready(());
        }
        Pin::new(&mut self.expired).poll(context).map(|_| ())
    }
}

async fn maintain(
    store: Arc<dyn ClusterTrafficStore>,
    id: Uuid,
    scope: LeaseScope,
    deadline: Arc<Mutex<Instant>>,
    mut next: Instant,
    mut stopped: oneshot::Receiver<()>,
    lose: oneshot::Sender<()>,
) {
    let expired = loop {
        let valid_until = *deadline.lock().unwrap();
        tokio::select! {
            biased;
            _ = &mut stopped => break false,
            _ = sleep_until(next.min(valid_until)) => {}
        }
        let started = Instant::now();
        if started >= valid_until {
            break true;
        }
        let renew = match &scope {
            LeaseScope::Client(name) => store.renew(id, name),
            LeaseScope::Upstream(name) => store.renew_upstream(id, name),
        };
        let renewal = tokio::select! {
            biased;
            _ = &mut stopped => break false,
            result = timeout_at(valid_until, renew) => result,
        };
        match renewal {
            Ok(Ok(true)) if Instant::now() < valid_until => {
                // A request-side timestamp is conservative when the database is slow.
                *deadline.lock().unwrap() = started + LEASE_DURATION;
                next = started + RENEW_AFTER;
            }
            Ok(Err(_)) => next = Instant::now() + RETRY_AFTER,
            _ => break true,
        }
    };
    if expired {
        let _ = lose.send(());
    }
    let release = match scope {
        LeaseScope::Client(_) => store.release(id),
        LeaseScope::Upstream(_) => store.release_upstream(id),
    };
    let _ = timeout(ADMISSION_TIMEOUT, release).await;
}
