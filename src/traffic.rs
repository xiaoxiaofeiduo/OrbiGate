use std::{
    num::{NonZeroU32, NonZeroUsize},
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::{Duration, Instant},
};

use axum::{
    body::{Body, Bytes},
    response::Response,
};
use http_body::{Body as HttpBody, Frame, SizeHint};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Default)]
pub struct ClientLimits {
    pub requests_per_second: Option<NonZeroU32>,
    pub max_concurrent_requests: Option<NonZeroUsize>,
}

#[derive(Default)]
pub(crate) struct Traffic {
    rate: Option<RateLimit>,
    concurrency: Option<Arc<Semaphore>>,
}

struct RateLimit {
    limit: u32,
    window: Mutex<Window>,
}

struct Window {
    start: Instant,
    used: u32,
}

pub(crate) enum Denied {
    Rate,
    Concurrency,
}

impl Traffic {
    pub(crate) fn new(limits: ClientLimits) -> Result<Self, String> {
        let concurrency = limits.max_concurrent_requests.map(NonZeroUsize::get);
        if concurrency.is_some_and(|count| count > Semaphore::MAX_PERMITS) {
            return Err("max_concurrent_requests exceeds the supported permit count".into());
        }
        Ok(Self {
            rate: limits.requests_per_second.map(|limit| RateLimit {
                limit: limit.get(),
                window: Mutex::new(Window {
                    start: Instant::now(),
                    used: 0,
                }),
            }),
            concurrency: concurrency.map(|count| Arc::new(Semaphore::new(count))),
        })
    }

    pub(crate) fn enter(&self) -> Result<Option<OwnedSemaphorePermit>, Denied> {
        let permit = self
            .concurrency
            .as_ref()
            .map(|semaphore| {
                semaphore
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| Denied::Concurrency)
            })
            .transpose()?;
        if let Some(rate) = &self.rate {
            let mut window = rate.window.lock().unwrap();
            let now = Instant::now();
            if now.duration_since(window.start) >= Duration::from_secs(1) {
                *window = Window {
                    start: now,
                    used: 0,
                };
            }
            if window.used >= rate.limit {
                return Err(Denied::Rate);
            }
            window.used += 1;
        }
        Ok(permit)
    }
}

pub(crate) fn hold(response: Response, permit: Option<OwnedSemaphorePermit>) -> Response {
    let Some(permit) = permit else {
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
            permit: Some(permit),
        }),
    )
}

struct PermittedBody {
    body: Body,
    permit: Option<OwnedSemaphorePermit>,
}

impl HttpBody for PermittedBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let frame = Pin::new(&mut self.body).poll_frame(context);
        if matches!(frame, Poll::Ready(None | Some(Err(_)))) || self.body.is_end_stream() {
            self.permit.take();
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
