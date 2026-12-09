use std::{
    borrow::Cow,
    collections::HashMap,
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc,
    },
    thread,
    time::{Duration, Instant},
};

use axum::body::Bytes;
use prometheus::IntCounterVec;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{mpsc::Sender, OwnedSemaphorePermit, Semaphore};
use uuid::Uuid;

use crate::{observe::PersistenceMetrics, PendingWrite, RecoverySpool};

pub struct ArchiveConfig {
    pub directory: PathBuf,
    pub retention: Duration,
    pub max_bytes: u64,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct ArchivedExchange {
    pub request_id: String,
    pub directory: PathBuf,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Leg {
    ClientRequest,
    UpstreamRequest(usize),
    UpstreamResponse(usize),
    ClientResponse,
}

impl Leg {
    pub(crate) const ALL: [Self; 4] = [
        Self::ClientRequest,
        Self::UpstreamRequest(1),
        Self::UpstreamResponse(1),
        Self::ClientResponse,
    ];

    pub(crate) fn name(self) -> Cow<'static, str> {
        let base = match self {
            Self::ClientRequest => "client_request",
            Self::UpstreamRequest(1) => "upstream_request",
            Self::UpstreamResponse(1) => "upstream_response",
            Self::ClientResponse => "client_response",
            Self::UpstreamRequest(n) => return format!("upstream_request_{n}").into(),
            Self::UpstreamResponse(n) => return format!("upstream_response_{n}").into(),
        };
        base.into()
    }
}

pub(crate) struct Archive {
    queue: mpsc::Sender<Work>,
    bytes: Arc<Semaphore>,
    slots: Arc<Semaphore>,
}

pub(crate) struct Capture {
    id: Uuid,
    failed: AtomicBool,
    _slot: OwnedSemaphorePermit,
}

enum Work {
    Bytes(Arc<Capture>, Leg, Bytes, OwnedSemaphorePermit),
    Seal(Uuid, Leg),
    Finish(Arc<Capture>, Value, bool),
}

impl Archive {
    pub(crate) fn open(
        mut config: ArchiveConfig,
        outcomes: IntCounterVec,
        exchange_sink: Option<(Sender<ArchivedExchange>, PersistenceMetrics)>,
        recovery: Option<Arc<RecoverySpool>>,
    ) -> io::Result<Self> {
        config.directory.push("orbigate-http");
        private_dir(&config.directory)?;
        let (queue, rx) = mpsc::channel();
        thread::Builder::new()
            .name("orbigate-archive".into())
            .spawn(move || run(rx, config, outcomes, exchange_sink, recovery))?;
        Ok(Self {
            queue,
            bytes: Arc::new(Semaphore::new(64 * 1024 * 1024)),
            slots: Arc::new(Semaphore::new(256)),
        })
    }

    pub(crate) fn begin(&self, id: Uuid) -> Option<Arc<Capture>> {
        let slot = self.slots.clone().try_acquire_owned().ok()?;
        Some(Arc::new(Capture {
            id,
            failed: AtomicBool::new(false),
            _slot: slot,
        }))
    }

    pub(crate) fn body(&self, capture: &Arc<Capture>, leg: Leg, bytes: Bytes) {
        if bytes.is_empty() || capture.failed.load(Ordering::Relaxed) {
            return;
        }
        let cost = u32::try_from(bytes.len().max(4096)).unwrap_or(u32::MAX);
        let Ok(permit) = self.bytes.clone().try_acquire_many_owned(cost) else {
            capture.failed.store(true, Ordering::Relaxed);
            return;
        };
        if self
            .queue
            .send(Work::Bytes(capture.clone(), leg, bytes, permit))
            .is_err()
        {
            capture.failed.store(true, Ordering::Relaxed);
        }
    }

    pub(crate) fn finish(&self, capture: Arc<Capture>, metadata: Value, complete: bool) -> bool {
        if self
            .queue
            .send(Work::Finish(capture.clone(), metadata, complete))
            .is_err()
        {
            tracing::warn!(request_id = %capture.id, "Archive writer stopped");
            return false;
        }
        true
    }

    pub(crate) fn end_leg(&self, capture: &Capture, leg: Leg) {
        let _ = self.queue.send(Work::Seal(capture.id, leg));
    }
}

fn run(
    rx: mpsc::Receiver<Work>,
    config: ArchiveConfig,
    outcomes: IntCounterVec,
    exchange_sink: Option<(Sender<ArchivedExchange>, PersistenceMetrics)>,
    recovery: Option<Arc<RecoverySpool>>,
) {
    let mut open = HashMap::<Uuid, HashMap<Leg, File>>::new();
    let mut used = scan(&config, &open, recovery.as_deref());
    let mut cleaned = Instant::now();
    loop {
        let work = rx.recv_timeout(Duration::from_secs(60));
        if cleaned.elapsed() >= Duration::from_secs(60) {
            used = scan(&config, &open, recovery.as_deref());
            cleaned = Instant::now();
        }
        match work {
            Ok(Work::Bytes(capture, leg, bytes, _permit)) => {
                let files = open.entry(capture.id).or_default();
                let result = (|| {
                    reserve(&mut used, config.max_bytes, bytes.len())?;
                    let file = match files.entry(leg) {
                        std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                        std::collections::hash_map::Entry::Vacant(entry) => {
                            let dir = config.directory.join(capture.id.to_string());
                            private_dir(&dir)?;
                            entry.insert(private_file(&dir.join(format!("{}.body", leg.name())))?)
                        }
                    };
                    file.write_all(&bytes)
                })();
                if let Err(error) = result {
                    capture.failed.store(true, Ordering::Relaxed);
                    tracing::debug!(request_id = %capture.id, %error, "Failed to write archive body");
                }
            }
            Ok(Work::Seal(id, leg)) => {
                if let Some(files) = open.get_mut(&id) {
                    files.remove(&leg);
                }
            }
            Ok(Work::Finish(capture, mut manifest, complete)) => {
                open.remove(&capture.id);
                let state = if capture.failed.load(Ordering::Relaxed) {
                    "failed"
                } else if complete {
                    "complete"
                } else {
                    "partial"
                };
                manifest["archive_state"] = state.into();
                let dir = config.directory.join(capture.id.to_string());
                let result = (|| {
                    let data = serde_json::to_vec_pretty(&manifest)?;
                    reserve(&mut used, config.max_bytes, data.len())?;
                    private_dir(&dir)?;
                    let tmp = dir.join("exchange.tmp");
                    private_file(&tmp)?.write_all(&data)?;
                    fs::rename(tmp, dir.join("exchange.json"))
                })();
                if let Some((sink, metrics)) = exchange_sink.as_ref().filter(|_| result.is_ok()) {
                    let exchange = ArchivedExchange {
                        request_id: capture.id.to_string(),
                        directory: dir,
                    };
                    let pending = recovery.as_ref().is_some_and(|spool| {
                        match spool.enqueue(&PendingWrite::Exchange(exchange.clone())) {
                            Ok(()) => true,
                            Err(error) => {
                                metrics.record("exchange", "recovery_failed");
                                tracing::error!(request_id = %capture.id, %error, "Could not stage archive for recovery");
                                false
                            }
                        }
                    });
                    if let Err(error) = sink.try_send(exchange) {
                        if pending {
                            metrics.record("exchange", "deferred");
                        } else {
                            metrics.dropped("exchange", error);
                            tracing::warn!(request_id = %capture.id, "Database archive queue unavailable; the local archive was retained");
                        }
                    }
                }
                let state = if result.is_err() { "failed" } else { state };
                outcomes.with_label_values(&[state]).inc();
                if state == "failed" {
                    tracing::warn!(request_id = %capture.id, error = ?result.err(), "HTTP exchange archive incomplete");
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
}

fn reserve(used: &mut u64, limit: u64, bytes: usize) -> io::Result<()> {
    let next = used.saturating_add(bytes as u64);
    if next > limit {
        return Err(io::Error::other("archive disk budget reached"));
    }
    *used = next;
    Ok(())
}

fn scan(
    config: &ArchiveConfig,
    open: &HashMap<Uuid, HashMap<Leg, File>>,
    recovery: Option<&RecoverySpool>,
) -> u64 {
    let Ok(entries) = fs::read_dir(&config.directory) else {
        return config.max_bytes;
    };
    let mut used = 0u64;
    for entry in entries.flatten() {
        let Ok(id) = Uuid::parse_str(&entry.file_name().to_string_lossy()) else {
            continue;
        };
        if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            continue;
        }
        let expired = entry
            .metadata()
            .and_then(|meta| meta.modified())
            .ok()
            .and_then(|modified| modified.elapsed().ok())
            .is_some_and(|age| age >= config.retention);
        if expired
            && !open.contains_key(&id)
            && !recovery.is_some_and(|spool| spool.contains_exchange(id))
            && fs::remove_dir_all(entry.path()).is_ok()
        {
            continue;
        }
        if let Ok(files) = fs::read_dir(entry.path()) {
            for file in files.flatten() {
                if let Ok(meta) = file.metadata() {
                    used = used.saturating_add(meta.len());
                }
            }
        }
    }
    used
}

fn private_dir(path: &Path) -> io::Result<()> {
    let mut options = DirBuilder::new();
    options.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        options.mode(0o700);
    }
    options.create(path)
}

fn private_file(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}
