mod admin_ui;
mod cluster_traffic_store;
mod config;
mod credentials;
mod management;
mod node_settings;
mod operator_store;
mod request_log_indexes;
mod store;
mod tenant_store;

use std::{error::Error, io, net::SocketAddr, path::Path, time::Duration};

use axum::{Extension, Router};
use config::{Config, NodeSettings};
use node_settings::{NodeControl, SavedSettings};
use orbigate::{app, routed_app, Observer, TrustedProxies, UpstreamPool};
use tokio::{
    net::TcpListener,
    signal,
    sync::{watch, Mutex},
    time::timeout,
};
use tracing_subscriber::{layer::SubscriberExt, reload, util::SubscriberInitExt};

type Service = (TcpListener, Router);

struct Servers {
    gateway: Service,
    metrics: Option<Service>,
    admin: Option<Service>,
    tasks: Option<management::ManagementTasks>,
    recovery: Option<UpstreamPool>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut baseline = Config::load()?;
    let path = baseline
        .management
        .as_ref()
        .and_then(|_| NodeControl::path());
    let mut saved = path
        .as_deref()
        .map(NodeControl::read)
        .transpose()?
        .unwrap_or_default();
    if let Some(settings) = &saved.active {
        baseline.apply_node_settings(settings);
    }

    let (filter, log_handle) = reload::Layer::new(baseline.log_filter()?);
    tracing_subscriber::registry()
        .with(filter)
        .with(tracing_subscriber::fmt::layer())
        .init();

    let (config, servers) = if let Some((path, pending)) = path.as_deref().zip(saved.pending.take())
    {
        let mut candidate = baseline.clone();
        candidate.apply_node_settings(&pending);
        let next = SavedSettings {
            active: Some(pending.clone()),
            pending: None,
            failure: None,
        };
        match activate_settings(&candidate, path, pending, &next).await {
            Ok(servers) => {
                tracing::info!("Pending node settings activated");
                (candidate, servers)
            }
            Err(error) => {
                tracing::warn!(%error, "Could not activate pending node settings; trying the previous settings");
                saved.failure = Some("node_settings_start_failed".into());
                if let Err(error) = NodeControl::write(path, &saved) {
                    tracing::warn!(%error, "Could not persist the settings fallback");
                }
                let servers = prepare(&baseline, Some(path), saved).await?;
                (baseline, servers)
            }
        }
    } else {
        let servers = prepare(&baseline, path.as_deref(), saved).await?;
        (baseline, servers)
    };
    log_handle.reload(config.log_filter()?)?;
    let (shutdown, receiver) = watch::channel(false);
    if let Some(tasks) = servers.tasks {
        tasks.start(receiver.clone());
    }
    if let Some(pool) = servers.recovery {
        let receiver = receiver.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = pool.run_recovery() => {}
                _ = shutdown_requested(receiver) => {}
            }
        });
    }
    let server_tasks = async {
        tokio::try_join!(
            serve(Some(servers.gateway), "OrbiGate", receiver.clone()),
            serve(servers.metrics, "Prometheus metrics", receiver.clone()),
            serve(servers.admin, "Management API", receiver),
        )
    };
    tokio::pin!(server_tasks);
    tokio::select! {
        result = &mut server_tasks => { result?; }
        result = stop_signal() => {
            result?;
            tracing::info!("Shutdown requested; draining active HTTP requests");
            shutdown.send_replace(true);
            let deadline = Duration::from_secs(config.server.shutdown_timeout_secs.get().into());
            match timeout(deadline, &mut server_tasks).await {
                Ok(result) => { result?; }
                Err(_) => tracing::warn!("Graceful shutdown deadline reached; closing remaining connections"),
            }
        }
    }
    Ok(())
}

async fn activate_settings(
    config: &Config,
    path: &Path,
    pending: NodeSettings,
    next: &SavedSettings,
) -> Result<Servers, Box<dyn Error>> {
    pending.validate()?;
    if let Some(archive) = config.observability.archive()? {
        // Verify that the next archive directory accepts files before changing the live settings.
        use tokio::fs;
        fs::create_dir_all(&archive.directory).await?;
        let probe = archive
            .directory
            .join(format!(".write-check-{}", uuid::Uuid::new_v4()));
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&probe)
            .await?;
        fs::remove_file(probe).await?;
    }
    let servers = prepare(config, Some(path), next.clone()).await?;
    NodeControl::write(path, next)?;
    Ok(servers)
}

async fn prepare(
    config: &Config,
    path: Option<&Path>,
    saved: SavedSettings,
) -> Result<Servers, Box<dyn Error>> {
    let mut config = config.clone();
    let trusted_proxies = TrustedProxies::new(&config.server.trusted_proxy_cidrs)
        .map_err(|error| format!("invalid server.trusted_proxy_cidrs: {error}"))?;
    let admin_listener = match config.management.as_ref() {
        Some(management) => Some(TcpListener::bind(management.listen).await?),
        None => None,
    };
    let metrics_listener = match config.observability.metrics_listen {
        Some(addr) => Some(TcpListener::bind(addr).await?),
        None => None,
    };
    let listener = TcpListener::bind(config.server.listen).await?;
    let archive = config.observability.archive()?;
    let routing = config.take_routing();
    let control = config.node_settings().map(|effective| NodeControl {
        path: path.map(Path::to_path_buf),
        effective,
        saved: Mutex::new(saved),
    });
    let (gateway, observer, admin, tasks, recovery) =
        if let Some(settings) = config.management.take() {
            let managed = management::start(settings, routing, archive, control).await?;
            (
                managed.gateway,
                managed.observer,
                Some(managed.admin),
                Some(managed.tasks),
                None,
            )
        } else {
            let observer = Observer::new(archive)?;
            let (gateway, recovery) = match routing.build(None, None, None)? {
                Some((pool, access)) => (
                    routed_app(pool.clone(), access, observer.clone()),
                    Some(pool),
                ),
                None => (app(), None),
            };
            (gateway, observer, None, None, recovery)
        };
    Ok(Servers {
        gateway: (listener, gateway.layer(Extension(trusted_proxies))),
        metrics: metrics_listener.map(|listener| (listener, observer.metrics_router())),
        admin: admin_listener.zip(admin),
        tasks,
        recovery,
    })
}

async fn serve(
    service: Option<Service>,
    name: &'static str,
    shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    let Some((listener, router)) = service else {
        return Ok(());
    };
    tracing::info!(service = name, addr = %listener.local_addr()?, "Listener ready");
    axum::serve(
        listener,
        router.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_requested(shutdown))
    .await
}

async fn shutdown_requested(mut receiver: watch::Receiver<bool>) {
    let _ = receiver.wait_for(|requested| *requested).await;
}

async fn stop_signal() -> io::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate = signal::unix::signal(signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    signal::ctrl_c().await
}
