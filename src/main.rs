mod admin_ui;
mod config;
mod management;
mod store;
mod tenant_store;

use std::{io, net::SocketAddr, time::Duration};

use axum::Router;
use config::Config;
use orbigate::{app, routed_app, Observer};
use tokio::{signal, sync::watch, time::timeout};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = Config::load()?;
    tracing_subscriber::registry()
        .with(config.log_filter()?)
        .with(tracing_subscriber::fmt::layer())
        .init();

    let archive = config.observability.archive()?;
    let routing = config.take_routing();
    let (gateway, observer, admin) = if let Some(settings) = config.management.take() {
        let managed = management::start(settings, routing, archive).await?;
        (
            managed.gateway,
            managed.observer,
            Some((managed.listen, managed.admin)),
        )
    } else {
        let observer = Observer::new(archive)?;
        let gateway = match routing.build(None, None)? {
            Some((pool, access)) => routed_app(pool, access, observer.clone()),
            None => app(),
        };
        (gateway, observer, None)
    };

    let listener = tokio::net::TcpListener::bind(config.server.listen).await?;
    let addr = listener.local_addr()?;
    tracing::info!(%addr, "OrbiGate is listening");
    let metrics = config
        .observability
        .metrics_listen
        .map(|addr| (addr, observer.metrics_router()));
    let (shutdown, receiver) = watch::channel(false);
    let servers = async {
        tokio::try_join!(
            axum::serve(listener, gateway)
                .with_graceful_shutdown(shutdown_requested(receiver.clone())),
            serve_auxiliary(metrics, "Prometheus metrics", receiver.clone()),
            serve_auxiliary(admin, "Management API", receiver),
        )
    };
    tokio::pin!(servers);
    tokio::select! {
        result = &mut servers => { result?; }
        result = stop_signal() => {
            result?;
            tracing::info!("Shutdown requested; draining active HTTP requests");
            shutdown.send_replace(true);
            let deadline = Duration::from_secs(config.server.shutdown_timeout_secs.get().into());
            match timeout(deadline, &mut servers).await {
                Ok(result) => { result?; }
                Err(_) => tracing::warn!("Graceful shutdown deadline reached; closing remaining connections"),
            }
        }
    }
    Ok(())
}

async fn serve_auxiliary(
    service: Option<(SocketAddr, Router)>,
    name: &'static str,
    shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    let Some((listen, router)) = service else {
        return Ok(());
    };
    let listener = tokio::net::TcpListener::bind(listen).await?;
    tracing::info!(service = name, addr = %listener.local_addr()?, "Auxiliary listener ready");
    axum::serve(listener, router)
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
