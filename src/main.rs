mod admin_ui;
mod config;
mod management;
mod store;
mod tenant_store;

use std::{io, net::SocketAddr};

use axum::Router;
use config::Config;
use orbigate::{app, routed_app, Observer};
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
    tokio::try_join!(
        axum::serve(listener, gateway),
        serve_auxiliary(metrics, "Prometheus metrics"),
        serve_auxiliary(admin, "Management API")
    )?;
    Ok(())
}

async fn serve_auxiliary(
    service: Option<(SocketAddr, Router)>,
    name: &'static str,
) -> io::Result<()> {
    let Some((listen, router)) = service else {
        return Ok(());
    };
    let listener = tokio::net::TcpListener::bind(listen).await?;
    tracing::info!(service = name, addr = %listener.local_addr()?, "Auxiliary listener ready");
    axum::serve(listener, router).await
}
