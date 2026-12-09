mod config;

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

    let observer = Observer::new(config.observability.archive()?)?;
    let gateway = if let Some((pool, access)) = config.take_routes()? {
        routed_app(pool, access, observer.clone())
    } else {
        app()
    };

    let listener = tokio::net::TcpListener::bind(config.server.listen).await?;
    let addr = listener.local_addr()?;
    tracing::info!(%addr, "OrbiGate is listening");
    if let Some(metrics_listen) = config.observability.metrics_listen {
        let metrics = tokio::net::TcpListener::bind(metrics_listen).await?;
        let metrics_addr = metrics.local_addr()?;
        tracing::info!(%metrics_addr, "Prometheus metrics listener ready");
        tokio::try_join!(
            axum::serve(listener, gateway),
            axum::serve(metrics, observer.metrics_router())
        )?;
    } else {
        axum::serve(listener, gateway).await?;
    }
    Ok(())
}
