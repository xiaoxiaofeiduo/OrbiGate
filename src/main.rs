mod config;

use std::time::Duration;

use config::Config;
use orbigate::{app, observed_app, Observer, Upstream};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load()?;
    tracing_subscriber::registry()
        .with(config.log_filter()?)
        .with(tracing_subscriber::fmt::layer())
        .init();

    let observer = Observer::new(config.observability.archive()?)?;
    let gateway = if let Some(upstream) = config.upstream {
        let access = config.access.load(upstream.api_key.as_deref())?;
        let timeout_secs = upstream.timeout_secs.get();
        let provider = Upstream::new(
            upstream.base_url,
            upstream.anthropic_base_url,
            upstream.model,
            Duration::from_secs(timeout_secs),
            upstream.api_key.as_deref(),
        )?;
        tracing::info!(
            model = %provider.model(),
            timeout_secs,
            api_key_configured = upstream.api_key.is_some(),
            "Upstream configuration loaded"
        );
        observed_app(provider, access, observer.clone())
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
