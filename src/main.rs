mod config;

use std::time::Duration;

use config::Config;
use orbigate::{app, app_with_access, Upstream};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load()?;
    tracing_subscriber::registry()
        .with(config.log_filter()?)
        .with(tracing_subscriber::fmt::layer())
        .init();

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
        app_with_access(provider, access)
    } else {
        app()
    };

    let listener = tokio::net::TcpListener::bind(config.server.listen).await?;
    let addr = listener.local_addr()?;
    tracing::info!(%addr, "OrbiGate is listening");
    axum::serve(listener, gateway).await?;
    Ok(())
}
