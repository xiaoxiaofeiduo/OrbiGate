mod config;

use config::Config;
use orbigate::app;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::load()?;
    tracing_subscriber::registry()
        .with(config.log_filter()?)
        .with(tracing_subscriber::fmt::layer())
        .init();

    let listener = tokio::net::TcpListener::bind(config.server.listen).await?;
    if let Some(upstream) = config.upstream {
        tracing::info!(
            model = %upstream.model,
            timeout_secs = upstream.timeout_secs.get(),
            api_key_configured = upstream.api_key.is_some(),
            "Upstream configuration loaded"
        );
    }

    let addr = listener.local_addr()?;
    tracing::info!(%addr, "OrbiGate is listening");
    axum::serve(listener, app()).await?;
    Ok(())
}
