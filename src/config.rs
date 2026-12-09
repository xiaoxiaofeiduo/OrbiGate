use std::{
    env,
    error::Error,
    fs,
    net::SocketAddr,
    num::NonZeroU64,
    path::{Path, PathBuf},
    time::Duration,
};

use orbigate::{AccessControl, ArchiveConfig, ClientAccess};
use serde::Deserialize;
use tracing_subscriber::EnvFilter;
use url::Url;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Config {
    pub(crate) server: ServerConfig,
    logging: LoggingConfig,
    pub(crate) upstream: Option<UpstreamConfig>,
    pub(crate) access: AccessConfig,
    pub(crate) observability: ObservabilityConfig,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ObservabilityConfig {
    pub(crate) metrics_listen: Option<SocketAddr>,
    archive_dir: Option<PathBuf>,
    archive_retention_days: NonZeroU64,
    archive_max_bytes: NonZeroU64,
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            metrics_listen: None,
            archive_dir: None,
            archive_retention_days: NonZeroU64::new(7).unwrap(),
            archive_max_bytes: NonZeroU64::new(1024 * 1024 * 1024).unwrap(),
        }
    }
}

impl ObservabilityConfig {
    pub(crate) fn archive(&self) -> Result<Option<ArchiveConfig>, Box<dyn Error>> {
        let Some(directory) = &self.archive_dir else {
            return Ok(None);
        };
        if directory.as_os_str().is_empty() {
            return Err("observability.archive_dir must not be empty".into());
        }
        let seconds = self
            .archive_retention_days
            .get()
            .checked_mul(86_400)
            .ok_or("observability.archive_retention_days is too large")?;
        Ok(Some(ArchiveConfig {
            directory: directory.clone(),
            retention: Duration::from_secs(seconds),
            max_bytes: self.archive_max_bytes.get(),
        }))
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct AccessConfig {
    clients: Vec<ClientConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClientConfig {
    name: String,
    api_key_env: String,
    models: Vec<String>,
}

impl AccessConfig {
    pub(crate) fn load(&self, upstream_key: Option<&str>) -> Result<AccessControl, Box<dyn Error>> {
        let mut clients = Vec::with_capacity(self.clients.len());
        for client in &self.clients {
            let key = optional_env(&client.api_key_env)?.ok_or_else(|| {
                format!(
                    "{} must be set for gateway client {}",
                    client.api_key_env, client.name
                )
            })?;
            if upstream_key == Some(key.as_str()) {
                return Err(format!(
                    "gateway client {} must use a separate key from the upstream",
                    client.name
                )
                .into());
            }
            clients.push(ClientAccess::new(
                client.name.clone(),
                &key,
                client.models.clone(),
            )?);
        }
        Ok(AccessControl::new(clients)?)
    }
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ServerConfig {
    pub(crate) listen: SocketAddr,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from(([127, 0, 0, 1], 8080)),
        }
    }
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct LoggingConfig {
    level: String,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: "orbigate=info,tower_http=info".into(),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UpstreamConfig {
    pub(crate) base_url: Url,
    pub(crate) anthropic_base_url: Option<Url>,
    pub(crate) model: String,
    pub(crate) timeout_secs: NonZeroU64,
    #[serde(skip)]
    pub(crate) api_key: Option<String>,
}

impl Config {
    pub(crate) fn load() -> Result<Self, Box<dyn Error>> {
        let listen = optional_env("ORBIGATE_LISTEN")?;
        let api_key = optional_env("ORBIGATE_UPSTREAM_API_KEY")?;

        let Some(path) = env::var_os("ORBIGATE_CONFIG") else {
            return Self::parse("", listen.as_deref(), api_key);
        };

        let path = Path::new(&path);
        let input = fs::read_to_string(path).map_err(|error| {
            format!("cannot read ORBIGATE_CONFIG at {}: {error}", path.display())
        })?;
        Self::parse(&input, listen.as_deref(), api_key)
            .map_err(|error| format!("invalid configuration in {}: {error}", path.display()).into())
    }

    fn parse(
        input: &str,
        listen: Option<&str>,
        api_key: Option<String>,
    ) -> Result<Self, Box<dyn Error>> {
        let mut config: Self = toml::from_str(input).map_err(|mut error| {
            // Configuration source lines can contain credentials.
            error.set_input(None);
            error.to_string().trim_end().to_owned()
        })?;
        if let Some(listen) = listen {
            config.server.listen = listen
                .parse()
                .map_err(|_| "ORBIGATE_LISTEN must be an IP address and port")?;
        }

        if let Some(upstream) = &mut config.upstream {
            validate_base_url(&upstream.base_url, "upstream.base_url")?;
            if let Some(url) = &upstream.anthropic_base_url {
                validate_base_url(url, "upstream.anthropic_base_url")?;
            }
            if upstream.model.trim().is_empty() {
                return Err("upstream.model must not be blank".into());
            }
            if api_key.as_ref().is_some_and(|key| {
                key.is_empty() || !key.bytes().all(|byte| byte.is_ascii_graphic())
            }) {
                return Err("ORBIGATE_UPSTREAM_API_KEY must be nonempty and contain only visible ASCII characters".into());
            }
            upstream.api_key = api_key;
        }

        Ok(config)
    }

    pub(crate) fn log_filter(&self) -> Result<EnvFilter, Box<dyn Error>> {
        let configured = EnvFilter::try_new(&self.logging.level)
            .map_err(|error| format!("invalid logging.level: {error}"))?;
        Ok(EnvFilter::try_from_default_env().unwrap_or(configured))
    }
}

fn validate_base_url(url: &Url, name: &str) -> Result<(), Box<dyn Error>> {
    if !matches!(url.scheme(), "http" | "https")
        || !url.has_host()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(format!(
            "{name} must be an HTTP(S) URL without credentials, a query, or a fragment"
        )
        .into());
    }
    Ok(())
}

fn optional_env(name: &str) -> Result<Option<String>, Box<dyn Error>> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(format!("{name} must be valid UTF-8").into()),
    }
}

#[cfg(test)]
mod tests {
    use super::Config;

    const EXAMPLE: &str = include_str!("../config/example.toml");

    #[test]
    fn empty_config_uses_existing_defaults() {
        let config = Config::parse("", None, None).unwrap();
        assert_eq!(config.server.listen.to_string(), "127.0.0.1:8080");
        assert!(config.upstream.is_none());
    }

    #[test]
    fn example_config_loads_with_environment_overrides() {
        let file = EXAMPLE.replace("127.0.0.1:8080", "127.0.0.1:9000");
        let from_file = Config::parse(&file, None, None).unwrap();
        assert_eq!(from_file.server.listen.to_string(), "127.0.0.1:9000");
        assert!(from_file.upstream.unwrap().api_key.is_none());

        let config = Config::parse(&file, Some("[::1]:8081"), Some("test-key".into())).unwrap();
        assert_eq!(config.server.listen.to_string(), "[::1]:8081");
        let upstream = config.upstream.unwrap();
        assert_eq!(upstream.base_url.as_str(), "https://api.deepseek.com/");
        assert_eq!(
            upstream.anthropic_base_url.unwrap().as_str(),
            "https://api.deepseek.com/anthropic/v1"
        );
        assert_eq!(upstream.model, "deepseek-flash");
        assert_eq!(upstream.timeout_secs.get(), 30);
        assert_eq!(upstream.api_key.as_deref(), Some("test-key"));
    }

    #[test]
    fn invalid_file_values_are_rejected() {
        for input in [
            "[server",
            "[server]\nlisten = 'bad-address'",
            "[upstream]\nmodel = 'example'",
            "[serve]\nlisten = '127.0.0.1:8080'",
        ] {
            assert!(Config::parse(input, None, None).is_err(), "{input}");
        }

        for (original, invalid) in [
            ("https://api.deepseek.com\"", "ftp://localhost/v1\""),
            (
                "https://api.deepseek.com\"",
                "http://user:pass@localhost/v1\"",
            ),
            (
                "https://api.deepseek.com/anthropic/v1",
                "http://localhost/v1?token=test",
            ),
            ("deepseek-flash", " "),
            ("timeout_secs = 30", "timeout_secs = 0"),
        ] {
            let input = EXAMPLE.replace(original, invalid);
            assert!(Config::parse(&input, None, None).is_err(), "{invalid}");
        }
        let input = EXAMPLE.replace(
            "timeout_secs = 30",
            "timeout_secs = 30\napi_key = 'test-key'",
        );
        let error = Config::parse(&input, None, None).err().unwrap();
        assert!(error.to_string().contains("api_key"));
        assert!(!error.to_string().contains("test-key"));
    }

    #[test]
    fn invalid_environment_overrides_are_rejected() {
        let error = Config::parse(EXAMPLE, Some("localhost"), None)
            .err()
            .unwrap();
        assert!(error.to_string().contains("ORBIGATE_LISTEN"));
        let error = Config::parse(EXAMPLE, None, Some("invalid key".into()))
            .err()
            .unwrap();
        assert!(error.to_string().contains("ORBIGATE_UPSTREAM_API_KEY"));
        assert!(!error.to_string().contains("invalid key"));
    }
}
