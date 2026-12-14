//! Error tracking for Rust web servers. Share a client and flush it before shutdown.
#![forbid(unsafe_code)]

mod delivery;
mod event;
mod queue;
#[cfg(feature = "axum")]
mod web;

use std::{env, sync::Arc, time::Duration};
use url::Url;

const DEFAULT_URL: &str = "https://native.watch";
const DEFAULT_ENVIRONMENT: &str = "production";

pub use delivery::Report;
pub use event::Level;
#[cfg(feature = "axum")]
pub use web::track;

/// Configuration and delivery errors never include request bodies or credentials.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("a valid NativeWatch Server key is required")]
    Key,
    #[error("invalid NativeWatch URL (use HTTPS for remote ingestion)")]
    Url,
    #[error("invalid environment or release length")]
    Metadata,
    #[error("{0} must contain valid Unicode")]
    Setting(&'static str),
    #[error("could not start the NativeWatch worker")]
    Worker(#[from] std::io::Error),
    #[error("invalid NativeWatch event")]
    Event,
    #[error("NativeWatch delivery queue is full")]
    Full,
    #[error("NativeWatch worker disconnected")]
    Closed,
    #[error("timed out waiting for NativeWatch delivery")]
    Timeout,
}

/// Server settings for a single Web project.
pub struct Config {
    pub key: String,
    pub url: String,
    pub environment: String,
    pub release: Option<String>,
    /// Record a separate, billable request activity for each completed HTTP response.
    pub capture_requests: bool,
}

impl Config {
    pub fn new(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            url: DEFAULT_URL.into(),
            environment: DEFAULT_ENVIRONMENT.into(),
            release: None,
            capture_requests: false,
        }
    }

    fn validate(&mut self) -> Result<bool, Error> {
        if self.key.is_empty() || !self.key.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(Error::Key);
        }
        if self.url.is_empty() {
            self.url = DEFAULT_URL.into();
        }
        if self.environment.is_empty() {
            self.environment = DEFAULT_ENVIRONMENT.into();
        }
        self.release = self.release.take().filter(|value| !value.is_empty());
        let base = Url::parse(&self.url).map_err(|_| Error::Url)?;
        let local = matches!(base.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
        if !(base.scheme() == "https" || (local && base.scheme() == "http"))
            || !base.username().is_empty()
            || base.password().is_some()
            || base.query().is_some()
            || base.fragment().is_some()
        {
            return Err(Error::Url);
        }
        self.url = base.as_str().trim_end_matches('/').to_owned();
        if self.environment.chars().count() > 64
            || self
                .release
                .as_ref()
                .is_some_and(|s| s.chars().count() > 255)
        {
            return Err(Error::Metadata);
        }
        Ok(local)
    }
}

fn setting(name: &'static str) -> Result<Option<String>, Error> {
    env::var_os(name)
        .map(|value| value.into_string().map_err(|_| Error::Setting(name)))
        .transpose()
}

/// Clones share bounded, independent senders for errors and optional request telemetry.
#[derive(Clone)]
pub struct Client {
    config: Arc<Config>,
    queue: queue::Queue,
    request: Option<Arc<event::Request>>,
}

impl Client {
    /// Read the server environment. The application loads any .env file.
    pub fn from_env() -> Result<Self, Error> {
        let mut config = Config::new(env::var("NATIVEWATCH_KEY").map_err(|_| Error::Key)?);
        if let Some(url) = setting("NATIVEWATCH_URL")? {
            config.url = url;
        }
        if let Some(environment) = setting("NATIVEWATCH_ENVIRONMENT")? {
            config.environment = environment;
        }
        config.release = setting("NATIVEWATCH_RELEASE")?;
        config.capture_requests =
            setting("NATIVEWATCH_CAPTURE_REQUESTS")?.as_deref() == Some("true");
        Self::new(config)
    }

    /// Start delivery. Dropping the last client disconnects the workers after pending work.
    pub fn new(mut config: Config) -> Result<Self, Error> {
        let local = config.validate()?;
        let config = Arc::new(config);
        let queue = queue::Queue::start(config.clone(), local)?;
        Ok(Self {
            config,
            queue,
            request: None,
        })
    }

    /// Wait for earlier submissions, returning cumulative counts. Call outside request handling.
    pub fn flush(&self, timeout: Duration) -> Result<Report, Error> {
        self.queue.flush(timeout)
    }
}
