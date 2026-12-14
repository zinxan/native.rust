use crate::{Client, Error, delivery::Submission};
use serde::Serialize;
use std::{
    any::type_name,
    panic::Location,
    path::{Component, Path},
    sync::atomic::{AtomicBool, AtomicU16, Ordering},
};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

/// Message severity accepted by the NativeWatch ingest API.
#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Level {
    Debug,
    Info,
    Warning,
    Error,
    Fatal,
}

#[derive(Serialize)]
pub(crate) struct Request {
    pub method: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub route: Option<String>,
    #[serde(skip_serializing_if = "unknown_status")]
    pub status: AtomicU16,
    #[serde(skip)]
    pub reported: AtomicBool,
}

fn unknown_status(status: &AtomicU16) -> bool {
    status.load(Ordering::Relaxed) == 0
}

#[derive(Serialize)]
#[serde(untagged)]
enum Content<'a> {
    Message {
        message: String,
    },
    Failure {
        exception: Exception<'a>,
        #[serde(skip_serializing_if = "Option::is_none")]
        fingerprint: Option<Vec<String>>,
    },
}

#[derive(Serialize)]
struct Exception<'a> {
    #[serde(rename = "type")]
    kind: &'a str,
    value: String,
    frames: Vec<Frame>,
}

#[derive(Serialize)]
struct Frame {
    file: String,
    line: u32,
    in_app: bool,
}

#[derive(Serialize)]
struct Context<'a> {
    runtime: Runtime,
    os: System,
    #[serde(skip_serializing_if = "Option::is_none")]
    request: Option<&'a Request>,
}

#[derive(Serialize)]
struct Runtime {
    name: &'static str,
}

#[derive(Serialize)]
struct System {
    name: &'static str,
    arch: &'static str,
}

#[derive(Serialize)]
struct Sdk {
    name: &'static str,
    version: &'static str,
}

#[derive(Serialize)]
struct Event<'a> {
    event_id: Uuid,
    timestamp: String,
    platform: &'static str,
    sdk: Sdk,
    release: Option<&'a str>,
    environment: &'a str,
    level: Level,
    context: Context<'a>,
    #[serde(flatten)]
    content: Content<'a>,
}

impl Client {
    /// Queue a message. An ID identifies the local submission, not an acknowledgement.
    pub fn capture_message(&self, message: &str, level: Level) -> Result<Uuid, Error> {
        if message.trim().is_empty() {
            return Err(Error::Event);
        }
        self.capture(
            level,
            Content::Message {
                message: self.clean(message),
            },
        )
    }

    /// Report a handled error at the caller's location. Use the request extension inside Axum.
    #[track_caller]
    pub fn capture_error<E: std::error::Error + ?Sized>(&self, error: &E) -> Result<Uuid, Error> {
        let location = Location::caller();
        let path = Path::new(location.file());
        let file = path.file_name().ok_or(Error::Event)?.to_string_lossy();
        let kind = type_name::<E>().chars().take(255).collect::<String>();
        // Rust exposes the caller's location, but no function symbol. The server's
        // default stack grouping ignores line numbers, so identify this site explicitly.
        let source = if path
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
        {
            location.file()
        } else {
            file.as_ref()
        };
        let mut fingerprint = vec![
            "rust".into(),
            kind.clone(),
            source.chars().take(255).collect(),
            location.line().to_string(),
        ];
        if let Some(request) = &self.request {
            fingerprint.push(request.method.clone());
            if let Some(route) = &request.route {
                fingerprint.push(route.chars().take(255).collect());
            }
        }
        let frame = Frame {
            file: file.chars().take(1024).collect(),
            line: location.line(),
            in_app: true,
        };
        self.capture(
            Level::Error,
            Content::Failure {
                exception: Exception {
                    kind: &kind,
                    value: self.clean(&error.to_string()),
                    frames: vec![frame],
                },
                fingerprint: Some(fingerprint),
            },
        )
    }

    #[cfg(feature = "axum")]
    pub(crate) fn capture_failure(
        &self,
        level: Level,
        kind: &str,
        value: &str,
        fingerprint: Option<Vec<String>>,
    ) -> Result<Uuid, Error> {
        self.capture(
            level,
            Content::Failure {
                exception: Exception {
                    kind,
                    value: self.clean(value),
                    frames: Vec::new(),
                },
                fingerprint,
            },
        )
    }

    fn clean(&self, value: &str) -> String {
        value
            .replace(&self.config.key, "[filtered]")
            .chars()
            .take(8192)
            .collect()
    }

    fn capture(&self, level: Level, content: Content<'_>) -> Result<Uuid, Error> {
        let id = Uuid::new_v4();
        let event = Event {
            event_id: id,
            timestamp: timestamp()?,
            platform: "web",
            sdk: Sdk {
                name: "zinxan/native-rust",
                version: env!("CARGO_PKG_VERSION"),
            },
            release: self.config.release.as_deref(),
            environment: &self.config.environment,
            level,
            content,
            context: Context {
                runtime: Runtime { name: "Rust" },
                os: System {
                    name: match std::env::consts::OS {
                        "macos" => "macOS",
                        "linux" => "Linux",
                        "windows" => "Windows",
                        other => other,
                    },
                    arch: std::env::consts::ARCH,
                },
                request: self.request.as_deref(),
            },
        };
        let body = serde_json::to_vec(&event).map_err(|_| Error::Event)?;
        if let Some(request) = &self.request
            && matches!(level, Level::Fatal | Level::Error)
        {
            request.reported.store(true, Ordering::Relaxed);
        }
        self.queue.submit(Submission::Occurrence(id, body))?;
        Ok(id)
    }
}

pub(crate) fn timestamp() -> Result<String, Error> {
    OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .map_err(|_| Error::Event)
}
