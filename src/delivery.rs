use crate::Config;
use serde::Deserialize;
use std::{
    thread,
    time::{Duration, Instant, SystemTime},
};
use uuid::Uuid;

/// Cumulative delivery counts, including any submissions dropped on a full queue.
#[derive(Clone, Copy, Debug, Default)]
pub struct Report {
    pub accepted: u64,
    pub rejected: u64,
    pub failed: u64,
    pub dropped: u64,
}

pub(crate) enum Submission {
    Occurrence(Uuid, Vec<u8>),
    #[cfg(feature = "axum")]
    Activity(Vec<u8>, u32),
}

enum Outcome {
    Accepted(u32),
    Rejected,
    Failed,
    Retry(Duration),
}

pub(crate) struct Delivery {
    agent: ureq::Agent,
    resume: Instant,
    pub report: Report,
}

impl Delivery {
    pub fn new(local: bool) -> Self {
        let mut builder = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(5)))
            .user_agent(concat!("nativewatch-rust/", env!("CARGO_PKG_VERSION")))
            .http_status_as_error(false)
            .max_redirects(0);
        if local {
            builder = builder.proxy(None);
        }
        Self {
            agent: builder.build().into(),
            resume: Instant::now(),
            report: Report::default(),
        }
    }

    pub fn deliver(&mut self, config: &Config, item: Submission) {
        let count = match &item {
            Submission::Occurrence(..) => 1,
            #[cfg(feature = "axum")]
            Submission::Activity(_, n) => u64::from(*n),
        };
        let mut result = Outcome::Failed;
        for _ in 0..2 {
            let wait = self.resume.saturating_duration_since(Instant::now());
            // Never hold up shutdown for a long server throttle.
            if wait > Duration::from_secs(2) {
                break;
            }
            if !wait.is_zero() {
                thread::sleep(wait);
            }
            result = send(&self.agent, config, &item);
            match result {
                Outcome::Retry(delay) => {
                    let Some(until) = Instant::now().checked_add(delay) else {
                        break;
                    };
                    self.resume = until;
                }
                _ => break,
            }
        }
        match result {
            Outcome::Accepted(admitted) => {
                self.report.accepted += u64::from(admitted);
                self.report.rejected += count - u64::from(admitted);
            }
            Outcome::Rejected => self.report.rejected += count,
            _ => self.report.failed += count,
        }
    }
}

#[derive(Deserialize)]
struct Receipt {
    id: Option<Uuid>,
    #[cfg(feature = "axum")]
    accepted: Option<u32>,
    code: Option<String>,
}

fn send(agent: &ureq::Agent, config: &Config, item: &Submission) -> Outcome {
    let (path, body) = match item {
        Submission::Occurrence(_, bytes) => ("occurrences", bytes),
        #[cfg(feature = "axum")]
        Submission::Activity(bytes, _) => ("activities", bytes),
    };
    let Ok(mut res) = agent
        .post(format!("{}/api/v1/{path}", config.url))
        .header("Content-Type", "application/json")
        .header("Accept", "application/json")
        .header("X-NativeWatch-Key", &config.key)
        .send(body.as_slice())
    else {
        return Outcome::Retry(Duration::from_millis(250));
    };

    let receipt = res
        .body_mut()
        .with_config()
        .limit(8192)
        .read_to_vec()
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Receipt>(&bytes).ok());
    match res.status().as_u16() {
        202 => match (item, receipt) {
            (Submission::Occurrence(id, _), Some(r)) if r.id == Some(*id) => Outcome::Accepted(1),
            #[cfg(feature = "axum")]
            (Submission::Activity(_, n), Some(r)) => match r.accepted {
                Some(admitted) if (1..=*n).contains(&admitted) => Outcome::Accepted(admitted),
                _ => Outcome::Failed,
            },
            _ => Outcome::Failed,
        },
        429 if receipt.and_then(|r| r.code).as_deref() == Some("event_quota_exceeded") => {
            Outcome::Rejected
        }
        408 | 429 | 500..=599 => {
            let delay = res
                .headers()
                .get("retry-after")
                .and_then(|h| h.to_str().ok())
                .and_then(retry_after)
                .unwrap_or(Duration::from_millis(250));
            Outcome::Retry(delay)
        }
        _ => Outcome::Rejected,
    }
}

fn retry_after(value: &str) -> Option<Duration> {
    const MAX_THROTTLE: Duration = Duration::from_secs(24 * 60 * 60);
    let value = value.trim();
    let delay = match value.parse::<u64>() {
        Ok(seconds) => Duration::from_secs(seconds),
        Err(_) => httpdate::parse_http_date(value)
            .ok()?
            .duration_since(SystemTime::now())
            .unwrap_or_default(),
    };
    Some(delay.min(MAX_THROTTLE))
}
