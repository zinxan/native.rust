use crate::{Config, Error};
use crossbeam_channel::{Receiver, Sender, bounded};
use serde::Deserialize;
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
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

#[derive(Clone)]
pub(crate) struct Queue {
    tx: Sender<Job>,
    dropped: Arc<AtomicU64>,
}

enum Job {
    Send(Submission),
    Flush(Sender<Report>),
}

pub(crate) enum Submission {
    Occurrence(Uuid, Vec<u8>),
    #[cfg(feature = "axum")]
    Activity(Vec<u8>),
}

impl Queue {
    pub fn start(config: Arc<Config>) -> Result<Self, Error> {
        let (tx, rx) = bounded(128);
        let dropped = Arc::new(AtomicU64::new(0));
        let counter = dropped.clone();
        thread::Builder::new()
            .name("nativewatch".into())
            .spawn(move || run(&config, rx, counter))?;
        Ok(Self { tx, dropped })
    }

    pub fn submit(&self, submission: Submission) -> Result<(), Error> {
        self.tx.try_send(Job::Send(submission)).map_err(|err| {
            if err.is_full() {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                Error::Full
            } else {
                Error::Closed
            }
        })
    }

    pub fn flush(&self, timeout: Duration) -> Result<Report, Error> {
        let start = Instant::now();
        let (tx, rx) = bounded(1);
        self.tx.send_timeout(Job::Flush(tx), timeout).map_err(|e| {
            if e.is_timeout() {
                Error::Timeout
            } else {
                Error::Closed
            }
        })?;
        rx.recv_timeout(timeout.saturating_sub(start.elapsed()))
            .map_err(|e| {
                if e.is_timeout() {
                    Error::Timeout
                } else {
                    Error::Closed
                }
            })
    }
}

enum Outcome {
    Accepted,
    Rejected,
    Failed,
    Retry(Duration),
}

fn run(config: &Config, rx: Receiver<Job>, dropped: Arc<AtomicU64>) {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(5)))
        .user_agent(concat!("nativewatch-rust/", env!("CARGO_PKG_VERSION")))
        .http_status_as_error(false)
        .max_redirects(0)
        .build()
        .into();
    let mut report = Report::default();
    let mut resume = Instant::now();
    for job in rx {
        let item = match job {
            Job::Flush(reply) => {
                report.dropped = dropped.load(Ordering::Relaxed);
                let _ = reply.send(report);
                continue;
            }
            Job::Send(item) => item,
        };
        let mut result = Outcome::Failed;
        for _ in 0..2 {
            let wait = resume.saturating_duration_since(Instant::now());
            // Never hold up shutdown for a long server throttle.
            if wait > Duration::from_secs(2) {
                break;
            }
            if !wait.is_zero() {
                thread::sleep(wait);
            }
            result = send(&agent, config, &item);
            match result {
                Outcome::Retry(delay) => {
                    let Some(until) = Instant::now().checked_add(delay) else {
                        break;
                    };
                    resume = until;
                }
                _ => break,
            }
        }
        match result {
            Outcome::Accepted => report.accepted += 1,
            Outcome::Rejected => report.rejected += 1,
            _ => report.failed += 1,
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
        Submission::Activity(bytes) => ("activities", bytes),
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
            (Submission::Occurrence(id, _), Some(r)) if r.id == Some(*id) => Outcome::Accepted,
            #[cfg(feature = "axum")]
            (Submission::Activity(_), Some(r)) if r.accepted == Some(1) => Outcome::Accepted,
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
