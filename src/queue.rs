#[cfg(feature = "axum")]
use crate::web::Activity;
use crate::{
    Config, Error,
    delivery::{Delivery, Report, Submission},
};
use crossbeam_channel::{Receiver, Sender, bounded};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

#[derive(Clone)]
pub(crate) struct Queue {
    events: Worker,
    #[cfg(feature = "axum")]
    requests: Option<Worker>,
}

impl Queue {
    pub fn start(config: Arc<Config>, local: bool) -> Result<Self, Error> {
        let events = Worker::start(config.clone(), local, "nativewatch-events")?;
        Ok(Self {
            events,
            #[cfg(feature = "axum")]
            requests: if config.capture_requests {
                Some(Worker::start(config, local, "nativewatch-requests")?)
            } else {
                None
            },
        })
    }

    pub fn submit(&self, item: Submission) -> Result<(), Error> {
        self.events.submit(Job::Send(item))
    }

    #[cfg(feature = "axum")]
    pub fn record(&self, activity: Activity) -> Result<(), Error> {
        self.requests
            .as_ref()
            .ok_or(Error::Closed)?
            .submit(Job::Record(activity))
    }

    pub fn flush(&self, timeout: Duration) -> Result<Report, Error> {
        #[cfg(feature = "axum")]
        if let Some(requests) = &self.requests {
            let start = Instant::now();
            let events = self.events.flush(timeout)?;
            let activities = requests.flush(timeout.saturating_sub(start.elapsed()))?;
            return Ok(Report {
                accepted: events.accepted + activities.accepted,
                rejected: events.rejected + activities.rejected,
                failed: events.failed + activities.failed,
                dropped: events.dropped + activities.dropped,
            });
        }
        self.events.flush(timeout)
    }
}

#[derive(Clone)]
struct Worker {
    tx: Sender<Job>,
    dropped: Arc<AtomicU64>,
}

enum Job {
    Send(Submission),
    #[cfg(feature = "axum")]
    Record(Activity),
    Flush(Sender<Report>),
}

impl Worker {
    fn start(config: Arc<Config>, local: bool, name: &str) -> Result<Self, Error> {
        let (tx, rx) = bounded(128);
        let dropped = Arc::new(AtomicU64::new(0));
        let counter = dropped.clone();
        thread::Builder::new()
            .name(name.into())
            .spawn(move || run(&config, local, rx, counter))?;
        Ok(Self { tx, dropped })
    }

    fn submit(&self, job: Job) -> Result<(), Error> {
        self.tx.try_send(job).map_err(|err| {
            if err.is_full() {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                Error::Full
            } else {
                Error::Closed
            }
        })
    }

    fn flush(&self, timeout: Duration) -> Result<Report, Error> {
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

fn run(config: &Config, local: bool, rx: Receiver<Job>, dropped: Arc<AtomicU64>) {
    let mut delivery = Delivery::new(local);
    let mut pending = None;
    while let Some(job) = pending.take().or_else(|| rx.recv().ok()) {
        match job {
            Job::Flush(reply) => {
                delivery.report.dropped = dropped.load(Ordering::Relaxed);
                let _ = reply.send(delivery.report);
            }
            Job::Send(item) => delivery.deliver(config, item),
            #[cfg(feature = "axum")]
            Job::Record(first) => {
                let (batch, next) = collect_batch(first, &rx);
                pending = next;
                let count = batch.entries.len() as u32;
                match serde_json::to_vec(&batch) {
                    Ok(body) => delivery.deliver(config, Submission::Activity(body, count)),
                    Err(_) => delivery.report.failed += u64::from(count),
                }
            }
        }
    }
}

#[cfg(feature = "axum")]
#[derive(serde::Serialize)]
struct Batch {
    batch_id: uuid::Uuid,
    allow_partial: bool,
    entries: Vec<Activity>,
}

// A flush or shutdown seals the batch immediately. Process the flush only after its receipt.
#[cfg(feature = "axum")]
fn collect_batch(first: Activity, rx: &Receiver<Job>) -> (Batch, Option<Job>) {
    let mut batch = Batch {
        batch_id: uuid::Uuid::new_v4(),
        allow_partial: true,
        entries: vec![first],
    };
    let until = Instant::now() + Duration::from_millis(100);
    while batch.entries.len() < 64 {
        match rx.recv_deadline(until) {
            Ok(Job::Record(entry)) => batch.entries.push(entry),
            Ok(next) => return (batch, Some(next)),
            Err(_) => break,
        }
    }
    (batch, None)
}
