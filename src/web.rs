use crate::{
    Client, Error, Level,
    delivery::Submission,
    event::{Request, timestamp},
};
use axum::{
    extract::{MatchedPath, Request as HttpRequest, State},
    middleware::Next,
    response::Response,
};
use futures_util::FutureExt;
use serde::Serialize;
use std::{
    panic::{AssertUnwindSafe, resume_unwind},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};
use uuid::Uuid;

/// Axum middleware for use with `middleware::from_fn_with_state`.
/// Each handler can extract a request-scoped `Extension<Client>`.
pub async fn track(State(mut client): State<Client>, mut req: HttpRequest, next: Next) -> Response {
    let request = Arc::new(Request {
        method: req.method().as_str().chars().take(32).collect(),
        route: req
            .extensions()
            .get::<MatchedPath>()
            .map(|path| path.as_str().chars().take(1024).collect()),
        status: Default::default(),
        reported: AtomicBool::new(false),
    });
    client.request = Some(request.clone());
    req.extensions_mut().insert(client.clone());
    let start = Instant::now();
    let response = match AssertUnwindSafe(next.run(req)).catch_unwind().await {
        Ok(response) => response,
        Err(panic) => {
            let message = panic
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
                .unwrap_or("Non-string panic payload");
            let _ = client.capture_failure(Level::Fatal, "Rust panic", message);
            resume_unwind(panic)
        }
    };

    let status = response.status();
    request.status.store(status.as_u16(), Ordering::Relaxed);
    if status.is_server_error() && !request.reported.load(Ordering::Relaxed) {
        let label = match &request.route {
            Some(route) => format!("{} {route}", request.method),
            None => request.method.clone(),
        };
        let _ = client.capture_failure(Level::Error, &format!("HTTP {}", status.as_u16()), &label);
    }
    if client.config.capture_requests {
        let _ = client.record_request(&request, status.as_u16(), start.elapsed().as_millis());
    }
    response
}

#[derive(Serialize)]
struct Batch<'a> {
    batch_id: Uuid,
    entries: [Activity<'a>; 1],
}

#[derive(Serialize)]
struct Activity<'a> {
    signal: &'static str,
    name: &'a str,
    status: String,
    duration_ms: u128,
    occurred_at: String,
    attributes: Attributes<'a>,
}

#[derive(Serialize)]
struct Attributes<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    path: Option<&'a str>,
}

impl Client {
    fn record_request(
        &self,
        request: &Request,
        status: u16,
        duration_ms: u128,
    ) -> Result<(), Error> {
        let batch = Batch {
            batch_id: Uuid::new_v4(),
            entries: [Activity {
                signal: "requests",
                name: &request.method,
                status: status.to_string(),
                duration_ms,
                occurred_at: timestamp()?,
                attributes: Attributes {
                    path: request.route.as_deref(),
                },
            }],
        };
        let body = serde_json::to_vec(&batch).map_err(|_| Error::Event)?;
        self.queue.submit(Submission::Activity(body))
    }
}
