use crate::{
    Client, Error, Level,
    event::{Request, timestamp},
};
use axum::{
    extract::{MatchedPath, Request as HttpRequest, State},
    middleware::Next,
    response::Response,
};
use futures_util::FutureExt;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    panic::{AssertUnwindSafe, resume_unwind},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};

/// Axum middleware for use with `middleware::from_fn_with_state`.
/// Each handler can extract a request-scoped `Extension<Client>`.
pub async fn track(State(mut client): State<Client>, mut req: HttpRequest, next: Next) -> Response {
    let template = req.extensions().get::<MatchedPath>().cloned();
    let request = Arc::new(Request {
        method: req.method().as_str().chars().take(32).collect(),
        route: template
            .as_ref()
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
            let _ = client.capture_failure(Level::Fatal, "Rust panic", message, None);
            resume_unwind(panic)
        }
    };

    let status = response.status();
    request.status.store(status.as_u16(), Ordering::Relaxed);
    if status.is_server_error() && !request.reported.load(Ordering::Relaxed) {
        let kind = format!("HTTP {}", status.as_u16());
        let label = match &template {
            Some(route) => format!("{} {}", request.method, route.as_str()),
            None => request.method.clone(),
        };
        // Preserve version numbers even when an exceptionally long route must be hashed.
        let group = if label.len() > 255 {
            format!("sha256:{:x}", Sha256::digest(label.as_bytes()))
        } else {
            label.clone()
        };
        let fingerprint = vec![kind.clone(), group];
        let _ = client.capture_failure(Level::Error, &kind, &label, Some(fingerprint));
    }
    if client.config.capture_requests {
        let _ = client.record_request(&request, status.as_u16(), start.elapsed().as_millis());
    }
    response
}

#[derive(Serialize)]
pub(crate) struct Activity {
    signal: &'static str,
    name: String,
    status: String,
    duration_ms: u128,
    occurred_at: String,
    attributes: Attributes,
}

#[derive(Serialize)]
struct Attributes {
    #[serde(skip_serializing_if = "Option::is_none")]
    path: Option<String>,
}

impl Client {
    fn record_request(
        &self,
        request: &Request,
        status: u16,
        duration_ms: u128,
    ) -> Result<(), Error> {
        self.queue.record(Activity {
            signal: "requests",
            name: request.method.clone(),
            status: status.to_string(),
            duration_ms,
            occurred_at: timestamp()?,
            attributes: Attributes {
                path: request.route.clone(),
            },
        })
    }
}
