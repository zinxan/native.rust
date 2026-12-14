//! Run with cargo run --example server and visit the printed loopback address.
//! These deliberate failures belong in a local development environment only.
use axum::{
    Extension, Router,
    http::StatusCode,
    middleware,
    routing::{get, post},
};
use nativewatch::{Client, Level};
use std::time::Duration;

async fn checkout(Extension(watch): Extension<Client>) -> (StatusCode, &'static str) {
    let err = std::io::Error::new(std::io::ErrorKind::TimedOut, "Checkout timed out");
    let _ = watch.capture_error(&err);
    (StatusCode::GATEWAY_TIMEOUT, "Try again")
}

async fn diagnostic(Extension(watch): Extension<Client>) -> Result<String, StatusCode> {
    watch
        .capture_message("Rust web diagnostic", Level::Info)
        .map(|id| id.to_string())
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
}

async fn fail() -> StatusCode {
    panic!("Checkout panic")
}

async fn unavailable() -> (StatusCode, &'static str) {
    (StatusCode::SERVICE_UNAVAILABLE, "Unavailable")
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let watch = Client::from_env()?;
    let app = Router::new()
        .route("/checkout/{id}", get(checkout))
        .route("/message", post(diagnostic))
        .route("/unavailable", get(unavailable))
        .route("/v1/orders/{id}", get(unavailable))
        .route("/v2/orders/{id}", get(unavailable))
        .route("/panic", post(fail))
        .layer(middleware::from_fn_with_state(
            watch.clone(),
            nativewatch::track,
        ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    println!("http://{}", listener.local_addr()?);
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    let report = watch.flush(Duration::from_secs(10))?;
    println!(
        "accepted={} rejected={} failed={} dropped={}",
        report.accepted, report.rejected, report.failed, report.dropped
    );
    Ok(())
}
