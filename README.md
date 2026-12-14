# NativeWatch for Rust

Report errors from a Rust web service to a NativeWatch **Web** project. Use Rust 1.89+ and the project's **Server** key. The crate runs independently of PHP and includes Axum 0.8 middleware.

## Install

Run this command in the directory containing your application's `Cargo.toml`.

```sh
cargo add nativewatch --git https://github.com/zinxan/native.rust --tag v0.1.2
```

For manual reporting without Axum, add `--no-default-features` to the install command.

### Install from a source archive

If you downloaded the NativeWatch Rust archive, use these commands instead. Keep the extracted crate in the project for subsequent builds.

```sh
tar -xzf native-rust-0.1.2.tar.gz
cargo add --path ./native-rust
```

## Configure the server

Set the server environment before starting your app. The SDK reads the process environment directly. Unset or empty optional settings use `https://native.watch`, `production` and no release. The Server key is required.

```sh
export NATIVEWATCH_KEY=nw_your_server_key
export NATIVEWATCH_URL=https://native.watch
export NATIVEWATCH_RELEASE=2.4.0
export NATIVEWATCH_ENVIRONMENT=production
```

## Connect Axum

In an application using Axum 0.8 and Tokio with the macros, rt-multi-thread and signal features, add the middleware after defining routes.

```rust
use axum::{Router, middleware, routing::get};
use nativewatch::Client;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let watch = Client::from_env()?;
    let app = Router::new()
        .route("/hello", get(|| async { "Hello" }))
        .layer(middleware::from_fn_with_state(watch.clone(), nativewatch::track));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
    axum::serve(listener, app)
        .with_graceful_shutdown(async { let _ = tokio::signal::ctrl_c().await; })
        .await?;
    println!("{:?}", watch.flush(Duration::from_secs(10))?);
    Ok(())
}
```

The middleware reports unhandled 5xx responses and unwinding panics, then resumes the original panic. It leaves process-wide panic hooks unchanged. Panics carry their message and route context. The SDK cannot recover a stack after unwinding or capture an abort.

Extract `axum::Extension<Client>` to report handled errors from a handler. The request-scoped client captures the call site's file and line and suppresses a duplicate generic 5xx report, even when the queue is full. Handled errors group by error type, source file and line, plus the method and route template when available. Moving the call to a different line can start a new issue.

```rust
async fn checkout(axum::Extension(watch): axum::Extension<nativewatch::Client>) -> axum::http::StatusCode {
    let err = std::io::Error::new(std::io::ErrorKind::TimedOut, "Checkout timed out");
    let _ = watch.capture_error(&err);
    axum::http::StatusCode::GATEWAY_TIMEOUT
}
```

For a one-off diagnostic in a development build, call the following after setup. Look up the returned ID in your project after processing.

```rust
let id = watch.capture_message("Rust web diagnostic", nativewatch::Level::Info)?;
```

An ID identifies a queued event. Call the blocking `flush` outside request handling to inspect cumulative accepted, rejected, failed and dropped counts. For other frameworks, disable the default `axum` feature and use the manual APIs. Construct a client from explicit settings with `Client::new(nativewatch::Config::new(key))`.

## Run the local example

With the environment above set to a development project, run `cargo run --example server` in the package directory. Visit `/checkout/42` on the printed loopback address for a handled timeout, or POST to `/message` for an event ID. The example also provides `/unavailable` and a deliberate POST `/panic`. Stop it with Ctrl+C. Keep these routes out of production.

## Privacy, usage and delivery

- Loopback ingestion bypasses environment proxies. The middleware uses Axum's matched route template. It omits raw URLs, path parameters, unmatched paths, request headers, bodies, cookies, IP addresses, hostnames and absolute source paths. Messages, error strings and panic values can contain personal information. Use safe messages and gate reporting on visitor consent where required.
- Set `NATIVEWATCH_CAPTURE_REQUESTS=true` to report method, route template, status and duration for completed requests. This is off by default. Each activity counts as an additional event.
- Remote ingestion requires HTTPS. HTTP is allowed for loopback. The SDK never follows redirects. Rustls uses the bundled Mozilla root certificates. A self-hosted endpoint must present a chain trusted by those roots. Adding a private CA only to the host certificate store has no effect.
- Errors and optional request tracking have separate 128-entry queues and retry timers. The SDK batches up to 64 activities over 100 ms. A flush sends partial batches immediately. If only part of a batch fits the monthly allowance, NativeWatch keeps the first requests that fit. The delivery report counts accepted and rejected requests individually.
- A full queue drops new work. A manual capture reports that failure to the caller. Each worker retries transient failures once using the original ID, honors Retry-After up to 24 hours and treats exhausted monthly quota as rejection. During backoff longer than two seconds, submissions to that worker count as failed. Queues are in memory only.
- Set `NATIVEWATCH_RELEASE` to your application's deploy ID or Git SHA to filter errors by release. Automatic 5xx reports group by HTTP status, method and registered route, keeping `/v1/orders/{id}` and `/v2/orders/{id}` separate.
- For browser JavaScript errors, use the hosted script with a separate **Browser** key and allowed origins. Never embed a Server key in HTML.

MIT licensed.
