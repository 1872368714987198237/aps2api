//! aps2api — Vertex Gemini (express mode) 2api proxy.
//!
//! Boot (spec §1.3/M0): load config.yaml + model.json (+ optional
//! nodes.yaml) from the binary's own directory (fallback: CWD for `cargo
//! run` dev) → build outbound clients → start the proxy pool → axum serve.
//! Any config problem prints a field-naming error and exits.

mod app;
mod auth;
mod bypass;
mod channels;
mod config;
mod errs;
mod gemini_port;
mod httpx;
mod images;
mod ir;
mod modelcaps;
mod nodes;
mod oai;
mod pipeline;
mod retry;
mod rewrite;
mod router;

use std::time::Instant;

use axum::extract::{Request, State};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use axum::{Json, Router};

use crate::app::AppState;

async fn health() -> impl IntoResponse {
    Json(serde_json::json!({ "status": "ok" }))
}

/// GET /nodes — proxy pool state: node list with health, scores, benches.
async fn nodes_handler(State(state): State<AppState>) -> impl IntoResponse {
    Json(state.ctx.pool.stats().await)
}

async fn log_request(req: Request, next: Next) -> Response {
    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    let started = Instant::now();
    let resp = next.run(req).await;
    tracing::info!(
        method = %method,
        path = %path,
        status = resp.status().as_u16(),
        elapsed_ms = started.elapsed().as_millis() as u64,
        "request"
    );
    resp
}

/// Is another aps2api process alive? (Linux/Android: /proc scan by
/// argv[0]; elsewhere unknown.)
fn another_instance_running() -> bool {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        let me = std::process::id();
        let Ok(entries) = std::fs::read_dir("/proc") else {
            return false;
        };
        for entry in entries.flatten() {
            let Ok(pid) = entry.file_name().to_string_lossy().parse::<u32>() else {
                continue;
            };
            if pid == me {
                continue;
            }
            let Ok(cmd) = std::fs::read(entry.path().join("cmdline")) else {
                continue;
            };
            let argv0 = cmd.split(|b| *b == 0).next().unwrap_or_default();
            if std::str::from_utf8(argv0)
                .map(|s| {
                    s.rsplit('/')
                        .next()
                        .unwrap_or(s)
                        .eq_ignore_ascii_case("aps2api")
                })
                .unwrap_or(false)
            {
                return true;
            }
        }
    }
    false
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("shutdown requested; draining in-flight requests");
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_target(false)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cfg = config::load_config();
    let models = config::load_models();
    tracing::info!(
        port = cfg.port,
        proxy = cfg.socks5.is_some(),
        models = models.models.len(),
        "config loaded"
    );

    let port = cfg.port;
    let bind_addr = format!("0.0.0.0:{}", cfg.port);
    let state = AppState::build(cfg, models).unwrap_or_else(|e| {
        eprintln!("aps2api: {e}");
        std::process::exit(1);
    });
    let pool = state.ctx.pool.clone();

    let protected = Router::new()
        .route("/v1/models", get(oai::list_models))
        .route("/v1/chat/completions", post(oai::chat_completions))
        // The model segment may carry a routing prefix and a ':operation'
        // suffix — dispatched manually inside (spec §10.1).
        .route("/v1beta/{*rest}", any(gemini_port::dispatch))
        .route("/nodes", get(nodes_handler))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            auth::require_api_key,
        ))
        // axum's default body limit is 2MB and would 413 image-bearing
        // requests (base64 data URLs); match the Gemini port's explicit
        // 64MB cap (§9.2/§10.2).
        .layer(axum::extract::DefaultBodyLimit::max(64 * 1024 * 1024));

    let app = Router::new()
        .route("/health", get(health))
        .merge(protected)
        .layer(middleware::from_fn(log_request))
        .with_state(state);

    let listener = match tokio::net::TcpListener::bind(&bind_addr).await {
        Ok(l) => l,
        Err(e) => {
            // Not a panic: a clear line and a non-zero exit. The usual cause
            // is a second aps2api started while the first one still runs.
            tracing::error!(
                port,
                error = %e,
                other_instance = another_instance_running(),
                "cannot bind the port: another aps2api instance (or another app) is listening on it; stop it first"
            );
            eprintln!(
                "aps2api: cannot bind {bind_addr}: {e} — the port is taken (another aps2api instance still running?)"
            );
            std::process::exit(1);
        }
    };
    tracing::info!("listening on http://{bind_addr}");

    // Proxy pool: loads the subscriptions, extracts/starts the embedded
    // mihomo core in the background; requests go direct until it is up.
    // Started only after the port is bound: a second aps2api instance
    // fails on the bind above and never gets to spawn a core of its own.
    pool.start();

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .expect("server terminated unexpectedly");
    // Requests have drained; now the core may go.
    nodes::shutdown(&pool).await;
}
