//! OAI-compatible port: /v1/chat/completions + /v1/models (spec §9).

pub mod emit;
pub mod parse;

use std::time::Instant;

use axum::body::Body;
use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};

use crate::app::AppState;
use crate::ir::{ApiError, ErrorKind, UpstreamError};
use crate::modelcaps;
use crate::pipeline::{self, PortEmitter};
use crate::rewrite::{self, PortKind};
use crate::router;

impl PortEmitter for emit::OaiEmitter {
    fn on_event(&mut self, ev: &crate::ir::Ev) -> Vec<bytes::Bytes> {
        emit::OaiEmitter::on_event(self, ev)
    }
    fn on_stream_end(&mut self) -> Vec<bytes::Bytes> {
        emit::OaiEmitter::on_stream_end(self)
    }
    fn on_error(&mut self, e: &UpstreamError) -> Vec<bytes::Bytes> {
        emit::OaiEmitter::on_error(self, e)
    }
    fn take_result(&mut self) -> Value {
        emit::OaiEmitter::take_result(self)
    }
}

/// GET /v1/models — every model.json entry plus its `bypass-` alias (§9.1).
pub async fn list_models(State(state): State<AppState>) -> impl IntoResponse {
    let data: Vec<Value> = router::listed_models(&state.models)
        .iter()
        .map(|m| model_entry(m.as_str()))
        .collect();
    Json(json!({ "object": "list", "data": data }))
}

fn model_entry(id: &str) -> Value {
    json!({ "id": id, "object": "model", "created": 0, "owned_by": "google" })
}

pub async fn chat_completions(
    State(state): State<AppState>,
    req: axum::extract::Request,
) -> Response {
    // Gateway-own cost baseline. The body is read and parsed HERE (not by the
    // axum Json extractor): extractor parsing happens before the handler, so
    // the extractor-based clock missed multi-MB base64 bodies entirely and
    // OAI prep_us readings were not comparable with the Gemini port's. Same
    // 64MB cap, same parse point, same clock origin on both ports.
    let received_at = Instant::now();
    let body = match read_json_body(req).await {
        Ok(b) => b,
        Err(e) => return oai_error(e),
    };
    match handle_chat(&state, &body, received_at).await {
        Ok(resp) => resp,
        Err(e) => oai_error(e),
    }
}

async fn read_json_body(req: axum::extract::Request) -> Result<Value, ApiError> {
    let bytes = axum::body::to_bytes(req.into_body(), 64 * 1024 * 1024)
        .await
        .map_err(|e| ApiError {
            status: 400,
            message: format!("failed to read request body: {e}"),
        })?;
    serde_json::from_slice(&bytes).map_err(|e| ApiError {
        status: 400,
        message: format!("invalid JSON body: {e}"),
    })
}

fn oai_error(e: ApiError) -> Response {
    let status = StatusCode::from_u16(e.status).unwrap_or(StatusCode::BAD_REQUEST);
    (
        status,
        Json(json!({
            "error": { "message": e.message, "type": "invalid_request_error", "code": e.status }
        })),
    )
        .into_response()
}

fn upstream_error_response(e: &UpstreamError) -> Response {
    let status = e.status.unwrap_or(match e.kind {
        ErrorKind::RateLimit => 429,
        ErrorKind::Auth => 403,
        ErrorKind::Project => 400,
        ErrorKind::Transport => 502,
        _ => 500,
    });
    (
        StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
        Json(json!({
            "error": {
                "message": crate::errs::client_message(e),
                "type": "upstream_error",
                "code": status,
            }
        })),
    )
        .into_response()
}

async fn handle_chat(
    state: &AppState,
    body: &Value,
    received_at: Instant,
) -> Result<Response, ApiError> {
    let mut ir = parse::parse(body)?;
    // Routing: `bypass-<model>` → tool-call bypass, `<model>-search` →
    // Google Search grounding, bare name → normal.
    let resolved = router::resolve(&state.models, &ir.model)?;
    ir.model = resolved.name;
    ir.bypass = resolved.bypass;
    ir.search = resolved.search;

    let profile = modelcaps::profile(&ir.model);

    // Fetch remote http(s) images inline before building the payload (§9.3).
    let proxied = state.config.socks5.is_some() || state.ctx.pool.ready();
    let image_client = state.ctx.image_client();
    crate::images::fetch_remote_parts(&image_client, proxied, &mut ir.contents).await;

    let payload = rewrite::build_request(
        &mut ir,
        PortKind::Oai,
        &state.config.thinking_level,
        &profile,
    );

    tracing::info!(
        model = %ir.model,
        stream = ir.stream,
        bypass = ir.bypass,
        search = ir.search,
        "chat completion"
    );

    if ir.stream {
        let em = Box::new(emit::OaiEmitter::new(&ir.model, ir.include_usage, true));
        let rx = pipeline::run_stream(&state.ctx, &ir, payload, received_at, em).await;
        Ok((
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
            ],
            Body::from_stream(pipeline::ReceiverStream::new(rx)),
        )
            .into_response())
    } else {
        let em = emit::OaiEmitter::new(&ir.model, ir.include_usage, false);
        match pipeline::run_nonstream(&state.ctx, &ir, payload, received_at, Box::new(em)).await {
            Ok(v) => Ok((StatusCode::OK, Json(v)).into_response()),
            Err(e) => Ok(upstream_error_response(&e)),
        }
    }
}
