//! Gemini-native port (spec §10): /v1beta/models* routes, dispatched
//! manually because the model segment may carry the `bypass-` routing prefix
//! and the `:generateContent` / `:streamGenerateContent` suffix.

pub mod emit;
pub mod parse;

use std::time::Instant;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};

use crate::app::AppState;
use crate::ir::{ApiError, ErrorKind, Ev, UpstreamError};
use crate::modelcaps;
use crate::pipeline::{self, PortEmitter};
use crate::rewrite::{self, PortKind};
use crate::router;

impl PortEmitter for emit::GeminiEmitter {
    fn on_event(&mut self, ev: &Ev) -> Vec<bytes::Bytes> {
        emit::GeminiEmitter::on_event(self, ev)
    }
    fn on_stream_end(&mut self) -> Vec<bytes::Bytes> {
        emit::GeminiEmitter::on_stream_end(self)
    }
    fn on_error(&mut self, e: &UpstreamError) -> Vec<bytes::Bytes> {
        emit::GeminiEmitter::on_error(self, e)
    }
    fn take_result(&mut self) -> Value {
        emit::GeminiEmitter::take_result(self)
    }
}

fn gemini_error(e: ApiError) -> Response {
    let status = StatusCode::from_u16(e.status).unwrap_or(StatusCode::BAD_REQUEST);
    (
        status,
        Json(json!({ "error": { "code": e.status, "message": e.message, "status": "INVALID_ARGUMENT" } })),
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
                "code": status,
                "message": crate::errs::client_message(e),
                "status": emit::status_name(e.kind),
            }
        })),
    )
        .into_response()
}

/// Unified dispatcher for everything under /v1beta/.
pub async fn dispatch(State(state): State<AppState>, req: Request) -> Response {
    // Gateway-own cost baseline: starts before the body is read, so prep_us
    // on this port includes the JSON body parse (same clock origin as the OAI
    // port, which reads its body inside the handler for exactly this reason).
    let received_at = Instant::now();
    let path = req.uri().path().to_string();
    let Some(rest) = path.strip_prefix("/v1beta/") else {
        return gemini_error(ApiError {
            status: 404,
            message: "not found".into(),
        });
    };
    if rest == "models" {
        return list_models(&state);
    }
    let Some(after) = rest.strip_prefix("models/") else {
        return gemini_error(ApiError {
            status: 404,
            message: format!("unknown path {path}"),
        });
    };

    // Percent-decode (clients may encode the '/' of a `bypass/` prefix as
    // %2F), then split "model:operation" (the model segment may itself
    // contain '/').
    let after = percent_encoding::percent_decode_str(after)
        .decode_utf8()
        .map(|c| c.into_owned())
        .unwrap_or_else(|_| after.to_string());
    let (model, op) = match after.rsplit_once(':') {
        Some(pair) => pair,
        None => {
            // GET single model info
            if req.method() != axum::http::Method::GET {
                return gemini_error(ApiError {
                    status: 405,
                    message: "method not allowed for model info".into(),
                });
            }
            return match router::resolve(&state.models, &after) {
                Ok(r) => single_model(&r.name),
                Err(e) => gemini_error(e),
            };
        }
    };

    let body = match read_json_body(req).await {
        Ok(b) => b,
        Err(e) => return gemini_error(e),
    };

    match op {
        "generateContent" => handle(state, model.to_string(), false, body, received_at).await,
        "streamGenerateContent" => handle(state, model.to_string(), true, body, received_at).await,
        other => gemini_error(ApiError {
            status: 404,
            message: format!("unsupported operation {other:?}"),
        }),
    }
}

async fn read_json_body(req: Request) -> Result<Value, ApiError> {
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

fn list_models(state: &AppState) -> Response {
    let models: Vec<Value> = router::listed_models(&state.models)
        .iter()
        .map(|m| {
            json!({
                "name": format!("models/{m}"),
                "displayName": m,
                "supportedGenerationMethods": ["generateContent", "streamGenerateContent"],
            })
        })
        .collect();
    Json(json!({ "models": models })).into_response()
}

fn single_model(name: &str) -> Response {
    Json(json!({
        "name": format!("models/{name}"),
        "displayName": name,
        "supportedGenerationMethods": ["generateContent", "streamGenerateContent"],
    }))
    .into_response()
}

async fn handle(
    state: AppState,
    model: String,
    stream: bool,
    body: Value,
    received_at: Instant,
) -> Response {
    match handle_inner(&state, &model, stream, &body, received_at).await {
        Ok(resp) => resp,
        Err(e) => gemini_error(e),
    }
}

async fn handle_inner(
    state: &AppState,
    model: &str,
    stream: bool,
    body: &Value,
    received_at: Instant,
) -> Result<Response, ApiError> {
    let mut ir = parse::parse(model, stream, body)?;
    // Routing: `bypass-<model>` (or `bypass/<model>`) → tool-call bypass,
    // `<model>-search` → Google Search grounding.
    let resolved = router::resolve(&state.models, &ir.model)?;
    ir.model = resolved.name;
    ir.bypass = resolved.bypass;
    ir.search = resolved.search;

    let profile = modelcaps::profile(&ir.model);

    let proxied = state.config.socks5.is_some() || state.ctx.pool.ready();
    let image_client = state.ctx.image_client();
    crate::images::fetch_remote_parts(&image_client, proxied, &mut ir.contents).await;

    let payload = rewrite::build_request(
        &mut ir,
        PortKind::Gemini,
        &state.config.thinking_level,
        &profile,
    );

    tracing::info!(
        model = %ir.model,
        stream = ir.stream,
        bypass = ir.bypass,
        search = ir.search,
        "gemini generate"
    );

    if stream {
        let em = Box::new(emit::GeminiEmitter::new(&ir.model, true));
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
        let em = emit::GeminiEmitter::new(&ir.model, false);
        match pipeline::run_nonstream(&state.ctx, &ir, payload, received_at, Box::new(em)).await {
            Ok(v) => Ok((StatusCode::OK, Json(v)).into_response()),
            Err(e) => Ok(upstream_error_response(&e)),
        }
    }
}

#[cfg(test)]
mod dispatch_tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use axum::routing::any;
    use tower::ServiceExt;

    fn state_with(express: bool) -> AppState {
        let cfg = crate::config::Config {
            api_key: "k".into(),
            port: 8080,
            socks5: None,
            express: crate::config::ExpressConfig {
                api_key: if express {
                    "AQ.test-key".into()
                } else {
                    String::new()
                },
                project_id: "p".into(),
                location: "global".into(),
            },
            thinking_level: String::new(),
            retry: Default::default(),
        };
        let models = crate::config::ModelFile {
            models: vec!["m1".to_string()],
            alias_map: Default::default(),
        };
        AppState::build(cfg, models).expect("test state builds")
    }

    async fn req(state: AppState, method: &str, path: &str, body: &str) -> (StatusCode, String) {
        let app = axum::Router::new()
            .route("/v1beta/{*rest}", any(dispatch))
            .with_state(state);
        let request = Request::builder()
            .method(method)
            .uri(format!("http://test{path}"))
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let resp = app.oneshot(request).await.unwrap();
        let status = resp.status();
        let bytes = http_body_util::BodyExt::collect(resp.into_body())
            .await
            .unwrap()
            .to_bytes();
        (status, String::from_utf8_lossy(&bytes).to_string())
    }

    const CHAT: &str = r#"{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}"#;

    #[tokio::test]
    async fn unconfigured_express_is_a_clear_400() {
        // No upstream call is attempted without credentials.
        let state = state_with(false);
        let (status, body) = req(state, "POST", "/v1beta/models/m1:generateContent", CHAT).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("express.api_key"), "{body}");
    }

    #[tokio::test]
    async fn unknown_model_is_404_including_bypass_aliases() {
        let state = state_with(true);
        let (status, body) = req(
            state.clone(),
            "POST",
            "/v1beta/models/nope:generateContent",
            CHAT,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(body.contains("not in model.json"), "{body}");
        let (status, _) = req(
            state.clone(),
            "POST",
            "/v1beta/models/bypass-nope:generateContent",
            CHAT,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn model_list_pairs_every_entry_with_its_bypass_alias() {
        let state = state_with(true);
        let (status, body) = req(state, "GET", "/v1beta/models", "").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains(r#""name":"models/m1""#), "{body}");
        assert!(body.contains(r#""name":"models/bypass-m1""#), "{body}");
    }

    #[tokio::test]
    async fn model_info_resolves_bypass_aliases() {
        let state = state_with(true);
        let (status, body) = req(state.clone(), "GET", "/v1beta/models/bypass-m1", "").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains(r#""name":"models/m1""#), "{body}");
        let (status, _) = req(state.clone(), "DELETE", "/v1beta/models/m1", "").await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    }

    #[tokio::test]
    async fn unsupported_operation_is_404() {
        let state = state_with(true);
        let (status, body) = req(state, "POST", "/v1beta/models/m1:countTokens", "{}").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(body.contains("unsupported operation"), "{body}");
    }
}
