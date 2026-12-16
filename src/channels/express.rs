//! Express upstream channel (spec §5): Vertex AI in express mode, through
//! the OpenAI-compatible endpoint only.
//!
//! `POST https://aiplatform.googleapis.com/v1/projects/{p}/locations/{l}/endpoints/openapi/chat/completions`
//!
//! Why this surface and not the native Gemini one: it is the only Vertex
//! surface that streams function-call arguments incrementally
//! (`extra_body.google.stream_function_call_arguments`), which the
//! tool-call bypass needs to stream at all — the native `:streamGenerateContent`
//! delivers a functionCall in one piece once the whole call is generated.

use serde_json::{json, Value};
use tokio::sync::mpsc;

use crate::channels::EvStream;
use crate::config::ExpressConfig;
use crate::errs;
use crate::ir::{ErrorKind, Ev, UpstreamError};

#[derive(Clone)]
pub struct ExpressClient {
    http: reqwest::Client,
    project_id: String,
    location: String,
    api_key: String,
}

impl ExpressClient {
    pub fn new(http: reqwest::Client, cfg: &ExpressConfig) -> Self {
        ExpressClient {
            http,
            project_id: cfg.project_id.trim().to_string(),
            location: if cfg.location.trim().is_empty() {
                "global".to_string()
            } else {
                cfg.location.trim().to_string()
            },
            api_key: cfg.api_key.trim().to_string(),
        }
    }

    /// Location-pinned OpenAI-compatible endpoint (express-mode project path).
    fn url(&self) -> String {
        format!(
            "https://aiplatform.googleapis.com/v1/projects/{}/locations/{}/endpoints/openapi/chat/completions",
            self.project_id, self.location
        )
    }

    /// One upstream attempt. `body` is the rewritten chat.completions request
    /// as `rewrite::build_request` produced it; `model` and `stream` are set
    /// here. Transport / HTTP-status failures surface as Err (retryable ones
    /// before any client output allow the retry loop to run again);
    /// in-stream failures arrive as `Ev::Error`.
    pub async fn start(
        &self,
        mut body: Value,
        model: &str,
        stream: bool,
    ) -> Result<EvStream, UpstreamError> {
        if let Some(obj) = body.as_object_mut() {
            obj.insert("model".into(), json!(format!("google/{model}")));
            obj.insert("stream".into(), json!(stream));
        }
        log_outbound(&body, stream);
        let mut req = self
            .http
            .post(self.url())
            // Express API key in both accepted spellings: Bearer per the
            // OpenAI-compatible endpoint docs, x-goog-api-key per the
            // express-mode docs.
            .header("authorization", format!("Bearer {}", self.api_key))
            .header("x-goog-api-key", &self.api_key)
            .json(&body);
        if self.location == "global" {
            // Priority PayGo internal routing headers (spec §5.1).
            req = req
                .header("X-Vertex-AI-LLM-Request-Type", "shared")
                .header("X-Vertex-AI-LLM-Shared-Request-Type", "priority");
        }
        let resp = req.send().await.map_err(map_send_err)?;
        let status = resp.status();
        if !status.is_success() {
            // Capped read (§13.2): a runaway error body must not be buffered
            // whole; 64KB is far beyond any real error message.
            let body = crate::channels::read_error_body(resp.bytes_stream()).await;
            let msg = error_message(&body);
            return Err(errs::classify_error(Some(status.as_u16()), msg));
        }
        let (tx, rx) = mpsc::channel::<Ev>(64);
        // The pump handle travels with the EvStream: dropping the stream
        // ABORTS this task, which drops the upstream response and closes its
        // HTTP/2 stream — that is what makes the upstream stop generating when
        // the client cancels (spec §12.3). It matters most for the
        // non-streaming pump, which performs no send at all before the whole
        // body has been read and therefore cannot notice a gone client itself.
        let pump = if stream {
            tokio::spawn(crate::channels::pump_sse(resp.bytes_stream(), tx))
        } else {
            // Streaming accumulation with the 64MB cap inside pump_single:
            // an unbounded whole-body read is a memory red line.
            tokio::spawn(crate::channels::pump_single(resp.bytes_stream(), tx))
        };
        Ok(EvStream::new(rx, pump))
    }
}

/// DEBUG log of the outbound request's rewritten knobs (contents excluded:
/// they carry user text and large base64 images).
fn log_outbound(body: &Value, stream: bool) {
    let google = &body["extra_body"]["google"];
    tracing::debug!(
        stream,
        model = %body["model"],
        thinking_config = %google["thinking_config"],
        safety_settings = ?google["safety_settings"]
            .as_array()
            .map(|a| a
                .iter()
                .map(|s| s["category"].as_str().unwrap_or("?"))
                .collect::<Vec<_>>()),
        tools = body["tools"].as_array().map(Vec::len).unwrap_or(0),
        "outbound request (post-rewrite)"
    );
}

/// Transport failures before/while the request runs are retryable (§12.1).
///
/// Classified by error TYPE, not by wording. `is_connect`/`is_timeout` miss a
/// connection that dies mid-request (TLS reset, HTTP/2 GOAWAY, peer closed
/// while the request was in flight): those arrive as a plain request-phase
/// error whose message mentions neither. `is_request()` covers the whole
/// request-execution phase; builder errors (our own bad URL/JSON) are a
/// different kind and stay deterministic.
fn map_send_err(e: reqwest::Error) -> UpstreamError {
    let message = e.to_string();
    if e.is_connect()
        || e.is_timeout()
        || e.is_request()
        || message.to_lowercase().contains("timeout")
    {
        UpstreamError {
            kind: ErrorKind::Transport,
            status: None,
            message,
        }
    } else {
        errs::classify_error(None, message)
    }
}

/// Upstream error body: `{"error":{"code":N,"message":"...","status":"..."}}`
/// (native Vertex shape) or `{"error":{"message":"...","type":"...","code":N}}`
/// (OpenAI shape). Fall back to a truncated raw body when neither matches.
pub fn error_message(body: &str) -> String {
    if let Ok(v) = serde_json::from_str::<Value>(body) {
        if let Some(msg) = v
            .get("error")
            .and_then(|e| e.get("message"))
            .and_then(Value::as_str)
        {
            return msg.to_string();
        }
    }
    let truncated: String = body.chars().take(300).collect();
    if truncated.is_empty() {
        "(empty error body)".to_string()
    } else {
        truncated
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client(location: &str) -> ExpressClient {
        let cfg = ExpressConfig {
            api_key: " key ".into(),
            project_id: " proj ".into(),
            location: location.into(),
        };
        ExpressClient::new(reqwest::Client::new(), &cfg)
    }

    #[test]
    fn url_is_the_location_pinned_openai_compatible_endpoint() {
        assert_eq!(
            client("global").url(),
            "https://aiplatform.googleapis.com/v1/projects/proj/locations/global/endpoints/openapi/chat/completions"
        );
        assert_eq!(
            client("us-central1").url(),
            "https://aiplatform.googleapis.com/v1/projects/proj/locations/us-central1/endpoints/openapi/chat/completions"
        );
        // Empty location falls back to global; credentials are trimmed.
        let c = client("");
        assert_eq!(c.location, "global");
        assert_eq!(c.api_key, "key");
        assert_eq!(c.project_id, "proj");
    }

    #[test]
    fn error_message_extracts_nested_field() {
        assert_eq!(
            error_message(
                r#"{"error":{"code":429,"message":"quota","status":"RESOURCE_EXHAUSTED"}}"#
            ),
            "quota"
        );
        assert_eq!(
            error_message(
                r#"{"error":{"message":"bad","type":"invalid_request_error","code":400}}"#
            ),
            "bad"
        );
        assert_eq!(error_message("not json"), "not json");
        assert_eq!(error_message(""), "(empty error body)");
    }
}
