//! Express upstream channel (spec §5): Vertex AI in express mode, through
//! the official Gemini `GenerateContent` surface.
//!
//! `POST https://aiplatform.googleapis.com/v1/projects/{p}/locations/{l}/publishers/google/models/{m}:generateContent`
//! `POST .../{m}:streamGenerateContent?alt=sse`
//!
//! Auth is the express API key (`x-goog-api-key`). The OpenAI-compatible
//! endpoint (`.../endpoints/openapi/chat/completions`) is NOT usable with it:
//! it rejects API keys outright (2026-12-16 live: 401 "API keys are not
//! supported by this API. Expected OAuth2 access token"). Incremental
//! function-call arguments for the tool-call bypass come from
//! `toolConfig.functionCallingConfig.streamFunctionCallArguments` here
//! (`partialArgs` pieces per frame).

use serde_json::Value;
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

    /// Same credentials, different transport: the proxy pool hands the
    /// pipeline a client bound to one node (or the direct one) per attempt.
    pub fn with_http(&self, http: reqwest::Client) -> ExpressClient {
        ExpressClient {
            http,
            project_id: self.project_id.clone(),
            location: self.location.clone(),
            api_key: self.api_key.clone(),
        }
    }

    /// Strip the credentials from a message that is about to be logged or
    /// returned: reqwest quotes the full request URL (it contains the
    /// project id) and Google's error bodies may name the project too.
    fn redact(&self, message: String) -> String {
        redact(message, &self.project_id, &self.api_key)
    }

    fn map_send_err(&self, e: reqwest::Error) -> UpstreamError {
        map_send_err(e, &self.project_id, &self.api_key)
    }

    /// Location-pinned model path on the global host (express-mode form,
    /// project-scoped path verified live by the reference gateways).
    fn url(&self, model: &str, stream: bool) -> String {
        let action = if stream {
            "streamGenerateContent?alt=sse"
        } else {
            "generateContent"
        };
        format!(
            "https://aiplatform.googleapis.com/v1/projects/{}/locations/{}/publishers/google/models/{}:{}",
            self.project_id, self.location, model, action
        )
    }

    /// One upstream attempt. `body` is the official Gemini request as
    /// `rewrite::build_request` produced it (the model and the stream flag
    /// live in the URL, not the body). Transport / HTTP-status failures
    /// surface as Err (retryable ones before any client output allow the
    /// retry loop to run again); in-stream failures arrive as `Ev::Error`.
    pub async fn start(
        &self,
        body: Value,
        model: &str,
        stream: bool,
    ) -> Result<EvStream, UpstreamError> {
        log_outbound(&body);
        let mut req = self
            .http
            .post(self.url(model, stream))
            // Header, never `?key=`: a query string ends up in proxy logs.
            .header("x-goog-api-key", &self.api_key)
            .json(&body);
        if self.location == "global" {
            // Priority PayGo internal routing headers (spec §5.1).
            req = req
                .header("X-Vertex-AI-LLM-Request-Type", "shared")
                .header("X-Vertex-AI-LLM-Shared-Request-Type", "priority");
        }
        let resp = req.send().await.map_err(|e| self.map_send_err(e))?;
        let status = resp.status();
        if !status.is_success() {
            // Capped read (§13.2): a runaway error body must not be buffered
            // whole; 64KB is far beyond any real error message.
            let body = crate::channels::read_error_body(resp.bytes_stream()).await;
            let msg = self.redact(error_message(&body));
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
fn log_outbound(body: &Value) {
    let gc = &body["generationConfig"];
    tracing::debug!(
        thinking_config = %gc["thinkingConfig"],
        safety_settings = ?body["safetySettings"]
            .as_array()
            .map(|a| a
                .iter()
                .map(|s| s["category"].as_str().unwrap_or("?"))
                .collect::<Vec<_>>()),
        tools = body["tools"].as_array().map(Vec::len).unwrap_or(0),
        tool_config = %body["toolConfig"],
        "outbound request (post-rewrite)"
    );
}

/// `projects/<id>` → `projects/<project>` (the path form reqwest quotes;
/// a bare id replace would also hit the word "projects" itself), and the
/// bare key → `<key>`.
fn redact(message: String, project_id: &str, api_key: &str) -> String {
    let mut m = message;
    if !project_id.is_empty() {
        let path = format!("projects/{project_id}");
        if m.contains(&path) {
            m = m.replace(&path, "projects/<project>");
        }
    }
    if !api_key.is_empty() {
        m = m.replace(api_key, "<key>");
    }
    m
}

/// Transport failures before/while the request runs are retryable (§12.1).
///
/// Classified by error TYPE, not by wording. `is_connect`/`is_timeout` miss a
/// connection that dies mid-request (TLS reset, HTTP/2 GOAWAY, peer closed
/// while the request was in flight): those arrive as a plain request-phase
/// error whose message mentions neither. `is_request()` covers the whole
/// request-execution phase; builder errors (our own bad URL/JSON) are a
/// different kind and stay deterministic.
fn map_send_err(e: reqwest::Error, project_id: &str, api_key: &str) -> UpstreamError {
    let message = redact(e.to_string(), project_id, api_key);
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
/// (native Vertex shape). Fall back to a truncated raw body when it does not match.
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
    fn url_is_the_location_pinned_gemini_model_path() {
        assert_eq!(
            client("global").url("gemini-4-argon", false),
            "https://aiplatform.googleapis.com/v1/projects/proj/locations/global/publishers/google/models/gemini-4-argon:generateContent"
        );
        assert_eq!(
            client("us-central1").url("gemini-4-argon", true),
            "https://aiplatform.googleapis.com/v1/projects/proj/locations/us-central1/publishers/google/models/gemini-4-argon:streamGenerateContent?alt=sse"
        );
        // Empty location falls back to global; credentials are trimmed.
        let c = client("");
        assert_eq!(c.location, "global");
        assert_eq!(c.api_key, "key");
        assert_eq!(c.project_id, "proj");
    }

    #[test]
    fn with_http_keeps_the_credentials() {
        let c = client("global").with_http(reqwest::Client::new());
        assert_eq!(c.api_key, "key");
        assert_eq!(c.project_id, "proj");
        assert_eq!(c.location, "global");
    }

    #[test]
    fn redact_hides_project_and_key_in_messages() {
        let c = client("global");
        let m = c.redact(
            "error sending request for url (https://aiplatform.googleapis.com/v1/projects/proj/locations/global/publishers/google/models/m:generateContent) key key"
                .into(),
        );
        assert!(!m.contains("/projects/proj/"), "{m}");
        assert!(m.contains("/projects/<project>/"), "{m}");
        assert!(!m.contains("key key"));
        assert!(m.contains("<key>"));
        // The word "projects" itself survives.
        assert!(!m.contains("<project>s"), "{m}");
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
            error_message(r#"{"error":"not google"}"#),
            "{\"error\":\"not google\"}"
        );
        assert_eq!(error_message("not json"), "not json");
        assert_eq!(error_message(""), "(empty error body)");
    }
}
