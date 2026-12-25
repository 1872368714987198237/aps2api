//! Internal representation (ir): a Gemini-shaped payload plus request meta.
//! Both client-facing ports (OAI / Gemini) parse into this shape; the rewrite
//! layer turns it into the official Gemini `GenerateContentRequest` (§8).

use serde_json::Value;

/// Parsed, normalized client request (pre-rewrite; §8 cleaning happens in the
/// rewrite layer right before serialization).
#[derive(Debug, Clone)]
pub struct Ir {
    /// Requested model name, routing prefix included. The handler resolves it
    /// through `router::resolve` and overwrites it with the listed name.
    pub model: String,
    /// True when the request was routed to the tool-call bypass variant
    /// (`bypass-<model>`): the pipeline injects the transport tool and turns
    /// its `content` argument back into text (bypass.rs).
    pub bypass: bool,
    /// True when the request was routed to the Google Search variant
    /// (`<model>-search`): the rewrite layer adds the `googleSearch` tool
    /// and the emitters surface `groundingMetadata` (mutually exclusive
    /// with `bypass`).
    pub search: bool,
    pub stream: bool,
    /// Gemini content objects: {"role": "user"|"model", "parts": [...]}.
    pub contents: Vec<Value>,
    /// systemInstruction in camelCase shape, when present.
    pub system: Option<Value>,
    /// Client-provided sampling knobs (camelCase, cleaned of forbidden keys);
    /// the §8.2 whitelist is enforced at rewrite time.
    pub generation_config: Value,
    /// OAI stream_options.include_usage (Gemini port always leaves false;
    /// usage is part of the native protocol there).
    pub include_usage: bool,
}

impl Ir {
    pub fn new(model: String, stream: bool) -> Self {
        Ir {
            model,
            bypass: false,
            search: false,
            stream,
            contents: Vec::new(),
            system: None,
            generation_config: serde_json::Map::new().into(),
            include_usage: false,
        }
    }
}

/// Port-layer parse failure: HTTP status + message; each port formats it in
/// its own wire shape (spec §14.3).
#[derive(Debug, Clone)]
pub struct ApiError {
    pub status: u16,
    pub message: String,
}

impl ApiError {
    pub fn bad_request(message: impl Into<String>) -> Self {
        ApiError {
            status: 400,
            message: message.into(),
        }
    }
}

/// Error classification for upstream failures (spec §12/§14).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// Retryable: 429/5xx/quota keywords.
    RateLimit,
    /// Bad API key / permission denied (not retryable).
    Auth,
    /// Project-level problem (billing/permission; not retryable).
    Project,
    Invalid,
    NotFound,
    Server,
    /// Connect failures / timeouts / dropped connections (retryable).
    Transport,
}

#[derive(Debug, Clone)]
pub struct UpstreamError {
    pub kind: ErrorKind,
    /// Upstream HTTP status when known (retries exhausted -> pass through).
    pub status: Option<u16>,
    pub message: String,
}

impl UpstreamError {
    /// Retryable kinds (spec §12.1): 429, 5xx, quota keywords, transport
    /// failures. Auth / project / invalid / not-found are terminal.
    pub fn retryable(&self) -> bool {
        matches!(
            self.kind,
            ErrorKind::RateLimit | ErrorKind::Server | ErrorKind::Transport
        )
    }
}

/// Unified internal event stream: the upstream pump parses responses into
/// these; both ports format them for the client (spec §4).
#[derive(Debug, Clone)]
pub enum Ev {
    Text(String),
    Thought(String),
    /// A `functionCall` part carrying COMPLETE `args` (serialized to JSON
    /// text). `name` is set when the part carries one; continuation parts
    /// after the opening one carry `partialArgs` only (see `ToolCallPiece`).
    /// Only the bypass extractor consumes these (bypass.rs); the pipeline
    /// drops them everywhere else (no client tool is ever declared).
    ToolCallDelta {
        name: String,
        delta: String,
    },
    /// One `functionCall.partialArgs[]` piece (`streamFunctionCallArguments`
    /// streams the argument string in decoded fragments): `path` is the
    /// `jsonPath` (`$.content` for the transport tool's reply), `value` the
    /// `stringValue` fragment.
    ToolCallPiece {
        path: String,
        value: String,
    },
    /// Raw upstream finishReason (STOP / MAX_TOKENS / SAFETY / ...): the
    /// Gemini port passes it through, the OAI port maps it.
    Finish(String),
    /// promptFeedback.blockReason: the prompt itself was refused; no text
    /// follows.
    Blocked(String),
    /// `groundingMetadata` of a candidate (Google Search grounding):
    /// `groundingChunks[].web{uri,title}`, `groundingSupports[]` with
    /// `segment{startIndex,endIndex}` (byte offsets into the text),
    /// `webSearchQueries`, `searchEntryPoint`. Arrives once, near the end.
    Grounding(Value),
    /// usageMetadata in the Gemini shape (promptTokenCount / candidatesTokenCount
    /// / thoughtsTokenCount / totalTokenCount); may be absent.
    Usage(Value),
    Error(UpstreamError),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retryable_kinds() {
        for k in [
            ErrorKind::RateLimit,
            ErrorKind::Server,
            ErrorKind::Transport,
        ] {
            assert!(UpstreamError {
                kind: k,
                status: None,
                message: String::new(),
            }
            .retryable());
        }
        for k in [
            ErrorKind::Auth,
            ErrorKind::Project,
            ErrorKind::Invalid,
            ErrorKind::NotFound,
        ] {
            assert!(!UpstreamError {
                kind: k,
                status: None,
                message: String::new(),
            }
            .retryable());
        }
    }

    #[test]
    fn new_ir_defaults() {
        let ir = Ir::new("bypass-gemini-4-argon".into(), true);
        assert!(ir.stream);
        assert!(
            !ir.bypass,
            "routing is resolved by the handler, not at parse"
        );
        assert!(ir.model.contains("bypass-"));
        assert!(!ir.search);
        assert!(ir.contents.is_empty());
    }
}
