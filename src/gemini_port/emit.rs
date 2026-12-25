//! Gemini-native response emission (spec §10.3): events become SSE chunks of
//! GenerateContentResponse (no [DONE]; the protocol ends with the connection
//! plus finishReason) or one aggregated non-streaming response. Thought
//! flags are preserved for Gemini clients.

use bytes::Bytes;
use serde_json::{json, Map, Value};

use crate::ir::{ErrorKind, Ev, UpstreamError};

/// ErrorKind -> UPPER_SNAKE status for the Gemini error shape (§14.3).
pub fn status_name(kind: ErrorKind) -> &'static str {
    match kind {
        ErrorKind::RateLimit => "RESOURCE_EXHAUSTED",
        ErrorKind::Auth => "UNAUTHENTICATED",
        ErrorKind::Project => "FAILED_PRECONDITION",
        ErrorKind::Invalid => "INVALID_ARGUMENT",
        ErrorKind::NotFound => "NOT_FOUND",
        ErrorKind::Server => "INTERNAL",
        ErrorKind::Transport => "UNAVAILABLE",
    }
}

pub struct GeminiEmitter {
    pub stream: bool,
    model_version: String,
    sent_role: bool,
    saw_content: bool,
    finish_reason: Option<String>,
    /// promptFeedback.blockReason when the prompt itself was refused.
    blocked: Option<String>,
    usage: Option<Value>,
    /// groundingMetadata of the `-search` variants (aggregated mode).
    grounding: Option<Value>,
    // Non-streaming aggregation.
    parts: Vec<Value>,
}

impl GeminiEmitter {
    pub fn new(model: &str, stream: bool) -> Self {
        GeminiEmitter {
            stream,
            model_version: model.to_string(),
            sent_role: false,
            saw_content: false,
            finish_reason: None,
            blocked: None,
            usage: None,
            grounding: None,
            parts: Vec::new(),
        }
    }

    fn with_model(v: Value) -> Bytes {
        Bytes::from(format!("data: {v}\n\n"))
    }

    fn content_chunk(&self, parts: Vec<Value>) -> Value {
        json!({
            "candidates": [{
                "content": { "role": "model", "parts": parts },
                "index": 0,
            }],
            "modelVersion": self.model_version,
        })
    }

    /// Ensure the leading role chunk is out.
    fn ensure_role(&mut self, out: &mut Vec<Bytes>) {
        if self.sent_role {
            return;
        }
        self.sent_role = true;
        out.push(Self::with_model(self.content_chunk(Vec::new())));
    }

    pub fn on_event(&mut self, ev: &Ev) -> Vec<Bytes> {
        if !self.stream {
            self.aggregate(ev);
            return Vec::new();
        }
        let mut out = Vec::new();
        match ev {
            Ev::Text(t) => {
                self.ensure_role(&mut out);
                self.saw_content = true;
                out.push(Self::with_model(
                    self.content_chunk(vec![json!({ "text": t })]),
                ));
            }
            Ev::Thought(t) => {
                self.ensure_role(&mut out);
                self.saw_content = true;
                out.push(Self::with_model(
                    self.content_chunk(vec![json!({ "text": t, "thought": true })]),
                ));
            }
            Ev::Finish(f) => {
                self.finish_reason = Some(f.clone());
                out.push(Self::with_model(json!({
                    "candidates": [{ "finishReason": f, "index": 0 }],
                    "modelVersion": self.model_version,
                })));
            }
            Ev::Blocked(b) => {
                self.blocked = Some(b.clone());
                out.push(Self::with_model(json!({
                    "promptFeedback": { "blockReason": b },
                    "modelVersion": self.model_version,
                })));
            }
            Ev::Usage(u) => {
                self.usage = Some(u.clone());
                out.push(Self::with_model(json!({
                    "usageMetadata": u,
                    "modelVersion": self.model_version,
                })));
            }
            // Google Search grounding: forwarded in Gemini's own shape.
            Ev::Grounding(g) => {
                out.push(Self::with_model(json!({
                    "candidates": [{ "groundingMetadata": g, "index": 0 }],
                    "modelVersion": self.model_version,
                })));
            }
            // Consumed by the pipeline's bypass extractor before they get here.
            Ev::ToolCallDelta { .. } | Ev::ToolCallPiece { .. } => {}
            Ev::Error(_) => unreachable!("errors routed through on_error"),
        }
        out
    }

    /// Stream end: empty responses get a visible diagnostic part (§13.4).
    /// No [DONE] — the connection closes (§10.3).
    pub fn on_stream_end(&mut self) -> Vec<Bytes> {
        if self.saw_content {
            return Vec::new();
        }
        // §13.4: never close silently. The finishReason chunk (if any)
        // already went out when the event arrived, so the note is appended at
        // stream end as the visible hint.
        let note = self.empty_diagnosis();
        vec![Self::with_model(
            self.content_chunk(vec![json!({ "text": note })]),
        )]
    }

    /// §13.4 empty-response diagnosis (mirrors oai::emit).
    fn empty_diagnosis(&self) -> String {
        if let Some(b) = &self.blocked {
            return format!(
                "\n\n[aps2api] 上游拦截了本次回复(promptFeedback.blockReason={b})，没有正文输出。"
            );
        }
        match &self.finish_reason {
            Some(f) => format!("\n\n[aps2api] 上游结束但未输出正文(finishReason={f})。"),
            None => {
                "\n\n[aps2api] 上游流已结束但未输出任何正文。请检查上游凭据或稍后重试。".to_string()
            }
        }
    }

    pub fn on_error(&mut self, e: &UpstreamError) -> Vec<Bytes> {
        vec![Self::with_model(json!({
            "error": {
                "code": e.status.unwrap_or(502),
                "message": crate::errs::client_message(e),
                "status": status_name(e.kind),
            }
        }))]
    }

    fn aggregate(&mut self, ev: &Ev) {
        match ev {
            Ev::Text(t) => {
                self.saw_content = true;
                // Merge adjacent BODY text parts only (spec §7.2 aggregation
                // note): the previous part may be a thought part
                // ({text, thought:true}) — appending body text there would
                // corrupt the thought text AND flag the merged body as a
                // thought. Thought streams end with a body turn, so without
                // this guard every thinking model's non-streaming reply
                // tripped it (2026-08-30 fix).
                let mergeable = self.parts.last().is_some_and(|p| {
                    p.get("text").is_some()
                        && p.get("thought").is_none()
                        && p.get("inlineData").is_none()
                });
                if mergeable {
                    if let Some(Value::String(last)) =
                        self.parts.last_mut().and_then(|p| p.get_mut("text"))
                    {
                        last.push_str(t);
                    }
                } else {
                    self.parts.push(json!({ "text": t }));
                }
            }
            Ev::Thought(t) => {
                self.saw_content = true;
                self.parts.push(json!({ "text": t, "thought": true }));
            }
            Ev::Finish(f) => self.finish_reason = Some(f.clone()),
            Ev::Blocked(b) => self.blocked = Some(b.clone()),
            Ev::Usage(u) => self.usage = Some(u.clone()),
            Ev::Grounding(g) => self.grounding = Some(g.clone()),
            Ev::ToolCallDelta { .. } | Ev::ToolCallPiece { .. } => {}
            Ev::Error(_) => {}
        }
    }

    /// Non-streaming: one aggregated GenerateContentResponse.
    pub fn take_result(&mut self) -> Value {
        let mut parts = std::mem::take(&mut self.parts);
        if parts.is_empty() {
            // §13.4 diagnosis (same texts as the OAI port).
            let note = self.empty_diagnosis();
            parts.push(json!({ "text": note }));
        }
        let mut candidate = Map::new();
        candidate.insert("content".into(), json!({ "role": "model", "parts": parts }));
        candidate.insert("index".into(), json!(0));
        if let Some(f) = &self.finish_reason {
            candidate.insert("finishReason".into(), json!(f));
        }
        if let Some(g) = &self.grounding {
            candidate.insert("groundingMetadata".into(), g.clone());
        }
        let mut root = Map::new();
        root.insert("candidates".into(), json!([Value::Object(candidate)]));
        if let Some(b) = &self.blocked {
            root.insert("promptFeedback".into(), json!({ "blockReason": b }));
        }
        if let Some(u) = &self.usage {
            root.insert("usageMetadata".into(), u.clone());
        }
        root.insert("modelVersion".into(), json!(self.model_version));
        Value::Object(root)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_chunks_are_data_lines_without_done() {
        let mut em = GeminiEmitter::new("gemini-4-argon", true);
        let out = em.on_event(&Ev::Text("hi".into()));
        assert_eq!(out.len(), 2); // role chunk + text chunk
        let s = String::from_utf8_lossy(&out[1]);
        assert!(s.starts_with("data: "));
        assert!(s.contains(r#""text":"hi""#));
        assert!(s.contains(r#""modelVersion":"gemini-4-argon""#));
        let end = em.on_stream_end();
        assert!(end.is_empty()); // no [DONE], nothing left to say
    }

    #[test]
    fn thought_flag_preserved() {
        let mut em = GeminiEmitter::new("m", true);
        let out = em.on_event(&Ev::Thought("deep".into()));
        assert_eq!(out.len(), 2); // leading role chunk + thought chunk
        let s = String::from_utf8_lossy(&out[1]);
        assert!(s.contains(r#""thought":true"#));
    }

    #[test]
    fn finish_and_usage_emitted_verbatim() {
        let mut em = GeminiEmitter::new("m", true);
        let o1 = em.on_event(&Ev::Finish("STOP".into()));
        assert!(String::from_utf8_lossy(&o1[0]).contains(r#""finishReason":"STOP""#));
        let o2 = em.on_event(&Ev::Usage(json!({"totalTokenCount": 9})));
        assert!(String::from_utf8_lossy(&o2[0]).contains(r#""usageMetadata""#));
    }

    #[test]
    fn grounding_metadata_is_forwarded_in_both_modes() {
        let g = json!({
            "webSearchQueries": ["q"],
            "groundingChunks": [{ "web": { "uri": "https://a.example/x", "title": "A" } }],
            "groundingSupports": [{ "segment": { "startIndex": 0, "endIndex": 3 }, "groundingChunkIndices": [0] }]
        });
        let mut em = GeminiEmitter::new("m", true);
        let out = em.on_event(&Ev::Grounding(g.clone()));
        let s = String::from_utf8_lossy(&out[0]).to_string();
        assert!(
            s.contains(r#""groundingMetadata":{"groundingChunks""#),
            "{s}"
        );
        assert!(s.contains(r#""webSearchQueries":["q"]"#));
        assert!(s.contains("https://a.example/x"));
        assert!(s.contains(r#""index":0"#));

        let mut em = GeminiEmitter::new("m", false);
        em.on_event(&Ev::Text("abc".into()));
        em.on_event(&Ev::Grounding(g));
        em.on_event(&Ev::Finish("STOP".into()));
        let v = em.take_result();
        assert_eq!(
            v["candidates"][0]["groundingMetadata"]["webSearchQueries"][0],
            "q"
        );
        assert_eq!(v["candidates"][0]["finishReason"], "STOP");
    }

    #[test]
    fn blocked_prompt_is_passed_through_as_prompt_feedback() {
        let mut em = GeminiEmitter::new("m", true);
        let out = em.on_event(&Ev::Blocked("SAFETY".into()));
        let s = String::from_utf8_lossy(&out[0]).to_string();
        assert!(
            s.contains(r#""promptFeedback":{"blockReason":"SAFETY"}"#),
            "{s}"
        );
        let end = em.on_stream_end();
        let s = String::from_utf8_lossy(&end[0]).to_string();
        assert!(s.contains("blockReason=SAFETY"), "{s}");

        let mut em = GeminiEmitter::new("m", false);
        em.on_event(&Ev::Blocked("OTHER".into()));
        let v = em.take_result();
        assert_eq!(v["promptFeedback"]["blockReason"], "OTHER");
        assert!(v["candidates"][0]["content"]["parts"][0]["text"]
            .as_str()
            .unwrap()
            .contains("blockReason=OTHER"));
    }

    #[test]
    fn error_shape_upper_status() {
        let mut em = GeminiEmitter::new("m", true);
        let e = UpstreamError {
            kind: ErrorKind::Auth,
            status: Some(403),
            message: "permission denied".into(),
        };
        let out = em.on_error(&e);
        let s = String::from_utf8_lossy(&out[0]);
        assert!(s.contains(r#""status":"UNAUTHENTICATED""#));
        assert!(s.contains("403"));
    }

    #[test]
    fn nonstream_aggregates_adjacent_text() {
        let mut em = GeminiEmitter::new("m", false);
        em.on_event(&Ev::Text("a".into()));
        em.on_event(&Ev::Text("b".into()));
        em.on_event(&Ev::Finish("STOP".into()));
        em.on_event(&Ev::Usage(
            json!({"promptTokenCount": 3, "candidatesTokenCount": 4, "totalTokenCount": 7}),
        ));
        let v = em.take_result();
        let parts = v["candidates"][0]["content"]["parts"].as_array().unwrap();
        assert_eq!(parts.len(), 1); // adjacent text merged
        assert_eq!(parts[0]["text"], "ab");
        assert_eq!(v["candidates"][0]["finishReason"], "STOP");
        assert_eq!(v["usageMetadata"]["totalTokenCount"], 7);
        assert_eq!(v["modelVersion"], "m");
    }

    #[test]
    fn nonstream_body_text_never_merges_into_thought_part() {
        // Regression (2026-08-30): aggregate() appended body text onto
        // parts.last_mut()'s "text" field unconditionally — when the last
        // part was a thought part, the body landed inside the thought text
        // and was flagged as a thought itself. Thinking models always emit
        // thoughts first, so every non-streaming reply tripped this.
        let mut em = GeminiEmitter::new("m", false);
        em.on_event(&Ev::Thought("thinking".into()));
        em.on_event(&Ev::Text("answer".into()));
        em.on_event(&Ev::Text(" continues".into()));
        let v = em.take_result();
        let parts = v["candidates"][0]["content"]["parts"].as_array().unwrap();
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0]["text"], "thinking");
        assert_eq!(parts[0]["thought"], true);
        assert_eq!(parts[1]["text"], "answer continues");
        assert!(parts[1].get("thought").is_none());
    }

    #[test]
    fn empty_response_diagnosis_is_three_branch() {
        // finishReason -> note carrying the reason; nothing at all -> generic
        // hint (§13.4, aligned with OAI).
        let mut em = GeminiEmitter::new("m", false);
        em.on_event(&Ev::Finish("SAFETY".into()));
        let v = em.take_result();
        let text = v["candidates"][0]["content"]["parts"][0]["text"]
            .as_str()
            .unwrap();
        assert!(text.contains("finishReason=SAFETY"));

        let mut em = GeminiEmitter::new("m", true);
        let _ = em.on_event(&Ev::Finish("MAX_TOKENS".into()));
        let end = em.on_stream_end();
        let joined = end
            .iter()
            .map(|b| String::from_utf8_lossy(b).to_string())
            .collect::<String>();
        assert!(
            joined.contains("finishReason=MAX_TOKENS"),
            "note must carry the finish reason: {joined}"
        );
        // Stream that produced nothing at all: generic hint.
        let mut em = GeminiEmitter::new("m", true);
        let end = em.on_stream_end();
        let joined = end
            .iter()
            .map(|b| String::from_utf8_lossy(b).to_string())
            .collect::<String>();
        assert!(joined.contains("未输出任何正文"));
    }
}
