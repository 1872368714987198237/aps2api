//! OAI response emission (spec §9.4): internal events -> SSE chunks or a
//! non-streaming chat.completion JSON.

use bytes::Bytes;
use serde_json::{json, Value};

use crate::ir::{Ev, UpstreamError};

/// Gemini finishReason → OpenAI finish_reason (reference §5.4 table):
/// MAX_TOKENS → length, the safety family → content_filter, everything
/// else (STOP, tool-call hiccups, OTHER) → stop.
fn map_finish_reason(reason: &str) -> &'static str {
    match reason {
        "MAX_TOKENS" => "length",
        "SAFETY"
        | "RECITATION"
        | "PROHIBITED_CONTENT"
        | "BLOCKLIST"
        | "SPII"
        | "LANGUAGE"
        | "IMAGE_SAFETY"
        | "IMAGE_OTHER"
        | "IMAGE_RECITATION"
        | "IMAGE_PROHIBITED_CONTENT"
        | "IMAGE_BLOCKLIST"
        | "IMAGE_SPII" => "content_filter",
        _ => "stop",
    }
}

/// `usageMetadata` → OAI usage.
///
/// `completion_tokens` is candidatesTokenCount **plus** thoughtsTokenCount:
/// thinking tokens are generated, billed, and counted inside totalTokenCount,
/// so counting only the visible candidates made `prompt + completion` fall
/// short of `total` on every thinking response (live sample 1/5/97/103) and
/// understated cost for any client that adds the two up. The thought share is
/// also reported separately in `completion_tokens_details.reasoning_tokens`,
/// the shape OpenAI uses for reasoning models.
fn map_usage(usage: &Value) -> Value {
    let pick = |k: &str| usage.get(k).and_then(Value::as_i64).unwrap_or(0);
    let candidates = pick("candidatesTokenCount");
    let thoughts = pick("thoughtsTokenCount");
    let mut out = json!({
        "prompt_tokens": pick("promptTokenCount"),
        "completion_tokens": candidates + thoughts,
        "total_tokens": pick("totalTokenCount"),
    });
    if thoughts > 0 {
        out["completion_tokens_details"] = json!({ "reasoning_tokens": thoughts });
    }
    out
}

/// Internal events -> wire output, in streaming or aggregated mode.
pub struct OaiEmitter {
    pub stream: bool,
    id: String,
    created: i64,
    model: String,
    include_usage: bool,
    sent_role: bool,
    saw_content: bool,
    finish_reason: Option<&'static str>,
    /// promptFeedback.blockReason when the prompt itself was refused.
    blocked: Option<String>,
    /// The upstream reason as it arrived (MAX_TOKENS / SAFETY / STOP), for
    /// the empty-response diagnosis — `finish_reason` is already mapped.
    upstream_finish: Option<String>,
    usage: Option<Value>,
    // Non-streaming aggregation.
    content: String,
    reasoning: String,
}

impl OaiEmitter {
    pub fn new(model: &str, include_usage: bool, stream: bool) -> Self {
        OaiEmitter {
            stream,
            id: format!(
                "chatcmpl-{}-{:08x}",
                chrono::Utc::now().timestamp(),
                rand::random::<u32>()
            ),
            created: chrono::Utc::now().timestamp(),
            model: model.to_string(),
            include_usage,
            sent_role: false,
            saw_content: false,
            finish_reason: None,
            upstream_finish: None,
            blocked: None,
            usage: None,
            content: String::new(),
            reasoning: String::new(),
        }
    }

    fn chunk_bytes(&self, delta: &Value, finish_reason: Option<&str>) -> Bytes {
        let mut choices = json!({ "index": 0, "delta": delta, "finish_reason": finish_reason });
        if finish_reason.is_some() {
            choices["delta"] = json!({});
        }
        Bytes::from(format!(
            "data: {}\n\n",
            json!({
                "id": self.id,
                "object": "chat.completion.chunk",
                "created": self.created,
                "model": self.model,
                "choices": [choices],
            })
        ))
    }

    fn data_prefix(v: Value) -> Bytes {
        Bytes::from(format!("data: {v}\n\n"))
    }

    /// Ensure the leading role chunk is out.
    fn ensure_role(&mut self, out: &mut Vec<Bytes>) {
        if self.sent_role {
            return;
        }
        self.sent_role = true;
        out.push(self.chunk_bytes(&json!({ "role": "assistant" }), None));
    }

    /// Stream mode: bytes to emit for one event.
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
                out.push(self.chunk_bytes(&json!({ "content": t }), None));
            }
            Ev::Thought(t) => {
                self.ensure_role(&mut out);
                self.saw_content = true;
                out.push(self.chunk_bytes(&json!({ "reasoning_content": t }), None));
            }
            Ev::Finish(f) => {
                self.upstream_finish = Some(f.clone());
                self.finish_reason = Some(map_finish_reason(f));
            }
            Ev::Blocked(b) => {
                // No OAI wire shape exists for promptFeedback: remember it so
                // the stream finishes with content_filter and the
                // empty-response diagnosis names the interception (§13.4).
                self.blocked = Some(b.clone());
                self.finish_reason = Some("content_filter");
            }
            Ev::Usage(u) => self.usage = Some(map_usage(u)),
            // Consumed by the pipeline's bypass extractor before they get here.
            Ev::ToolCallDelta { .. } | Ev::ToolCallPiece { .. } => {}
            Ev::Error(_) => unreachable!("errors routed through on_error"),
        }
        out
    }

    /// Stream mode: emit the finish chunk (+ usage tail) and [DONE]. Also
    /// implements §13.4: an empty response gets a visible diagnostic instead of
    /// a silent close.
    pub fn on_stream_end(&mut self) -> Vec<Bytes> {
        let mut out = Vec::new();
        if !self.saw_content {
            // No text/image at all: surface a diagnostic (§13.4). The role
            // chunk goes first — an OAI stream whose only content chunk
            // arrives without a preceding `delta.role` is off-protocol.
            let note = self.empty_diagnosis();
            self.ensure_role(&mut out);
            out.push(self.chunk_bytes(&json!({ "content": note }), None));
        }
        out.push(self.chunk_bytes(&json!({}), Some(self.finish_reason.unwrap_or("stop"))));
        if self.include_usage {
            let usage = self.usage.clone().unwrap_or_else(
                || json!({"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}),
            );
            out.push(Self::data_prefix(json!({
                "id": self.id,
                "object": "chat.completion.chunk",
                "created": self.created,
                "model": self.model,
                "choices": [],
                "usage": usage,
            })));
        }
        out.push(Bytes::from_static(b"data: [DONE]\n\n"));
        out
    }

    /// Stream mode: terminal error -> error event + [DONE] (§14.3).
    pub fn on_error(&mut self, e: &UpstreamError) -> Vec<Bytes> {
        vec![
            Self::data_prefix(json!({
                "error": {
                    "message": crate::errs::client_message(e),
                    "type": "upstream_error",
                    "code": e.status.unwrap_or(502),
                }
            })),
            Bytes::from_static(b"data: [DONE]\n\n"),
        ]
    }

    fn aggregate(&mut self, ev: &Ev) {
        match ev {
            Ev::Text(t) => {
                self.saw_content = true;
                self.content.push_str(t);
            }
            Ev::Thought(t) => self.reasoning.push_str(t),
            Ev::Finish(f) => {
                self.upstream_finish = Some(f.clone());
                self.finish_reason = Some(map_finish_reason(f));
            }
            Ev::Blocked(b) => {
                self.blocked = Some(b.clone());
                self.finish_reason = Some("content_filter");
            }
            Ev::Usage(u) => self.usage = Some(map_usage(u)),
            Ev::ToolCallDelta { .. } | Ev::ToolCallPiece { .. } => {}
            Ev::Error(_) => {}
        }
    }

    fn empty_diagnosis(&self) -> String {
        if let Some(b) = &self.blocked {
            return format!(
                "\n\n[aps2api] 上游拦截了本次回复(promptFeedback.blockReason={b})，没有正文输出。"
            );
        }
        match &self.upstream_finish {
            Some(f) => format!("\n\n[aps2api] 上游结束但未输出正文(finishReason={f})。"),
            None => {
                "\n\n[aps2api] 上游流已结束但未输出任何正文。请检查上游凭据或稍后重试。".to_string()
            }
        }
    }

    /// Non-streaming: final chat.completion JSON (spec §9.4) with a §13.4
    /// diagnostic when empty.
    pub fn take_result(&mut self) -> Value {
        let mut content = std::mem::take(&mut self.content);
        if content.is_empty() && self.reasoning.is_empty() {
            content = self.empty_diagnosis();
        }
        // Thought only: keep it as reasoning_content, body stays empty.
        let mut message = json!({ "role": "assistant", "content": content });
        if !self.reasoning.is_empty() {
            message["reasoning_content"] = json!(self.reasoning);
        }
        let finish = self.finish_reason.unwrap_or("stop");
        let usage = self.usage.clone().unwrap_or_else(
            || json!({"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}),
        );
        json!({
            "id": self.id,
            "object": "chat.completion",
            "created": self.created,
            "model": self.model,
            "choices": [{ "index": 0, "message": message, "finish_reason": finish }],
            "usage": usage,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finish_reason_mapping() {
        assert_eq!(map_finish_reason("STOP"), "stop");
        assert_eq!(map_finish_reason("MAX_TOKENS"), "length");
        assert_eq!(map_finish_reason("SAFETY"), "content_filter");
        assert_eq!(map_finish_reason("RECITATION"), "content_filter");
        assert_eq!(map_finish_reason("MALFORMED_FUNCTION_CALL"), "stop");
        assert_eq!(map_finish_reason(""), "stop");
    }

    #[test]
    fn blocked_prompt_finishes_content_filter_with_interception_note() {
        let mut em = OaiEmitter::new("m", false, true);
        let _ = em.on_event(&Ev::Blocked("SAFETY".into()));
        let end = em.on_stream_end();
        let joined = end
            .iter()
            .map(|b| String::from_utf8_lossy(b).to_string())
            .collect::<String>();
        assert!(
            joined.contains(r#""finish_reason":"content_filter""#),
            "{joined}"
        );
        assert!(joined.contains("blockReason=SAFETY"), "{joined}");

        let mut em = OaiEmitter::new("m", false, false);
        em.on_event(&Ev::Blocked("OTHER".into()));
        let v = em.take_result();
        assert_eq!(v["choices"][0]["finish_reason"], "content_filter");
        assert!(v["choices"][0]["message"]["content"]
            .as_str()
            .unwrap()
            .contains("blockReason=OTHER"));
    }

    #[test]
    fn streaming_role_then_text_then_done() {
        let mut em = OaiEmitter::new("gemini-4-argon", false, true);
        let out = em.on_event(&Ev::Text("hello".into()));
        assert_eq!(out.len(), 2); // role chunk + content chunk
        let s = String::from_utf8_lossy(&out[0]);
        assert!(s.starts_with("data: "));
        assert!(s.contains(r#""role":"assistant""#));
        assert!(s.contains(r#""model":"gemini-4-argon""#));
        let s2 = String::from_utf8_lossy(&out[1]);
        assert!(s2.contains(r#""content":"hello""#));

        let _ = em.on_event(&Ev::Finish("STOP".into()));
        let end = em.on_stream_end();
        let joined = end
            .iter()
            .map(|b| String::from_utf8_lossy(b).to_string())
            .collect::<String>();
        assert!(joined.contains(r#""finish_reason":"stop""#));
        assert!(joined.ends_with("data: [DONE]\n\n"));
    }

    #[test]
    fn include_usage_adds_tail() {
        let mut em = OaiEmitter::new("m", true, true);
        let _ = em.on_event(&Ev::Usage(
            json!({"promptTokenCount": 5, "candidatesTokenCount": 7, "totalTokenCount": 12}),
        ));
        let _ = em.on_event(&Ev::Finish("STOP".into()));
        let end = em.on_stream_end();
        let joined = end
            .iter()
            .map(|b| String::from_utf8_lossy(b).to_string())
            .collect::<String>();
        assert!(joined.contains(r#""prompt_tokens":5"#));
        assert!(joined.contains(r#""choices":[]"#));
    }

    #[test]
    fn nonstream_aggregates_reasoning_and_usage() {
        let mut em = OaiEmitter::new("m", false, false);
        em.on_event(&Ev::Thought("thinking".into()));
        em.on_event(&Ev::Text("answer".into()));
        em.on_event(&Ev::Finish("MAX_TOKENS".into()));
        em.on_event(&Ev::Usage(
            json!({"promptTokenCount": 1, "candidatesTokenCount": 2, "totalTokenCount": 3}),
        ));
        let v = em.take_result();
        assert_eq!(v["choices"][0]["message"]["content"], "answer");
        assert_eq!(v["choices"][0]["message"]["reasoning_content"], "thinking");
        assert_eq!(v["choices"][0]["finish_reason"], "length");
        assert_eq!(v["usage"]["total_tokens"], 3);
    }

    #[test]
    fn stream_empty_response_gets_a_diagnosis_after_the_role_chunk() {
        let mut em = OaiEmitter::new("m", false, true);
        let _ = em.on_event(&Ev::Finish("MAX_TOKENS".into()));
        let end = em.on_stream_end();
        let first = String::from_utf8_lossy(&end[0]).to_string();
        assert!(first.contains(r#""role":"assistant""#), "{first}");
        let second = String::from_utf8_lossy(&end[1]).to_string();
        assert!(second.contains("finishReason=MAX_TOKENS"), "{second}");
        assert!(second.contains("上游结束但未输出正文"), "{second}");
        let joined = end
            .iter()
            .map(|b| String::from_utf8_lossy(b).to_string())
            .collect::<String>();
        assert!(joined.contains(r#""finish_reason":"length""#), "{joined}");
    }

    #[test]
    fn nonstream_empty_response_gets_the_generic_diagnosis() {
        let mut em = OaiEmitter::new("m", false, false);
        let v = em.take_result();
        assert!(v["choices"][0]["message"]["content"]
            .as_str()
            .unwrap()
            .contains("未输出任何正文"));
    }

    #[test]
    fn usage_counts_thinking_tokens_as_completion() {
        // Live express sample: 1 prompt / 5 candidates / 97 thoughts / 103
        // total. Thinking tokens are generated and billed, and they are part
        // of totalTokenCount — reporting only the 5 made prompt + completion
        // disagree with total and understated the cost.
        let u = map_usage(&json!({
            "promptTokenCount": 1,
            "candidatesTokenCount": 5,
            "thoughtsTokenCount": 97,
            "totalTokenCount": 103
        }));
        assert_eq!(u["prompt_tokens"], 1);
        assert_eq!(u["completion_tokens"], 102);
        assert_eq!(u["total_tokens"], 103);
        assert_eq!(u["completion_tokens_details"]["reasoning_tokens"], 97);
        // Non-thinking replies keep the plain shape (no details object).
        let u = map_usage(&json!({
            "promptTokenCount": 2,
            "candidatesTokenCount": 3,
            "totalTokenCount": 5
        }));
        assert_eq!(u["completion_tokens"], 3);
        assert!(u.get("completion_tokens_details").is_none());
    }

    #[test]
    fn error_tail_has_message_and_done() {
        let mut em = OaiEmitter::new("m", false, true);
        let e = UpstreamError {
            kind: crate::ir::ErrorKind::RateLimit,
            status: Some(429),
            message: "quota".into(),
        };
        let out = em.on_error(&e);
        let joined = out
            .iter()
            .map(|b| String::from_utf8_lossy(b).to_string())
            .collect::<String>();
        assert!(joined.contains(r#""error""#));
        assert!(joined.contains("429"));
        assert!(joined.ends_with("data: [DONE]\n\n"));
    }
}
