//! Upstream event streams: byte pumps and the chat.completions → `Ev`
//! extraction.
//!
//! Every upstream response (SSE stream or single JSON body) is parsed into the
//! unified internal event stream (`Ev`), so both port layers format one
//! shared shape.

pub mod express;

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use serde_json::{Map, Value};
use tokio::sync::mpsc;

use crate::errs;
use crate::ir::{ErrorKind, Ev, UpstreamError};

pub use express::ExpressClient;

/// Started upstream attempt: a live event stream plus the ability to detect
/// that the upstream closed without any error event.
///
/// Owns the reader task that pumps the upstream HTTP body, and ABORTS it on
/// drop (spec §12.3 cancellation): the reader holds the upstream response, so
/// dropping this handle must release that response — and with it the TCP/HTTP2
/// stream, which is what actually tells Google to stop generating (on HTTP/2 a
/// dropped body is an RST_STREAM). Without the abort the reader kept draining
/// the body after nobody was listening: it only noticed at its next `send`,
/// and `pump_single` performs no send at all until the WHOLE body has been
/// read — i.e. a canceled request still burned a full response worth of quota
/// (2026-09-02 owner bug report).
pub struct EvStream {
    rx: mpsc::Receiver<Ev>,
    pump: tokio::task::JoinHandle<()>,
}

impl EvStream {
    pub fn new(rx: mpsc::Receiver<Ev>, pump: tokio::task::JoinHandle<()>) -> Self {
        EvStream { rx, pump }
    }

    /// Next event, or None when the upstream stream ended.
    pub async fn next(&mut self) -> Option<Ev> {
        self.rx.recv().await
    }
}

impl Drop for EvStream {
    fn drop(&mut self) {
        // Abort, not "let it finish": the task is parked on the upstream body
        // read, so aborting is what drops the response object.
        self.pump.abort();
    }
}

fn transport_err(message: String) -> Ev {
    Ev::Error(UpstreamError {
        kind: ErrorKind::Transport,
        status: None,
        message,
    })
}

/// Cap for one buffered SSE line / body: a `data:` payload carrying a base64
/// image can reach ~27MB, so 64MB leaves headroom. A longer line means the
/// peer is not speaking the protocol — fail the stream instead of growing
/// memory.
pub(crate) const MAX_SSE_LINE: usize = 64 * 1024 * 1024;

/// Byte cap for one upstream ERROR body (spec §13.2): error bodies carry a
/// short JSON message for logs and the client-facing hint — a hostile or
/// broken peer must not be able to grow proxy memory through an error
/// response.
pub(crate) const MAX_ERROR_BODY: usize = 64 * 1024;

async fn emit_json<F>(tx: &mpsc::Sender<Ev>, data: &str, mut extract: F)
where
    F: FnMut(&mut Value, &mut Vec<Ev>),
{
    match serde_json::from_str::<Value>(data) {
        Ok(mut chunk) => {
            let mut events = Vec::new();
            extract(&mut chunk, &mut events);
            for ev in events {
                if tx.send(ev).await.is_err() {
                    return;
                }
            }
        }
        Err(e) => {
            let _ = tx
                .send(Ev::Error(errs::classify_error(
                    None,
                    format!("upstream returned invalid JSON: {e}"),
                )))
                .await;
        }
    }
}

/// One SSE line: `data: <json>` is an event; comment (`: ...`) and blank
/// lines are ignored; `[DONE]` ends the OpenAI protocol and produces nothing.
async fn handle_line<F>(line: &str, tx: &mpsc::Sender<Ev>, extract: F)
where
    F: FnMut(&mut Value, &mut Vec<Ev>),
{
    let Some(data) = line.strip_prefix("data:") else {
        return;
    };
    let data = data.trim();
    if !data.is_empty() && data != "[DONE]" {
        emit_json(tx, data, extract).await;
    }
}

/// SSE pump (spec §13.3). Lines are decoded from COMPLETE line bytes only
/// (byte-level buffering — a multi-byte UTF-8 sequence split across chunk
/// boundaries must never be lossy-decoded per chunk; see the buffer note
/// below). A final line without its trailing newline is still dispatched at
/// end of file, as the SSE spec requires — dropping it would lose the last
/// chunk of a stream.
pub(crate) async fn pump_sse<S, E>(stream: S, tx: mpsc::Sender<Ev>)
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    pump_sse_with_limit(stream, tx, MAX_SSE_LINE).await
}

pub(crate) async fn pump_sse_with_limit<S, E>(mut stream: S, tx: mpsc::Sender<Ev>, max_line: usize)
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    // BYTE buffer, never a String: a multi-byte UTF-8 sequence split across
    // TCP chunk boundaries must not be decoded per chunk — lossy-decoding a
    // fragment plants U+FFFD into the text (2026-08-30 live bug, occasional
    // `�` in upstream text). Complete lines only: b'\n' can never occur
    // inside a multi-byte sequence (continuation bytes are >= 0x80), so
    // line-wise decoding is boundary-safe, and a trailing partial line stays
    // raw bytes until its next chunk completes it.
    let mut buf: Vec<u8> = Vec::new();
    loop {
        match stream.next().await {
            Some(Ok(bytes)) => {
                buf.extend_from_slice(&bytes);
                // Walk every complete line in place via a cursor, then reclaim
                // them all with ONE drain: draining per line memmoves the rest
                // of the chunk on each iteration — O(chunk^2) for line-heavy
                // chunks (many small SSE events coalesced by TCP).
                let mut consumed = 0usize;
                while let Some(rel) = buf[consumed..].iter().position(|&b| b == b'\n') {
                    let pos = consumed + rel;
                    let line = String::from_utf8_lossy(&buf[consumed..pos]);
                    handle_line(&line, &tx, extract_oai).await;
                    consumed = pos + 1;
                }
                if consumed > 0 {
                    buf.drain(..consumed);
                }
                if buf.len() > max_line {
                    // No newline within the cap: protocol garbage, not SSE.
                    // Invalid (non-retryable): re-reading would flood again.
                    let _ = tx
                        .send(Ev::Error(UpstreamError {
                            kind: ErrorKind::Invalid,
                            status: None,
                            message: format!(
                                "upstream SSE line exceeded the buffer limit ({max_line} bytes)"
                            ),
                        }))
                        .await;
                    return;
                }
            }
            Some(Err(e)) => {
                let _ = tx
                    .send(transport_err(format!("upstream stream interrupted: {e}")))
                    .await;
                return;
            }
            None => {
                // End of file: whatever is left is the final line.
                if !buf.is_empty() {
                    let line = String::from_utf8_lossy(&buf);
                    handle_line(&line, &tx, extract_oai).await;
                }
                break;
            }
        }
    }
}

/// Single-JSON pump: the whole body is one chat.completion. The body is
/// accumulated STREAMING with the same 64MB cap as the SSE line buffer —
/// `resp.bytes()` (unbounded whole-body read) would let a runaway upstream
/// allocate without limit; crossing the cap fails the attempt as
/// non-retryable Invalid.
pub(crate) async fn pump_single<S, E>(stream: S, tx: mpsc::Sender<Ev>)
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    pump_single_with_limit(stream, tx, MAX_SSE_LINE).await
}

pub(crate) async fn pump_single_with_limit<S, E>(
    mut stream: S,
    tx: mpsc::Sender<Ev>,
    max_bytes: usize,
) where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    let mut buf: Vec<u8> = Vec::new();
    loop {
        match stream.next().await {
            Some(Ok(bytes)) => {
                buf.extend_from_slice(&bytes);
                if buf.len() > max_bytes {
                    let _ = tx
                        .send(Ev::Error(UpstreamError {
                            kind: ErrorKind::Invalid,
                            status: None,
                            message: format!(
                                "upstream response body exceeded the buffer limit \
                                 ({max_bytes} bytes)"
                            ),
                        }))
                        .await;
                    return;
                }
            }
            Some(Err(e)) => {
                let _ = tx
                    .send(transport_err(format!(
                        "failed to read upstream response: {e}"
                    )))
                    .await;
                return;
            }
            None => break,
        }
    }
    match serde_json::from_slice::<Value>(&buf) {
        Ok(mut chunk) => {
            let mut events = Vec::new();
            extract_oai(&mut chunk, &mut events);
            for ev in events {
                if tx.send(ev).await.is_err() {
                    return;
                }
            }
        }
        Err(e) => {
            let _ = tx
                .send(Ev::Error(errs::classify_error(
                    None,
                    format!("upstream returned invalid JSON: {e}"),
                )))
                .await;
        }
    }
}

/// Read an error-response body as a lossy string, stopping hard at `cap`
/// bytes: the read is abandoned mid-stream once the cap is reached, so a
/// runaway error body can never allocate without bound. 64KB is orders of
/// magnitude beyond any real error message (which is truncated to 300 chars
/// for the client anyway).
pub(crate) async fn read_error_body<S, E>(stream: S) -> String
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    read_error_body_with_limit(stream, MAX_ERROR_BODY).await
}

pub(crate) async fn read_error_body_with_limit<S, E>(mut stream: S, cap: usize) -> String
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    let mut buf: Vec<u8> = Vec::new();
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(bytes) => {
                buf.extend_from_slice(&bytes);
                if buf.len() >= cap {
                    buf.truncate(cap);
                    break;
                }
            }
            Err(_) => break, // best-effort read: report what we got
        }
    }
    String::from_utf8_lossy(&buf).into_owned()
}

/// OpenAI finish_reason → normalized reason.
fn map_finish_reason(reason: &str) -> &'static str {
    match reason {
        "length" => "MAX_TOKENS",
        "content_filter" => "SAFETY",
        // stop, tool_calls, function_call: all mean a normal stop.
        _ => "STOP",
    }
}

/// OpenAI usage → the Gemini usageMetadata shape both emitters already speak.
/// `completion_tokens` counts candidates AND reasoning tokens; the reasoning
/// share is reported separately (`completion_tokens_details.reasoning_tokens`),
/// so candidates = completion − reasoning.
fn usage_to_gemini(usage: &Map<String, Value>) -> Value {
    let count = |k: &str| usage.get(k).and_then(Value::as_i64).unwrap_or(0);
    let reasoning = usage
        .get("completion_tokens_details")
        .and_then(|d| d.get("reasoning_tokens"))
        .and_then(Value::as_i64)
        .unwrap_or(0)
        .max(0);
    let completion = count("completion_tokens");
    let mut out = Map::new();
    out.insert(
        "promptTokenCount".into(),
        Value::from(count("prompt_tokens")),
    );
    out.insert(
        "candidatesTokenCount".into(),
        Value::from((completion - reasoning).max(0)),
    );
    if reasoning > 0 {
        out.insert("thoughtsTokenCount".into(), Value::from(reasoning));
    }
    out.insert("totalTokenCount".into(), Value::from(count("total_tokens")));
    Value::Object(out)
}

/// One chat.completions chunk → events. Handles both shapes: a streaming
/// chunk (`choices[].delta`) and the non-streaming body (`choices[].message`).
/// Usage arrives on the final streaming chunk (empty `choices`, only with
/// `stream_options.include_usage`) or on the non-streaming body.
pub fn extract_oai(chunk: &mut Value, out: &mut Vec<Ev>) {
    if let Some(Value::Object(usage)) = chunk.get_mut("usage").map(Value::take) {
        if !usage.is_empty() {
            out.push(Ev::Usage(usage_to_gemini(&usage)));
        }
    }
    let Some(choices) = chunk.get_mut("choices").and_then(Value::as_array_mut) else {
        return;
    };
    for choice in choices {
        if let Some(Value::String(finish)) = choice.get_mut("finish_reason").map(Value::take) {
            if !finish.is_empty() {
                out.push(Ev::Finish(map_finish_reason(&finish)));
            }
        }
        let is_delta = choice.get("delta").is_some();
        let Some(msg) = (if is_delta {
            choice.get_mut("delta")
        } else {
            choice.get_mut("message")
        }) else {
            continue;
        };
        // Reasoning: `reasoning_content` is the de-facto field name,
        // `reasoning` the occasional variant.
        for key in ["reasoning_content", "reasoning"] {
            if let Some(Value::String(s)) = msg.get_mut(key).map(Value::take) {
                if !s.is_empty() {
                    out.push(Ev::Thought(s));
                }
            }
        }
        if let Some(Value::String(content)) = msg.get_mut("content").map(Value::take) {
            if !content.is_empty() {
                out.push(Ev::Text(content));
            }
        }
        if let Some(calls) = msg.get_mut("tool_calls").and_then(Value::as_array_mut) {
            for call in calls {
                let name = call
                    .pointer("/function/name")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let delta = call
                    .pointer("/function/arguments")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                if !name.is_empty() || !delta.is_empty() {
                    out.push(Ev::ToolCallDelta { name, delta });
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn chunk(text: &str) -> String {
        format!("data: {text}\n\n")
    }

    #[tokio::test]
    async fn dropping_the_stream_aborts_the_reader_and_releases_the_response() {
        // Quota red line (§12.3): the reader task holds the upstream response,
        // so the EvStream's Drop must abort it. Otherwise a canceled request
        // keeps draining (and paying for) the whole generation — pump_single
        // in particular performs no send at all before the body is complete,
        // so it cannot notice the gone client by itself.
        let (alive_tx, alive_rx) = tokio::sync::oneshot::channel::<()>();
        let (_tx, rx) = mpsc::channel::<Ev>(4);
        let pump = tokio::spawn(async move {
            let _holds_upstream = alive_tx;
            std::future::pending::<()>().await;
        });
        let stream = EvStream::new(rx, pump);
        drop(stream);
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), alive_rx)
            .await
            .expect("the reader task must be dropped, not left running");
        assert!(
            outcome.is_err(),
            "the sender must have been dropped with the aborted task"
        );
    }

    #[tokio::test]
    async fn sse_lines_parse_in_place() {
        let (tx, mut rx) = mpsc::channel::<Ev>(8);
        let payload = r#"{"choices":[{"delta":{"content":"hi"}}]}"#;
        let stream =
            futures_util::stream::iter(vec![Ok::<Bytes, std::convert::Infallible>(Bytes::from(
                format!(": comment\n\n{}\n\ndata: [DONE]\n\n", chunk(payload)),
            ))]);
        pump_sse_with_limit(stream, tx, 1024).await;
        assert!(matches!(rx.recv().await, Some(Ev::Text(t)) if t == "hi"));
        assert!(rx.recv().await.is_none(), "comment/[DONE] produce nothing");
    }

    #[tokio::test]
    async fn final_line_without_newline_is_still_dispatched() {
        // The last SSE line of a stream may arrive without a trailing newline;
        // the spec dispatches the pending event at end of file.
        let (tx, mut rx) = mpsc::channel::<Ev>(8);
        let stream = futures_util::stream::iter(vec![Ok::<Bytes, std::convert::Infallible>(
            Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"content\":\"tail\"}}]}"),
        )]);
        pump_sse_with_limit(stream, tx, 1024).await;
        assert!(matches!(rx.recv().await, Some(Ev::Text(t)) if t == "tail"));
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn oversized_sse_line_fails_the_stream_without_retry() {
        let (tx, mut rx) = mpsc::channel::<Ev>(8);
        let stream = futures_util::stream::iter(vec![Ok::<Bytes, std::convert::Infallible>(
            Bytes::from(format!("data: {}", "x".repeat(64))),
        )]);
        pump_sse_with_limit(stream, tx, 16).await;
        match rx.recv().await {
            Some(Ev::Error(e)) => {
                assert_eq!(e.kind, ErrorKind::Invalid, "floods must not be retryable");
            }
            other => panic!("expected error event, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn single_json_pump_parses_and_respects_the_cap() {
        // Split across chunks: streaming accumulation must reassemble and
        // parse the complete single-JSON body.
        let body = r#"{"choices":[{"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}]}"#;
        let bytes = body.as_bytes();
        let (tx, mut rx) = mpsc::channel::<Ev>(8);
        let stream = futures_util::stream::iter(vec![
            Ok::<Bytes, std::convert::Infallible>(Bytes::copy_from_slice(&bytes[..10])),
            Ok::<Bytes, std::convert::Infallible>(Bytes::copy_from_slice(&bytes[10..])),
        ]);
        pump_single(stream, tx).await;
        // finish_reason is extracted before the message fields.
        assert!(matches!(rx.recv().await, Some(Ev::Finish("STOP"))));
        assert!(matches!(rx.recv().await, Some(Ev::Text(t)) if t == "hi"));
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn single_json_pump_over_the_cap_fails_without_retry() {
        let (tx, mut rx) = mpsc::channel::<Ev>(8);
        let stream = futures_util::stream::iter(vec![
            Ok::<Bytes, std::convert::Infallible>(Bytes::from_static(b"{\"pad\":\"")),
            Ok::<Bytes, std::convert::Infallible>(Bytes::from("x".repeat(32))),
        ]);
        pump_single_with_limit(stream, tx, 16).await;
        match rx.recv().await {
            Some(Ev::Error(e)) => {
                assert_eq!(e.kind, ErrorKind::Invalid, "floods must not be retryable");
            }
            other => panic!("expected error event, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn single_json_pump_invalid_json_is_classified() {
        let (tx, mut rx) = mpsc::channel::<Ev>(8);
        let stream = futures_util::stream::iter(vec![Ok::<Bytes, std::convert::Infallible>(
            Bytes::from_static(b"not json at all"),
        )]);
        pump_single(stream, tx).await;
        match rx.recv().await {
            Some(Ev::Error(_)) => {}
            other => panic!("expected error event, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn error_body_read_stops_at_the_cap() {
        // A runaway error body must be abandoned mid-stream at the cap, not
        // buffered whole (memory red line; the follow-up chunk never lands).
        let stream = futures_util::stream::iter(vec![
            Ok::<Bytes, std::convert::Infallible>(Bytes::from("A".repeat(10))),
            Ok::<Bytes, std::convert::Infallible>(Bytes::from("B".repeat(10))),
        ]);
        let body = read_error_body_with_limit(stream, 12).await;
        assert_eq!(body.len(), 12);
        assert!(body.starts_with("AAAAAAAAAA"));
    }

    #[tokio::test]
    async fn error_body_read_short_and_erroring_bodies() {
        let stream = futures_util::stream::iter(vec![Ok::<Bytes, std::convert::Infallible>(
            Bytes::from_static(b"short"),
        )]);
        assert_eq!(read_error_body_with_limit(stream, 64).await, "short");
        // A transport error mid-read keeps what was received so far.
        let stream = futures_util::stream::iter(vec![
            Ok::<Bytes, String>(Bytes::from_static(b"par")),
            Err("connection reset".to_string()),
        ]);
        assert_eq!(read_error_body_with_limit(stream, 64).await, "par");
    }

    #[tokio::test]
    async fn many_lines_in_one_chunk_all_parse() {
        // TCP coalesces several SSE events into one read; the cursor-based
        // line walk must emit every event exactly once, in order.
        let (tx, mut rx) = mpsc::channel::<Ev>(128);
        let body: String = (0..50)
            .map(|i| {
                chunk(&format!(
                    r#"{{"choices":[{{"delta":{{"content":"{i}"}}}}]}}"#
                ))
            })
            .collect();
        let stream = futures_util::stream::iter(vec![Ok::<Bytes, std::convert::Infallible>(
            Bytes::from(body),
        )]);
        pump_sse_with_limit(stream, tx, 1 << 20).await;
        let mut seen = Vec::new();
        while let Some(Ev::Text(t)) = rx.recv().await {
            seen.push(t);
        }
        assert_eq!(seen.len(), 50);
        for (i, t) in seen.iter().enumerate() {
            assert_eq!(t, &i.to_string());
        }
    }

    #[tokio::test]
    async fn multibyte_chars_survive_any_chunk_split_sse() {
        // U+FFFD regression (2026-08-30): the pumps used to lossy-decode each
        // TCP chunk separately, corrupting a multi-byte char cut by the chunk
        // boundary into U+FFFD. Brute force: cut the SSE body at EVERY byte
        // offset (inside "你" = 3 bytes and "😀" = 4 bytes included).
        let body = chunk(r#"{"choices":[{"delta":{"content":"你😀好"}}]}"#);
        let bytes = body.as_bytes().to_vec();
        for split in 1..bytes.len() {
            let (tx, mut rx) = mpsc::channel::<Ev>(8);
            let stream = futures_util::stream::iter(vec![
                Ok::<Bytes, std::convert::Infallible>(Bytes::copy_from_slice(&bytes[..split])),
                Ok::<Bytes, std::convert::Infallible>(Bytes::copy_from_slice(&bytes[split..])),
            ]);
            pump_sse_with_limit(stream, tx, 1 << 20).await;
            match rx.recv().await {
                Some(Ev::Text(t)) => assert_eq!(t, "你😀好", "split at byte {split}"),
                other => panic!("split at byte {split}: expected text event, got {other:?}"),
            }
            assert!(rx.recv().await.is_none(), "split at byte {split}");
        }
    }

    #[test]
    fn delta_chunk_extracts_content_reasoning_and_tool_calls() {
        let mut chunk = json!({
            "choices": [{
                "delta": {
                    "reasoning_content": "thinking",
                    "tool_calls": [
                        { "id": "call_1", "type": "function", "function": { "name": "aps_emit_x", "arguments": "{\"content\":\"On" } }
                    ]
                },
                "index": 0
            }]
        });
        let mut out = Vec::new();
        extract_oai(&mut chunk, &mut out);
        assert_eq!(out.len(), 2);
        assert!(matches!(&out[0], Ev::Thought(t) if t == "thinking"));
        assert!(
            matches!(&out[1], Ev::ToolCallDelta { name, delta } if name == "aps_emit_x" && delta == "{\"content\":\"On")
        );
        // Arguments continuation frames carry the id only (no name).
        let mut chunk = json!({
            "choices": [{ "delta": { "tool_calls": [ { "id": "call_1", "function": { "arguments": "ce upon" } } ] }, "finish_reason": null }]
        });
        let mut out = Vec::new();
        extract_oai(&mut chunk, &mut out);
        assert!(
            matches!(&out[0], Ev::ToolCallDelta { name, delta } if name.is_empty() && delta == "ce upon")
        );
    }

    #[test]
    fn non_streaming_message_extracts_like_a_delta() {
        let mut chunk = json!({
            "choices": [{
                "message": { "role": "assistant", "content": "answer", "reasoning_content": "deep" },
                "finish_reason": "length"
            }],
            "usage": { "prompt_tokens": 3, "completion_tokens": 10, "total_tokens": 13,
                       "completion_tokens_details": { "reasoning_tokens": 4 } }
        });
        let mut out = Vec::new();
        extract_oai(&mut chunk, &mut out);
        assert_eq!(out.len(), 4);
        assert!(matches!(&out[0], Ev::Usage(u) if u["promptTokenCount"] == 3
            && u["candidatesTokenCount"] == 6 && u["thoughtsTokenCount"] == 4 && u["totalTokenCount"] == 13));
        assert!(matches!(&out[1], Ev::Finish("MAX_TOKENS")));
        assert!(matches!(&out[2], Ev::Thought(t) if t == "deep"));
        assert!(matches!(&out[3], Ev::Text(t) if t == "answer"));
    }

    #[test]
    fn finish_reason_mapping_and_usage_without_details() {
        let mut chunk = json!({
            "choices": [{ "delta": {}, "finish_reason": "content_filter" }],
            "usage": { "prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3 }
        });
        let mut out = Vec::new();
        extract_oai(&mut chunk, &mut out);
        assert!(
            matches!(&out[0], Ev::Usage(u) if u["candidatesTokenCount"] == 2 && u.get("thoughtsTokenCount").is_none())
        );
        assert!(matches!(&out[1], Ev::Finish("SAFETY")));
        for (reason, want) in [
            ("stop", "STOP"),
            ("tool_calls", "STOP"),
            ("length", "MAX_TOKENS"),
        ] {
            assert_eq!(map_finish_reason(reason), want);
        }
        // The final usage-only chunk carries empty choices: usage alone.
        let mut chunk = json!({ "choices": [], "usage": { "prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2 } });
        let mut out = Vec::new();
        extract_oai(&mut chunk, &mut out);
        assert_eq!(out.len(), 1);
        assert!(matches!(&out[0], Ev::Usage(_)));
    }
}
