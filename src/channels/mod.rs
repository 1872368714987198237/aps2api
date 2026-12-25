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
                    handle_line(&line, &tx, extract_gemini).await;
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
                    handle_line(&line, &tx, extract_gemini).await;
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
            extract_gemini(&mut chunk, &mut events);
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

/// `part.thought` may arrive as bool or as the STRING "true"/"false" (a
/// string "false" is falsy — compare by content).
fn thought_flag(part: &Value) -> bool {
    match part.get("thought") {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => matches!(s.as_str(), "true" | "True"),
        _ => false,
    }
}

fn ends_with_unspecified(s: &str) -> bool {
    s.ends_with("_UNSPECIFIED")
}

/// One GenerateContentResponse — a streaming frame or the whole non-streaming
/// body — → zero or more events (spec §13.2). `*_UNSPECIFIED` proto defaults
/// are filtered; every field may be absent on a frame.
///
/// Takes `&mut Value` and MOVES the fields it consumes (remove, not clone):
/// this runs once per streamed event, on the hottest path in the process.
pub fn extract_gemini(chunk: &mut Value, out: &mut Vec<Ev>) {
    // promptFeedback.blockReason (+ optional blockReasonMessage): the prompt
    // itself was refused; nothing else follows.
    if let Some(pf) = chunk
        .get_mut("promptFeedback")
        .and_then(Value::as_object_mut)
    {
        let reason = match pf.remove("blockReason") {
            Some(Value::String(r)) => Some(r),
            _ => None,
        };
        if let Some(reason) = reason {
            if !reason.is_empty() && !ends_with_unspecified(&reason) {
                let mut msg = reason;
                if let Some(Value::String(extra)) = pf.remove("blockReasonMessage") {
                    if !extra.is_empty() {
                        msg = format!("{msg}: {extra}");
                    }
                }
                out.push(Ev::Blocked(msg));
            }
        }
    }

    if let Some(candidates) = chunk.get_mut("candidates").and_then(Value::as_array_mut) {
        for cand in candidates {
            if let Some(parts) = cand
                .get_mut("content")
                .and_then(|c| c.get_mut("parts"))
                .and_then(Value::as_array_mut)
            {
                for part in parts.iter_mut() {
                    // Text runs first so empty shell fields can never swallow
                    // real content.
                    if let Some(Value::String(text)) = part.get_mut("text").map(Value::take) {
                        if !text.is_empty() {
                            out.push(if thought_flag(part) {
                                Ev::Thought(text)
                            } else {
                                Ev::Text(text)
                            });
                            continue;
                        }
                    }
                    if let Some(fc) = part.get_mut("functionCall").and_then(Value::as_object_mut) {
                        extract_function_call(fc, out);
                    }
                }
            }
            if let Some(Value::String(finish)) = cand.get_mut("finishReason").map(Value::take) {
                if !finish.is_empty() && !ends_with_unspecified(&finish) {
                    out.push(Ev::Finish(finish));
                }
            }
            // Google Search grounding (`<model>-search`): the citations
            // object, passed on whole for the emitters.
            if let Some(Value::Object(grounding)) =
                cand.get_mut("groundingMetadata").map(Value::take)
            {
                if !grounding.is_empty() {
                    out.push(Ev::Grounding(Value::Object(grounding)));
                }
            }
        }
    }

    if let Some(Value::Object(map)) = chunk.get_mut("usageMetadata").map(Value::take) {
        if !map.is_empty() {
            out.push(Ev::Usage(Value::Object(map)));
        }
    }
}

/// One `functionCall` → its `partialArgs` pieces (decoded argument-string
/// fragments, in order) and its complete `args` (JSON text). With
/// `streamFunctionCallArguments` on, the opening part carries the name and
/// the following ones only `partialArgs`; the complete `args` arrive in the
/// same or a later frame.
fn extract_function_call(fc: &mut Map<String, Value>, out: &mut Vec<Ev>) {
    // The name first: the opening part may carry name, pieces AND args in
    // one frame, and the bypass extractor needs the name before the pieces.
    if let Some(Value::String(n)) = fc.remove("name") {
        if !n.is_empty() {
            out.push(Ev::ToolCallDelta {
                name: n,
                delta: String::new(),
            });
        }
    }
    if let Some(Value::Array(pieces)) = fc.get_mut("partialArgs") {
        for piece in pieces.iter_mut() {
            let path = piece
                .get("jsonPath")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let value = match piece.get_mut("stringValue").map(Value::take) {
                Some(Value::String(s)) => s,
                _ => String::new(),
            };
            if !value.is_empty() {
                out.push(Ev::ToolCallPiece { path, value });
            }
        }
    }
    if let Some(args) = fc.remove("args") {
        out.push(Ev::ToolCallDelta {
            name: String::new(),
            delta: args.to_string(),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn chunk(text: &str) -> String {
        format!("data: {text}\n\n")
    }

    fn text_frame(text: &str) -> String {
        chunk(
            &json!({ "candidates": [{ "content": { "parts": [{ "text": text }] } }] }).to_string(),
        )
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
        let stream =
            futures_util::stream::iter(vec![Ok::<Bytes, std::convert::Infallible>(Bytes::from(
                format!(": comment\n\n{}\n\ndata: [DONE]\n\n", text_frame("hi")),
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
            Bytes::from(text_frame("tail")),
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
        let body =
            r#"{"candidates":[{"content":{"parts":[{"text":"hi"}]},"finishReason":"STOP"}]}"#;
        let bytes = body.as_bytes();
        let (tx, mut rx) = mpsc::channel::<Ev>(8);
        let stream = futures_util::stream::iter(vec![
            Ok::<Bytes, std::convert::Infallible>(Bytes::copy_from_slice(&bytes[..10])),
            Ok::<Bytes, std::convert::Infallible>(Bytes::copy_from_slice(&bytes[10..])),
        ]);
        pump_single(stream, tx).await;
        assert!(matches!(rx.recv().await, Some(Ev::Text(t)) if t == "hi"));
        assert!(matches!(rx.recv().await, Some(Ev::Finish(f)) if f == "STOP"));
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
        let body: String = (0..50).map(|i| text_frame(&i.to_string())).collect();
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
        let body = text_frame("你😀好");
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
    fn frame_extracts_text_thought_and_function_call() {
        let mut frame = json!({
            "candidates": [{
                "content": { "role": "model", "parts": [
                    { "text": "thinking", "thought": true },
                    { "text": "answer" },
                    { "functionCall": { "name": "emit_a1b2", "partialArgs": [
                        { "jsonPath": "$.content", "stringValue": "Once upon", "willContinue": true }
                    ] } },
                    { "functionCall": { "partialArgs": [
                        { "jsonPath": "$.content", "stringValue": " a time", "willContinue": false }
                    ], "args": { "content": "Once upon a time" }, "willContinue": false } }
                ] },
                "finishReason": "STOP"
            }],
            "usageMetadata": { "promptTokenCount": 3, "candidatesTokenCount": 5, "thoughtsTokenCount": 2, "totalTokenCount": 10 }
        });
        let mut out = Vec::new();
        extract_gemini(&mut frame, &mut out);
        assert_eq!(out.len(), 8);
        assert!(matches!(&out[0], Ev::Thought(t) if t == "thinking"));
        assert!(matches!(&out[1], Ev::Text(t) if t == "answer"));
        // Opening part: the name alone (empty args), then its pieces.
        assert!(
            matches!(&out[2], Ev::ToolCallDelta { name, delta } if name == "emit_a1b2" && delta.is_empty())
        );
        assert!(
            matches!(&out[3], Ev::ToolCallPiece { path, value } if path == "$.content" && value == "Once upon")
        );
        assert!(
            matches!(&out[4], Ev::ToolCallPiece { path, value } if path == "$.content" && value == " a time")
        );
        // Continuation parts carry no name: empty, never fabricated.
        assert!(
            matches!(&out[5], Ev::ToolCallDelta { name, delta } if name.is_empty() && delta == r#"{"content":"Once upon a time"}"#)
        );
        assert!(matches!(&out[6], Ev::Finish(f) if f == "STOP"));
        assert!(matches!(&out[7], Ev::Usage(u) if u["thoughtsTokenCount"] == 2));
    }

    #[test]
    fn grounding_metadata_becomes_one_event() {
        let mut frame = json!({
            "candidates": [{
                "content": { "role": "model", "parts": [{ "text": "Paris is the capital." }] },
                "groundingMetadata": {
                    "webSearchQueries": ["capital of france"],
                    "groundingChunks": [{ "web": { "uri": "https://example.com/a", "title": "A" } }],
                    "groundingSupports": [{ "segment": { "startIndex": 0, "endIndex": 25 }, "groundingChunkIndices": [0] }]
                },
                "finishReason": "STOP"
            }]
        });
        let mut out = Vec::new();
        extract_gemini(&mut frame, &mut out);
        assert_eq!(out.len(), 3);
        assert!(matches!(&out[0], Ev::Text(t) if t == "Paris is the capital."));
        assert!(matches!(&out[1], Ev::Finish(f) if f == "STOP"));
        assert!(
            matches!(&out[2], Ev::Grounding(g) if g["groundingChunks"][0]["web"]["uri"] == "https://example.com/a")
        );
        // Consumed: a second pass over the same frame yields nothing.
        let mut again = Vec::new();
        extract_gemini(&mut frame, &mut again);
        assert!(again.is_empty());
    }

    #[test]
    fn opening_call_without_args_and_string_thought_flag() {
        let mut frame = json!({
            "candidates": [{ "content": { "parts": [
                { "functionCall": { "name": "emit_a1b2", "willContinue": true } },
                { "text": "yes", "thought": "true" },
                { "text": "no", "thought": "false" }
            ] }, "finishReason": "FINISH_REASON_UNSPECIFIED" }]
        });
        let mut out = Vec::new();
        extract_gemini(&mut frame, &mut out);
        assert_eq!(out.len(), 3);
        assert!(
            matches!(&out[0], Ev::ToolCallDelta { name, delta } if name == "emit_a1b2" && delta.is_empty())
        );
        assert!(matches!(&out[1], Ev::Thought(t) if t == "yes"));
        assert!(matches!(&out[2], Ev::Text(t) if t == "no"));
    }

    #[test]
    fn blocked_prompt_and_absent_fields() {
        let mut frame =
            json!({ "promptFeedback": { "blockReason": "SAFETY", "blockReasonMessage": "nsfw" } });
        let mut out = Vec::new();
        extract_gemini(&mut frame, &mut out);
        assert!(matches!(&out[0], Ev::Blocked(b) if b == "SAFETY: nsfw"));

        let mut frame = json!({ "candidates": [{ "content": { "parts": [] }, "finishReason": "OTHER" }], "usageMetadata": {} });
        let mut out = Vec::new();
        extract_gemini(&mut frame, &mut out);
        assert_eq!(out.len(), 1);
        assert!(matches!(&out[0], Ev::Finish(f) if f == "OTHER"));

        let mut frame = json!({ "candidates": [{ "content": { "parts": [{ "text": "" }] } }] });
        let mut out = Vec::new();
        extract_gemini(&mut frame, &mut out);
        assert!(out.is_empty(), "empty shell text produces nothing");
    }
}
