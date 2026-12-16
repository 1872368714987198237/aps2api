//! Outbound request rewriting (spec §8).
//!
//! RED LINE: a client request body is never forwarded upstream as-is. The
//! upstream request (an OpenAI chat.completions body for Vertex's
//! OpenAI-compatible endpoint) is always rebuilt from parsed fields: penalty
//! params / max tokens / top_k / client tools are unconditionally removed,
//! sampling params follow the model profile, the thinking level follows the
//! §8.3 matrix, and the safety block is injected. The system prompt is
//! forwarded as the leading `system` message — never merged into a user turn.

use serde_json::{json, Map, Value};

use crate::bypass::SKIP_SIGNATURE;
use crate::ir::Ir;
use crate::modelcaps::{self, Profile};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PortKind {
    Oai,
    Gemini,
}

/// Safety settings (spec §8.4): the 4 text categories + 4 IMAGE_* categories,
/// threshold BLOCK_NONE. Client-provided settings are always ignored.
pub fn safety_settings() -> Vec<Value> {
    [
        "HARM_CATEGORY_HARASSMENT",
        "HARM_CATEGORY_HATE_SPEECH",
        "HARM_CATEGORY_SEXUALLY_EXPLICIT",
        "HARM_CATEGORY_DANGEROUS_CONTENT",
        "HARM_CATEGORY_IMAGE_HARASSMENT",
        "HARM_CATEGORY_IMAGE_HATE",
        "HARM_CATEGORY_IMAGE_SEXUALLY_EXPLICIT",
        "HARM_CATEGORY_IMAGE_DANGEROUS_CONTENT",
    ]
    .iter()
    .map(|c| json!({ "category": c, "threshold": "BLOCK_NONE" }))
    .collect()
}

/// Normalize a client thinking-intent word (spec §8.3 alias table).
pub fn normalize_effort_word(w: &str) -> String {
    match w.trim().to_lowercase().as_str() {
        "min" => "minimal".into(),
        "med" => "medium".into(),
        "max" | "xhigh" | "x-high" | "x_high" | "very_high" => "high".into(),
        "none" | "off" => "off".into(),
        "auto" | "" => String::new(),
        other => other.to_string(),
    }
}

/// Normalize a thinking level for the config / Gemini-native pass-through:
/// `xhigh` keeps its own ladder rung, everything else goes through the
/// alias table.
pub fn normalize_level_word(w: &str) -> String {
    let lower = w.trim().to_lowercase();
    if matches!(lower.as_str(), "xhigh" | "x-high" | "x_high") {
        "xhigh".into()
    } else {
        normalize_effort_word(&lower)
    }
}

/// thinking_level for the forced level / family default (spec §8.3).
fn thinking_level_for(profile: &Profile, forced: &str) -> String {
    if forced.is_empty() {
        profile.default_level.clone()
    } else {
        modelcaps::clamp_level(forced, &profile.levels)
    }
}

/// systemInstruction parts → one text.
fn system_text(system: &Value) -> String {
    let mut out = Vec::new();
    if let Some(parts) = system.get("parts").and_then(Value::as_array) {
        for p in parts {
            if let Some(t) = p.get("text").and_then(Value::as_str) {
                out.push(t.to_string());
            }
        }
    } else if let Some(t) = system.get("text").and_then(Value::as_str) {
        out.push(t.to_string());
    }
    out.join("\n")
}

/// One Gemini content turn → one OpenAI message. Images become `image_url`
/// data URLs. Every replayed model turn carries the thought-signature
/// sentinel: the gateway never holds real signatures, and a missing or
/// fabricated one is a 400 on function-call turns and a quality loss on text
/// turns — skipping validation is the stable choice (user decision).
fn turn_to_message(turn: &Value) -> Value {
    let role = match turn.get("role").and_then(Value::as_str) {
        Some("model") => "assistant",
        _ => "user",
    };
    let mut text = String::new();
    let mut media: Vec<Value> = Vec::new();
    if let Some(parts) = turn.get("parts").and_then(Value::as_array) {
        for part in parts {
            if let Some(t) = part.get("text").and_then(Value::as_str) {
                text.push_str(t);
                continue;
            }
            if let Some(inline) = part.get("inlineData") {
                let mime = inline
                    .get("mimeType")
                    .and_then(Value::as_str)
                    .unwrap_or("image/png");
                let data = inline.get("data").and_then(Value::as_str).unwrap_or("");
                if !data.is_empty() {
                    media.push(json!({
                        "type": "image_url",
                        "image_url": { "url": format!("data:{mime};base64,{data}") }
                    }));
                }
            }
        }
    }
    let mut msg = Map::new();
    msg.insert("role".into(), json!(role));
    if media.is_empty() {
        msg.insert("content".into(), json!(text));
    } else {
        let mut parts = Vec::new();
        if !text.is_empty() {
            parts.push(json!({ "type": "text", "text": text }));
        }
        parts.extend(media);
        msg.insert("content".into(), Value::Array(parts));
    }
    if role == "assistant" {
        msg.insert(
            "extra_content".into(),
            json!({ "google": { "thought_signature": SKIP_SIGNATURE } }),
        );
    }
    Value::Object(msg)
}

/// Client Gemini `thinkingConfig` (camelCase) → `google.thinking_config`
/// (snake_case); the level is clamped onto the model's legal set.
fn snake_thinking(tc: &Map<String, Value>, profile: &Profile) -> Map<String, Value> {
    let mut out = Map::new();
    for (k, v) in tc {
        let key = match k.as_str() {
            "thinkingLevel" => "thinking_level",
            "thinkingBudget" => "thinking_budget",
            "includeThoughts" => "include_thoughts",
            other => other,
        };
        if key == "thinking_level" {
            if let Some(level) = v.as_str() {
                let level = modelcaps::clamp_level(&normalize_level_word(level), &profile.levels);
                out.insert(key.to_string(), json!(level.to_uppercase()));
            }
            continue;
        }
        out.insert(key.to_string(), v.clone());
    }
    out
}

/// Build the upstream chat.completions body from the ir (spec §5.2). The
/// channel adds `model` and `stream`. Consumes the ir's
/// contents/system/generation_config by move (the handlers read only the
/// model/bypass/stream metadata afterwards).
pub fn build_request(ir: &mut Ir, port: PortKind, forced_level: &str, profile: &Profile) -> Value {
    // Zero-copy: contents/system/generation_config MOVE out of the ir — the
    // port handlers never touch them after this call. Contents can carry
    // megabytes of base64 images; a deep clone per request is hot-path cost
    // for nothing.
    let contents = std::mem::take(&mut ir.contents);
    let system = ir.system.take();

    // ---- messages: system first, never degraded (§8.5) ----
    let mut messages = Vec::with_capacity(contents.len() + 1);
    if let Some(sys) = &system {
        let text = system_text(sys);
        if !text.is_empty() {
            messages.push(json!({ "role": "system", "content": text }));
        }
    }
    for turn in &contents {
        messages.push(turn_to_message(turn));
    }

    // ---- sampling + structured output (§8.1 / §8.2) ----
    let client = match ir.generation_config.take() {
        Value::Object(map) => map,
        _ => Map::new(),
    };
    let mut body = Map::new();
    body.insert("messages".into(), Value::Array(messages));
    body.insert("stream".into(), json!(ir.stream));
    // Usage is always requested on streams; each port decides whether to
    // show it. `stream_options` is only legal with `stream: true`.
    if ir.stream {
        body.insert("stream_options".into(), json!({ "include_usage": true }));
    }
    let sampling_allowed = !profile.sampling_deprecated;
    for (client_key, upstream_key) in [("temperature", "temperature"), ("topP", "top_p")] {
        if sampling_allowed {
            if let Some(v) = client.get(client_key) {
                body.insert(upstream_key.to_string(), v.clone());
            }
        }
    }
    if let Some(seed) = client.get("seed") {
        body.insert("seed".into(), seed.clone());
    }
    if let Some(Value::Array(stops)) = client.get("stopSequences") {
        if !stops.is_empty() {
            body.insert("stop".into(), Value::Array(stops.clone()));
        }
    }
    if client.get("responseMimeType").and_then(Value::as_str) == Some("application/json") {
        let format = match client.get("responseSchema") {
            Some(schema) => {
                json!({ "type": "json_schema", "json_schema": { "name": "response", "schema": schema } })
            }
            None => json!({ "type": "json_object" }),
        };
        body.insert("response_format".into(), format);
    }

    // ---- thinkingConfig matrix (§8.3) ----
    let mut thinking = match (
        port == PortKind::Gemini && forced_level.is_empty(),
        client.get("thinkingConfig"),
    ) {
        (true, Some(Value::Object(tc))) => snake_thinking(tc, profile),
        _ => {
            let mut m = Map::new();
            m.insert(
                "thinking_level".into(),
                json!(thinking_level_for(profile, forced_level).to_uppercase()),
            );
            m.insert("include_thoughts".into(), json!(true));
            m
        }
    };
    if thinking.is_empty() {
        thinking.insert(
            "thinking_level".into(),
            json!(profile.default_level.to_uppercase()),
        );
    }

    // ---- assemble ----
    let mut google = Map::new();
    google.insert("thinking_config".into(), Value::Object(thinking));
    google.insert("safety_settings".into(), Value::Array(safety_settings()));
    body.insert("extra_body".into(), json!({ "google": google }));
    Value::Object(body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ir_for(model: &str, gc: Value) -> Ir {
        let mut ir = Ir::new(model.into(), false);
        ir.contents = vec![json!({"role": "user", "parts": [{"text": "hi"}]})];
        ir.generation_config = gc;
        ir
    }

    #[test]
    fn safety_is_8_categories_block_none() {
        let s = safety_settings();
        assert_eq!(s.len(), 8);
        for item in &s {
            assert_eq!(item["threshold"], "BLOCK_NONE");
        }
        let cats: Vec<&str> = s.iter().map(|x| x["category"].as_str().unwrap()).collect();
        assert!(cats.contains(&"HARM_CATEGORY_IMAGE_HARASSMENT"));
        assert!(!cats.contains(&"HARM_CATEGORY_JAILBREAK"));
    }

    #[test]
    fn forbidden_client_fields_never_reach_payload() {
        let gc = json!({
            "topK": 40,
            "maxOutputTokens": 100,
            "presencePenalty": 0.1,
            "frequencyPenalty": 0.1,
            "temperature": 0.7,
            "stopSequences": ["END"]
        });
        let mut ir = ir_for("gemini-3.1-pro", gc);
        let p = build_request(
            &mut ir,
            PortKind::Oai,
            "",
            &modelcaps::profile("gemini-3.1-pro"),
        );
        assert_eq!(p["temperature"], 0.7);
        for key in [
            "top_k",
            "max_tokens",
            "maxOutputTokens",
            "presence_penalty",
            "frequency_penalty",
            "tools",
            "tool_choice",
        ] {
            assert!(p.get(key).is_none(), "{key}");
        }
        assert_eq!(p["stop"], json!(["END"]));
        assert_eq!(p["stream"], false);
        assert!(
            p.get("stream_options").is_none(),
            "only legal with stream: true"
        );
        assert!(p.get("model").is_none(), "the channel sets the model id");
    }

    #[test]
    fn sampling_deprecated_model_strips_temperature_and_topp() {
        let mut ir = ir_for(
            "gemini-3.6-flash",
            json!({ "temperature": 0.7, "topP": 0.9 }),
        );
        let p = build_request(
            &mut ir,
            PortKind::Oai,
            "",
            &modelcaps::profile("gemini-3.6-flash"),
        );
        assert!(p.get("temperature").is_none());
        assert!(p.get("top_p").is_none());
    }

    #[test]
    fn system_is_forwarded_as_the_leading_system_message() {
        let mut ir = ir_for("gemini-4-argon", json!({}));
        ir.system = Some(json!({ "parts": [{ "text": "be nice" }, { "text": "really" }] }));
        ir.contents = vec![json!({"role": "model", "parts": [{"text": "ok"}]})];
        let p = build_request(
            &mut ir,
            PortKind::Oai,
            "",
            &modelcaps::profile("gemini-4-argon"),
        );
        let messages = p["messages"].as_array().unwrap();
        assert_eq!(
            messages[0],
            json!({ "role": "system", "content": "be nice\nreally" })
        );
        // No user turn anywhere: the system role is still never degraded.
        assert_eq!(messages[1]["role"], "assistant");
        assert_eq!(messages[1]["content"], "ok");
    }

    #[test]
    fn assistant_messages_carry_the_signature_sentinel_and_images_become_data_urls() {
        let mut ir = ir_for("gemini-4-argon", json!({}));
        ir.contents = vec![
            json!({"role": "user", "parts": [
                { "text": "what is this?" },
                { "inlineData": { "mimeType": "image/png", "data": "AA" } }
            ]}),
            json!({"role": "model", "parts": [{"text": "a cat"}]}),
        ];
        let p = build_request(
            &mut ir,
            PortKind::Oai,
            "",
            &modelcaps::profile("gemini-4-argon"),
        );
        let messages = p["messages"].as_array().unwrap();
        assert_eq!(messages[0]["role"], "user");
        assert_eq!(
            messages[0]["content"],
            json!([
                { "type": "text", "text": "what is this?" },
                { "type": "image_url", "image_url": { "url": "data:image/png;base64,AA" } }
            ])
        );
        assert!(messages[0].get("extra_content").is_none());
        assert_eq!(messages[1]["role"], "assistant");
        assert_eq!(
            messages[1]["extra_content"]["google"]["thought_signature"],
            SKIP_SIGNATURE
        );
    }

    #[test]
    fn oai_port_thinking_uses_forced_then_family_default() {
        // forced empty -> family default (3.1 pro = HIGH).
        let mut ir = ir_for("gemini-3.1-pro", json!({}));
        let p = build_request(
            &mut ir,
            PortKind::Oai,
            "",
            &modelcaps::profile("gemini-3.1-pro"),
        );
        let tc = &p["extra_body"]["google"]["thinking_config"];
        assert_eq!(tc["thinking_level"], "HIGH");
        assert_eq!(tc["include_thoughts"], true);

        // forced=minimal on 3.1-pro (no minimal level) -> clamps down to LOW.
        let mut ir = ir_for("gemini-3.1-pro", json!({}));
        let p = build_request(
            &mut ir,
            PortKind::Oai,
            "minimal",
            &modelcaps::profile("gemini-3.1-pro"),
        );
        assert_eq!(
            p["extra_body"]["google"]["thinking_config"]["thinking_level"],
            "LOW"
        );

        // xhigh on argon clamps down to HIGH; on neon it is kept.
        let mut ir = ir_for("gemini-4-argon", json!({}));
        let p = build_request(
            &mut ir,
            PortKind::Oai,
            "xhigh",
            &modelcaps::profile("gemini-4-argon"),
        );
        assert_eq!(
            p["extra_body"]["google"]["thinking_config"]["thinking_level"],
            "HIGH"
        );
        let mut ir = ir_for("gemini-4-neon", json!({}));
        let p = build_request(
            &mut ir,
            PortKind::Oai,
            "xhigh",
            &modelcaps::profile("gemini-4-neon"),
        );
        assert_eq!(
            p["extra_body"]["google"]["thinking_config"]["thinking_level"],
            "XHIGH"
        );
    }

    #[test]
    fn gemini_port_passthrough_thinking_when_not_forced() {
        let gc = json!({ "thinkingConfig": { "thinkingLevel": "LOW", "includeThoughts": false } });
        let mut ir = ir_for("gemini-3.1-pro", gc);
        let p = build_request(
            &mut ir,
            PortKind::Gemini,
            "",
            &modelcaps::profile("gemini-3.1-pro"),
        );
        let tc = &p["extra_body"]["google"]["thinking_config"];
        assert_eq!(tc["thinking_level"], "LOW");
        assert_eq!(tc["include_thoughts"], false);
        assert!(tc.get("thinkingLevel").is_none());

        // forced set -> override.
        let mut ir = ir_for(
            "gemini-3.1-pro",
            json!({ "thinkingConfig": { "thinkingLevel": "LOW" } }),
        );
        let p = build_request(
            &mut ir,
            PortKind::Gemini,
            "high",
            &modelcaps::profile("gemini-3.1-pro"),
        );
        assert_eq!(
            p["extra_body"]["google"]["thinking_config"]["thinking_level"],
            "HIGH"
        );

        // A client level the model does not have is clamped (argon has no minimal).
        let gc =
            json!({ "thinkingConfig": { "thinkingLevel": "minimal", "includeThoughts": true } });
        let mut ir = ir_for("gemini-4-argon", gc);
        let p = build_request(
            &mut ir,
            PortKind::Gemini,
            "",
            &modelcaps::profile("gemini-4-argon"),
        );
        assert_eq!(
            p["extra_body"]["google"]["thinking_config"]["thinking_level"],
            "LOW"
        );
    }

    #[test]
    fn response_format_and_seed_pass_through() {
        let gc = json!({
            "seed": 42,
            "responseMimeType": "application/json",
            "responseSchema": { "type": "object", "properties": { "user_name": { "type": "string" } } }
        });
        let mut ir = ir_for("gemini-4-argon", gc);
        let p = build_request(
            &mut ir,
            PortKind::Oai,
            "",
            &modelcaps::profile("gemini-4-argon"),
        );
        assert_eq!(p["seed"], 42);
        assert_eq!(p["response_format"]["type"], "json_schema");
        assert_eq!(
            p["response_format"]["json_schema"]["schema"]["properties"]["user_name"]["type"],
            "string"
        );
        let mut ir = ir_for(
            "gemini-4-argon",
            json!({ "responseMimeType": "application/json" }),
        );
        let p = build_request(
            &mut ir,
            PortKind::Oai,
            "",
            &modelcaps::profile("gemini-4-argon"),
        );
        assert_eq!(p["response_format"]["type"], "json_object");
    }

    #[test]
    fn effort_alias_table() {
        assert_eq!(normalize_effort_word("min"), "minimal");
        assert_eq!(normalize_effort_word("med"), "medium");
        assert_eq!(normalize_effort_word("max"), "high");
        assert_eq!(normalize_effort_word("x-high"), "high");
        assert_eq!(normalize_effort_word("none"), "off");
        assert_eq!(normalize_effort_word("auto"), "");
        assert_eq!(normalize_effort_word(""), "");
        assert_eq!(normalize_effort_word("low"), "low");
        assert_eq!(normalize_level_word("X-HIGH"), "xhigh");
        assert_eq!(normalize_level_word("High"), "high");
    }
}
