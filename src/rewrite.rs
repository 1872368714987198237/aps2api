//! Outbound request rewriting (spec §8).
//!
//! RED LINE: a client request body is never forwarded upstream as-is. The
//! upstream request (the official Gemini `GenerateContentRequest`) is always
//! rebuilt from parsed fields: penalty params / max tokens / top_k / client
//! tools are unconditionally removed, sampling params follow the model
//! profile, the thinking level follows the §8.3 matrix, and the safety block
//! is injected. The system prompt stays `systemInstruction` — it is never
//! degraded into a user turn.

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

/// Every replayed model turn carries the thought-signature sentinel: the
/// gateway never holds real signatures, and a missing or fabricated one is a
/// 400 on function-call turns and a quality loss on text turns — skipping
/// validation is the stable choice (user decision). It goes on the first
/// functionCall part of the turn, or the first part when there is none, and
/// never overwrites a value already present (the Gemini port already puts
/// the sentinel where the client had a signature).
fn sign_model_turns(contents: &mut [Value]) {
    for turn in contents {
        if turn.get("role").and_then(Value::as_str) != Some("model") {
            continue;
        }
        let Some(parts) = turn.get_mut("parts").and_then(Value::as_array_mut) else {
            continue;
        };
        let target = parts
            .iter()
            .position(|p| p.get("functionCall").is_some())
            .unwrap_or(0);
        if let Some(obj) = parts.get_mut(target).and_then(Value::as_object_mut) {
            if !obj.contains_key("thoughtSignature") {
                obj.insert("thoughtSignature".into(), json!(SKIP_SIGNATURE));
            }
        }
    }
}

/// Client Gemini `thinkingConfig` (camelCase) with the level clamped onto
/// the model's legal set; every other key passes as-is.
fn clamp_thinking(tc: &Map<String, Value>, profile: &Profile) -> Map<String, Value> {
    let mut out = tc.clone();
    if let Some(level) = out.get("thinkingLevel").and_then(Value::as_str) {
        let level = modelcaps::clamp_level(&normalize_level_word(level), &profile.levels);
        out.insert("thinkingLevel".into(), json!(level.to_uppercase()));
    }
    out
}

/// Build the upstream Gemini request body from the ir (spec §5.2): the
/// channel posts it to `.../models/{model}:generateContent` (or
/// `:streamGenerateContent?alt=sse`). Consumes the ir's
/// contents/system/generation_config by move (the handlers read only the
/// model/bypass/stream metadata afterwards).
pub fn build_request(ir: &mut Ir, port: PortKind, forced_level: &str, profile: &Profile) -> Value {
    // Zero-copy: contents/system/generation_config MOVE out of the ir — the
    // port handlers never touch them after this call. Contents can carry
    // megabytes of base64 images; a deep clone per request is hot-path cost
    // for nothing.
    let mut contents = std::mem::take(&mut ir.contents);
    sign_model_turns(&mut contents);
    let system = ir.system.take();

    // ---- generationConfig (§8.1 / §8.2 / §8.3) ----
    let client = match ir.generation_config.take() {
        Value::Object(map) => map,
        _ => Map::new(),
    };
    let mut gc = Map::new();
    let sampling_allowed = !profile.sampling_deprecated;
    for key in ["temperature", "topP"] {
        if sampling_allowed {
            if let Some(v) = client.get(key) {
                gc.insert(key.to_string(), v.clone());
            }
        }
    }
    for key in [
        "stopSequences",
        "seed",
        "responseMimeType",
        "responseSchema",
        "responseLogprobs",
        "logprobs",
        "mediaResolution",
    ] {
        if let Some(v) = client.get(key) {
            if !v.is_null() {
                gc.insert(key.to_string(), v.clone());
            }
        }
    }

    // ---- thinkingConfig matrix (§8.3) ----
    let thinking: Option<Value> = if port == PortKind::Gemini && forced_level.is_empty() {
        // Pass the client's thinkingConfig through, level clamped.
        client
            .get("thinkingConfig")
            .and_then(Value::as_object)
            .map(|tc| Value::Object(clamp_thinking(tc, profile)))
    } else {
        Some(json!({
            "thinkingLevel": thinking_level_for(profile, forced_level).to_uppercase(),
            "includeThoughts": true,
        }))
    };
    if let Some(t) = thinking {
        gc.insert("thinkingConfig".into(), t);
    }
    // Everything else the client sent (penalties, topK, maxOutputTokens,
    // tools, toolConfig, ...) never leaves this function — it is not copied.

    // ---- assemble ----
    let mut payload = Map::new();
    payload.insert("contents".into(), Value::Array(contents));
    if let Some(sys) = system {
        payload.insert("systemInstruction".into(), sys);
    }
    if !gc.is_empty() {
        payload.insert("generationConfig".into(), Value::Object(gc));
    }
    payload.insert("safetySettings".into(), Value::Array(safety_settings()));
    // Google Search grounding (`<model>-search`): the official tool is an
    // empty `googleSearch` object (Vertex v1 `Tool.googleSearch`, verified
    // against the discovery document and the reference gateways). Exclusive
    // with bypass, which installs its own `tools` later in the pipeline.
    if ir.search {
        payload.insert("tools".into(), json!([{ "googleSearch": {} }]));
    }
    Value::Object(payload)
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
    fn search_variant_adds_the_google_search_tool_only_when_asked() {
        let gc = json!({"temperature": 0.5});
        let profile = modelcaps::profile("gemini-4-argon");
        let plain = build_request(
            &mut ir_for("gemini-4-argon", gc.clone()),
            PortKind::Oai,
            "",
            &profile,
        );
        assert!(plain.get("tools").is_none());
        let mut ir = ir_for("gemini-4-argon", gc);
        ir.search = true;
        let grounded = build_request(&mut ir, PortKind::Oai, "", &profile);
        assert_eq!(grounded["tools"], json!([{ "googleSearch": {} }]));
        // Everything else is unchanged by the search flag.
        assert_eq!(grounded["safetySettings"], plain["safetySettings"]);
        assert_eq!(grounded["contents"], plain["contents"]);
        assert_eq!(grounded["generationConfig"], plain["generationConfig"]);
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
        let g = &p["generationConfig"];
        assert_eq!(g["temperature"], 0.7);
        assert_eq!(g["stopSequences"], json!(["END"]));
        for key in [
            "topK",
            "maxOutputTokens",
            "presencePenalty",
            "frequencyPenalty",
        ] {
            assert!(g.get(key).is_none(), "{key}");
        }
        for key in ["tools", "toolConfig", "model", "stream"] {
            assert!(p.get(key).is_none(), "{key}");
        }
        assert_eq!(p["safetySettings"].as_array().unwrap().len(), 8);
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
        assert!(p["generationConfig"].get("temperature").is_none());
        assert!(p["generationConfig"].get("topP").is_none());
    }

    #[test]
    fn system_instruction_stays_a_system_instruction() {
        let mut ir = ir_for("gemini-4-argon", json!({}));
        let sys = json!({ "role": "user", "parts": [{ "text": "be nice" }, { "text": "really" }] });
        ir.system = Some(sys.clone());
        // No user turn at all: the system role is still never degraded.
        ir.contents = vec![json!({"role": "model", "parts": [{"text": "ok"}]})];
        let p = build_request(
            &mut ir,
            PortKind::Oai,
            "",
            &modelcaps::profile("gemini-4-argon"),
        );
        assert_eq!(p["systemInstruction"], sys);
        let contents = p["contents"].as_array().unwrap();
        assert_eq!(contents.len(), 1);
        assert_eq!(contents[0]["role"], "model");
    }

    #[test]
    fn model_turns_carry_the_signature_sentinel_and_images_pass_through() {
        let mut ir = ir_for("gemini-4-argon", json!({}));
        ir.contents = vec![
            json!({"role": "user", "parts": [
                { "text": "what is this?" },
                { "inlineData": { "mimeType": "image/png", "data": "AA" } }
            ]}),
            json!({"role": "model", "parts": [{"text": "a cat"}]}),
            // A turn the Gemini port already signed keeps its value.
            json!({"role": "model", "parts": [
                { "text": "signed", "thoughtSignature": "x" },
                { "functionCall": { "name": "f", "args": {} } }
            ]}),
        ];
        let p = build_request(
            &mut ir,
            PortKind::Oai,
            "",
            &modelcaps::profile("gemini-4-argon"),
        );
        let contents = p["contents"].as_array().unwrap();
        assert_eq!(contents[0]["parts"][0].get("thoughtSignature"), None);
        assert_eq!(contents[0]["parts"][1]["inlineData"]["data"], "AA");
        assert_eq!(contents[1]["parts"][0]["thoughtSignature"], SKIP_SIGNATURE);
        assert_eq!(contents[2]["parts"][0]["thoughtSignature"], "x");
        // The turn signature goes on the first functionCall part when there
        // is one (reference rule), never over an existing value.
        assert_eq!(contents[2]["parts"][1]["thoughtSignature"], SKIP_SIGNATURE);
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
        let tc = &p["generationConfig"]["thinkingConfig"];
        assert_eq!(tc["thinkingLevel"], "HIGH");
        assert_eq!(tc["includeThoughts"], true);

        // forced=minimal on 3.1-pro (no minimal level) -> clamps up to LOW.
        let mut ir = ir_for("gemini-3.1-pro", json!({}));
        let p = build_request(
            &mut ir,
            PortKind::Oai,
            "minimal",
            &modelcaps::profile("gemini-3.1-pro"),
        );
        assert_eq!(
            p["generationConfig"]["thinkingConfig"]["thinkingLevel"],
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
            p["generationConfig"]["thinkingConfig"]["thinkingLevel"],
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
            p["generationConfig"]["thinkingConfig"]["thinkingLevel"],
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
        let tc = &p["generationConfig"]["thinkingConfig"];
        assert_eq!(tc["thinkingLevel"], "LOW");
        assert_eq!(tc["includeThoughts"], false);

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
            p["generationConfig"]["thinkingConfig"]["thinkingLevel"],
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
            p["generationConfig"]["thinkingConfig"]["thinkingLevel"],
            "LOW"
        );
    }

    #[test]
    fn structured_output_and_seed_pass_through() {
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
        let g = &p["generationConfig"];
        assert_eq!(g["seed"], 42);
        assert_eq!(g["responseMimeType"], "application/json");
        assert_eq!(
            g["responseSchema"]["properties"]["user_name"]["type"],
            "string"
        );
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
