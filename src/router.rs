//! Model routing: model.json is the alias table.
//!
//! Every listed model is exposed under two names — the bare name (normal
//! generation) and `bypass-<name>` (tool-call bypass, bypass.rs). Both
//! `bypass-` and `bypass/` are accepted so the alias also works on the
//! Gemini-native path, where a `/` inside the model segment is legal.
//! Resolution order: strip the routing prefix, apply `alias_map`, require the
//! result to be listed (404 otherwise).

use crate::config::ModelFile;
use crate::ir::ApiError;

/// Accepted routing prefixes for the bypass variant.
pub const BYPASS_PREFIXES: [&str; 2] = ["bypass-", "bypass/"];
/// How the bypass alias is spelled in the model lists.
pub const BYPASS_LIST_PREFIX: &str = "bypass-";

/// Split a requested model name into (bare name, bypass flag). A name that is
/// nothing but the prefix stays whole (it is simply not a listed model).
pub fn split_model_name(requested: &str) -> (String, bool) {
    let name = requested.trim();
    for prefix in BYPASS_PREFIXES {
        if let Some(rest) = name.strip_prefix(prefix) {
            if !rest.is_empty() {
                return (rest.to_string(), true);
            }
        }
    }
    (name.to_string(), false)
}

/// Resolve a requested name against model.json: `(listed name, bypass)`.
pub fn resolve(models: &ModelFile, requested: &str) -> Result<(String, bool), ApiError> {
    let (bare, bypass) = split_model_name(requested);
    let name = models.alias_map.get(&bare).cloned().unwrap_or(bare);
    if models.models.iter().any(|m| m == &name) {
        Ok((name, bypass))
    } else {
        Err(ApiError {
            status: 404,
            message: format!("model {requested:?} is not in model.json"),
        })
    }
}

/// Every exposed model id, bare names first and then the bypass aliases.
pub fn listed_models(models: &ModelFile) -> Vec<String> {
    let mut out = Vec::with_capacity(models.models.len() * 2);
    out.extend(models.models.iter().cloned());
    out.extend(
        models
            .models
            .iter()
            .map(|m| format!("{BYPASS_LIST_PREFIX}{m}")),
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn models() -> ModelFile {
        let mut alias_map = HashMap::new();
        alias_map.insert("gpt-4o".to_string(), "gemini-4-argon".to_string());
        ModelFile {
            models: vec!["gemini-4-argon".into(), "gemini-4-neon".into()],
            alias_map,
        }
    }

    #[test]
    fn bare_names_do_not_bypass() {
        assert_eq!(
            split_model_name("gemini-4-argon"),
            ("gemini-4-argon".into(), false)
        );
        assert_eq!(
            split_model_name("  gemini-4-neon "),
            ("gemini-4-neon".into(), false)
        );
    }

    #[test]
    fn both_prefix_spellings_flag_bypass() {
        assert_eq!(
            split_model_name("bypass-gemini-4-argon"),
            ("gemini-4-argon".into(), true)
        );
        assert_eq!(
            split_model_name("bypass/gemini-4-argon"),
            ("gemini-4-argon".into(), true)
        );
        // A prefix alone is not an alias.
        assert_eq!(split_model_name("bypass-"), ("bypass-".into(), false));
        // Unknown prefixes stay part of the name.
        assert_eq!(
            split_model_name("fake-streaming/express/x"),
            ("fake-streaming/express/x".into(), false)
        );
    }

    #[test]
    fn resolve_strips_prefix_then_applies_alias_map() {
        let m = models();
        assert_eq!(
            resolve(&m, "gemini-4-argon").unwrap(),
            ("gemini-4-argon".into(), false)
        );
        assert_eq!(
            resolve(&m, "bypass-gemini-4-neon").unwrap(),
            ("gemini-4-neon".into(), true)
        );
        assert_eq!(
            resolve(&m, "gpt-4o").unwrap(),
            ("gemini-4-argon".into(), false)
        );
        assert_eq!(
            resolve(&m, "bypass/gpt-4o").unwrap(),
            ("gemini-4-argon".into(), true)
        );
    }

    #[test]
    fn unlisted_models_are_404() {
        let m = models();
        let e = resolve(&m, "gemini-3.1-pro").unwrap_err();
        assert_eq!(e.status, 404);
        assert!(e.message.contains("not in model.json"));
        let e = resolve(&m, "bypass-nope").unwrap_err();
        assert_eq!(e.status, 404);
    }

    #[test]
    fn listed_models_pair_every_entry_with_its_bypass_alias() {
        let ids = listed_models(&models());
        assert_eq!(
            ids,
            [
                "gemini-4-argon",
                "gemini-4-neon",
                "bypass-gemini-4-argon",
                "bypass-gemini-4-neon"
            ]
        );
    }
}
