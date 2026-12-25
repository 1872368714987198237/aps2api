//! Model routing: model.json is the alias table.
//!
//! Every listed model is exposed under three names — the bare name (normal
//! generation), `bypass-<name>` (tool-call bypass, bypass.rs) and
//! `<name>-search` (Google Search grounding, rewrite.rs). Bypass and search
//! are mutually exclusive: `bypass-<name>-search` is not a model (404).
//! Both `bypass-` and `bypass/` are accepted so the alias also works on the
//! Gemini-native path, where a `/` inside the model segment is legal.
//! Resolution order: strip the routing prefix and the search suffix, apply
//! `alias_map`, require the result to be listed (404 otherwise).

use crate::config::ModelFile;
use crate::ir::ApiError;

/// Accepted routing prefixes for the bypass variant.
pub const BYPASS_PREFIXES: [&str; 2] = ["bypass-", "bypass/"];
/// How the bypass alias is spelled in the model lists.
pub const BYPASS_LIST_PREFIX: &str = "bypass-";
/// Suffix of the Google Search (grounding) variant.
pub const SEARCH_SUFFIX: &str = "-search";

/// A requested name taken apart.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Split {
    pub name: String,
    pub bypass: bool,
    pub search: bool,
}

/// Split a requested model name into (bare name, bypass, search). A name
/// that is nothing but the prefix / suffix stays whole (it is simply not a
/// listed model).
pub fn split_model_name(requested: &str) -> Split {
    let mut name = requested.trim();
    let mut bypass = false;
    for prefix in BYPASS_PREFIXES {
        if let Some(rest) = name.strip_prefix(prefix) {
            if !rest.is_empty() {
                name = rest;
                bypass = true;
                break;
            }
        }
    }
    let search = match name.strip_suffix(SEARCH_SUFFIX) {
        Some(rest) if !rest.is_empty() => {
            name = rest;
            true
        }
        _ => false,
    };
    Split {
        name: name.to_string(),
        bypass,
        search,
    }
}

/// Resolve a requested name against model.json.
pub fn resolve(models: &ModelFile, requested: &str) -> Result<Resolved, ApiError> {
    let split = split_model_name(requested);
    if split.bypass && split.search {
        return Err(ApiError {
            status: 404,
            message: format!(
                "model {requested:?} is not in model.json: bypass and search are mutually exclusive \
                 (use bypass-{name} or {name}-search)",
                name = split.name
            ),
        });
    }
    let name = models
        .alias_map
        .get(&split.name)
        .cloned()
        .unwrap_or(split.name);
    if models.models.iter().any(|m| m == &name) {
        Ok(Resolved {
            name,
            bypass: split.bypass,
            search: split.search,
        })
    } else {
        Err(ApiError {
            status: 404,
            message: format!("model {requested:?} is not in model.json"),
        })
    }
}

/// What `resolve` decided.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved {
    pub name: String,
    pub bypass: bool,
    pub search: bool,
}

/// Every exposed model id: bare names, then the bypass aliases, then the
/// search aliases.
pub fn listed_models(models: &ModelFile) -> Vec<String> {
    let mut out = Vec::with_capacity(models.models.len() * 3);
    out.extend(models.models.iter().cloned());
    out.extend(
        models
            .models
            .iter()
            .map(|m| format!("{BYPASS_LIST_PREFIX}{m}")),
    );
    out.extend(
        models
            .models
            .iter()
            .map(|m| format!("{m}{SEARCH_SUFFIX}")),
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
    fn bare_names_do_not_bypass_or_search() {
        assert_eq!(
            split_model_name("gemini-4-argon"),
            Split {
                name: "gemini-4-argon".into(),
                bypass: false,
                search: false
            }
        );
        assert_eq!(split_model_name("  gemini-4-neon ").name, "gemini-4-neon");
    }

    #[test]
    fn both_prefix_spellings_flag_bypass() {
        let s = split_model_name("bypass-gemini-4-argon");
        assert!(s.bypass && !s.search);
        assert_eq!(s.name, "gemini-4-argon");
        assert_eq!(split_model_name("bypass/gemini-4-argon").name, "gemini-4-argon");
        assert!(split_model_name("bypass/gemini-4-argon").bypass);
        // A prefix alone is not an alias.
        assert_eq!(split_model_name("bypass-").name, "bypass-");
        // Unknown prefixes stay part of the name.
        assert_eq!(
            split_model_name("fake-streaming/express/x").name,
            "fake-streaming/express/x"
        );
    }

    #[test]
    fn search_suffix_is_stripped() {
        let s = split_model_name("gemini-4-argon-search");
        assert!(s.search && !s.bypass);
        assert_eq!(s.name, "gemini-4-argon");
        // A suffix alone is not an alias; an inner "-search" is part of the name.
        assert_eq!(split_model_name("-search").name, "-search");
        assert!(!split_model_name("-search").search);
        assert_eq!(split_model_name("my-search-model").name, "my-search-model");
        // Both present: flags stay set so `resolve` can reject the pair.
        let s = split_model_name("bypass-gemini-4-argon-search");
        assert!(s.bypass && s.search);
        assert_eq!(s.name, "gemini-4-argon");
    }

    #[test]
    fn resolve_strips_prefix_then_applies_alias_map() {
        let m = models();
        assert_eq!(
            resolve(&m, "gemini-4-argon").unwrap(),
            Resolved {
                name: "gemini-4-argon".into(),
                bypass: false,
                search: false
            }
        );
        assert_eq!(
            resolve(&m, "bypass-gemini-4-neon").unwrap(),
            Resolved {
                name: "gemini-4-neon".into(),
                bypass: true,
                search: false
            }
        );
        assert_eq!(resolve(&m, "gpt-4o").unwrap().name, "gemini-4-argon");
        assert!(resolve(&m, "bypass/gpt-4o").unwrap().bypass);
        assert_eq!(resolve(&m, "gpt-4o-search").unwrap().name, "gemini-4-argon");
    }

    #[test]
    fn search_resolves_and_is_exclusive_with_bypass() {
        let m = models();
        assert_eq!(
            resolve(&m, "gemini-4-argon-search").unwrap(),
            Resolved {
                name: "gemini-4-argon".into(),
                bypass: false,
                search: true
            }
        );
        let e = resolve(&m, "bypass-gemini-4-argon-search").unwrap_err();
        assert_eq!(e.status, 404);
        assert!(e.message.contains("mutually exclusive"), "{e}");
        let e = resolve(&m, "bypass/gpt-4o-search").unwrap_err();
        assert_eq!(e.status, 404);
    }

    #[test]
    fn unlisted_models_are_404() {
        let m = models();
        let e = resolve(&m, "gemini-3.1-pro").unwrap_err();
        assert_eq!(e.status, 404);
        assert!(e.message.contains("not in model.json"));
        let e = resolve(&m, "bypass-nope").unwrap_err();
        assert_eq!(e.status, 404);
        let e = resolve(&m, "nope-search").unwrap_err();
        assert_eq!(e.status, 404);
    }

    #[test]
    fn listed_models_expose_all_three_forms() {
        let ids = listed_models(&models());
        assert_eq!(
            ids,
            [
                "gemini-4-argon",
                "gemini-4-neon",
                "bypass-gemini-4-argon",
                "bypass-gemini-4-neon",
                "gemini-4-argon-search",
                "gemini-4-neon-search",
            ]
        );
    }
}
