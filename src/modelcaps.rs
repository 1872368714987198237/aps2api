//! Model capability profiles (spec §3): thinking levels per model family,
//! taken from the official "Supported thinking levels by model" table.
//!
//! Only thinking-level models (Gemini 3 and later) are supported; the older
//! budget (2.5) and no-thinking (pre-2.5) families are not adapted on
//! purpose. Unknown names are conservatively treated as Gemini 3.0.

#[derive(Debug, Clone)]
pub struct Profile {
    /// Legal levels ascending; only meaningful for thinking-level models.
    pub levels: Vec<&'static str>,
    /// Family default level.
    pub default_level: String,
    /// Sampling parameters (temperature / topP) are rejected by this family.
    pub sampling_deprecated: bool,
}

/// Known display suffixes stripped before family parsing (spec §3.1).
const SUFFIXES: [&str; 5] = ["-search", "-1k", "-2k", "-4k", "-512"];

/// The full clamp ladder, low → high (spec §3.3). `xhigh` exists on Gemini 4
/// Neon / Hydrogen only.
pub const LADDER: [&str; 5] = ["minimal", "low", "medium", "high", "xhigh"];

fn strip_suffixes(name: &str) -> String {
    let mut cur = name.to_string();
    loop {
        let lower = cur.to_lowercase();
        let mut stripped = false;
        for s in SUFFIXES {
            if let Some(base) = lower.strip_suffix(s) {
                cur = base.to_string();
                stripped = true;
                break;
            }
        }
        if !stripped && lower.contains("-think-") {
            // -think-{tier} suffix: drop everything from "-think-" on.
            if let Some(pos) = lower.rfind("-think-") {
                cur = lower[..pos].to_string();
                stripped = true;
            }
        }
        if !stripped {
            return cur;
        }
    }
}

/// Extract (major, minor); unknown models are conservatively 3.0 (spec §3.1).
fn family(model: &str) -> (u32, u32) {
    let cleaned = strip_suffixes(&model.to_lowercase());
    let Some(rest) = cleaned.strip_prefix("gemini-") else {
        return (3, 0);
    };
    let bytes = rest.as_bytes();
    let mut i = 0;
    let mut major = 0u32;
    let mut has_major = false;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        major = major * 10 + (bytes[i] - b'0') as u32;
        has_major = true;
        i += 1;
    }
    if !has_major {
        return (3, 0);
    }
    let mut minor = 0u32;
    if i < bytes.len() && bytes[i] == b'.' {
        i += 1;
        let mut has_minor = false;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            minor = minor * 10 + (bytes[i] - b'0') as u32;
            has_minor = true;
            i += 1;
        }
        if !has_minor {
            return (3, 0);
        }
    }
    (major, minor)
}

pub fn profile(model: &str) -> Profile {
    let lower = model.to_lowercase();
    let (major, minor) = family(model);
    let is_pro = lower.contains("pro");
    let is_flash_lite = lower.contains("flash-lite");
    let is_cyber = lower.contains("cyber");
    let takes_xhigh = lower.contains("neon") || lower.contains("hydrogen");

    let (levels, default_level, sampling_deprecated) = if major >= 4 {
        // Gemini 4: no MINIMAL anywhere; XHIGH only on Neon / Hydrogen.
        // Cyber variants default to HIGH, the rest to MEDIUM.
        let mut levels: Vec<&'static str> = vec!["low", "medium", "high"];
        if takes_xhigh {
            levels.push("xhigh");
        }
        let default_level = if is_cyber || takes_xhigh {
            "high"
        } else {
            "medium"
        };
        (levels, default_level.to_string(), true)
    } else {
        let supports_minimal = !is_pro && minor < 7;
        let mut levels: Vec<&'static str> = vec!["low", "medium", "high"];
        if supports_minimal {
            levels.insert(0, "minimal");
        }
        let default_level = if is_pro || minor == 0 {
            "high"
        } else if is_flash_lite {
            "minimal"
        } else {
            "medium"
        };
        let sampling_deprecated = (minor >= 6) || (minor == 5 && is_flash_lite);
        (levels, default_level.to_string(), sampling_deprecated)
    };
    Profile {
        levels,
        default_level,
        sampling_deprecated,
    }
}

/// Clamp a requested thinking level onto the model's legal set (spec §3.3):
/// prefer stepping DOWN the ladder (users lower levels to think less);
/// unknown words are treated as the highest level, then clamped down.
pub fn clamp_level(level: &str, levels: &[&'static str]) -> String {
    let want = level.to_lowercase();
    if levels.contains(&want.as_str()) {
        return want;
    }
    // Position on the ladder; unknown words sit above the whole ladder.
    let pos = LADDER
        .iter()
        .position(|&l| l == want)
        .unwrap_or(LADDER.len());
    let legal_pos: Vec<usize> = levels
        .iter()
        .filter_map(|l| LADDER.iter().position(|&x| x == *l))
        .collect();
    if legal_pos.is_empty() {
        return want;
    }
    // Nearest legal position strictly below `pos` (lower index = lower level);
    // if none, take the lowest legal level (nearest going up).
    match legal_pos.iter().rev().find(|&&p| p < pos) {
        Some(&p) => LADDER[p].to_string(),
        None => LADDER[legal_pos[0]].to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn level_levels(p: &Profile) -> Vec<String> {
        p.levels.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn gemini_3_1_pro() {
        let p = profile("gemini-3.1-pro");
        assert_eq!(level_levels(&p), ["low", "medium", "high"]);
        assert_eq!(p.default_level, "high");
        assert!(!p.sampling_deprecated);
    }

    #[test]
    fn gemini_3_1_pro_preview() {
        // Preview suffix must not affect family parsing.
        let p = profile("gemini-3.1-pro-preview");
        assert_eq!(p.default_level, "high");
        assert_eq!(level_levels(&p), ["low", "medium", "high"]);
    }

    #[test]
    fn gemini_3_6_flash() {
        let p = profile("gemini-3.6-flash");
        assert_eq!(level_levels(&p), ["minimal", "low", "medium", "high"]);
        assert_eq!(p.default_level, "medium");
        assert!(p.sampling_deprecated);
    }

    #[test]
    fn gemini_3_7_and_3_8_flash_have_no_minimal() {
        for name in ["gemini-3.7-flash", "gemini-3.8-flash"] {
            let p = profile(name);
            assert_eq!(level_levels(&p), ["low", "medium", "high"], "{name}");
            assert_eq!(p.default_level, "medium", "{name}");
            assert!(p.sampling_deprecated, "{name}");
        }
    }

    #[test]
    fn gemini_3_5_flash_lite_defaults_to_minimal() {
        let p = profile("gemini-3.5-flash-lite");
        assert_eq!(p.default_level, "minimal");
        assert!(p.sampling_deprecated);
    }

    #[test]
    fn gemini_4_argon_and_carbon_have_no_xhigh() {
        for name in ["gemini-4-argon", "gemini-4-carbon"] {
            let p = profile(name);
            assert_eq!(level_levels(&p), ["low", "medium", "high"], "{name}");
            assert_eq!(p.default_level, "medium", "{name}");
            assert!(p.sampling_deprecated, "{name}");
        }
    }

    #[test]
    fn gemini_4_neon_and_hydrogen_take_xhigh() {
        for name in ["gemini-4-neon", "gemini-4-hydrogen", "gemini-4-neon-cyber"] {
            let p = profile(name);
            assert_eq!(
                level_levels(&p),
                ["low", "medium", "high", "xhigh"],
                "{name}"
            );
            assert_eq!(p.default_level, "high", "{name}");
        }
    }

    #[test]
    fn cyber_variants_default_to_high() {
        assert_eq!(profile("gemini-4-carbon-cyber").default_level, "high");
        assert_eq!(
            profile("gemini-4-argon-cyber-permissive").default_level,
            "high"
        );
    }

    #[test]
    fn unknown_model_conservative_3_0() {
        let p = profile("totally-unknown");
        assert_eq!(p.default_level, "high");
        assert_eq!(level_levels(&p), ["minimal", "low", "medium", "high"]);
    }

    #[test]
    fn suffixes_stripped_before_family_parse() {
        assert_eq!(family("gemini-3.1-pro-search"), (3, 1));
        assert_eq!(family("gemini-3.7-flash-think-high"), (3, 7));
        assert_eq!(family("GEMINI-3.6-Flash"), (3, 6));
        assert_eq!(family("gemini-4-argon"), (4, 0));
    }

    #[test]
    fn clamp_prefers_down() {
        let levels = ["low", "medium", "high"];
        assert_eq!(clamp_level("minimal", &levels), "low"); // nothing below -> up
        assert_eq!(clamp_level("low", &levels), "low");
        assert_eq!(clamp_level("medium", &levels), "medium");
        assert_eq!(clamp_level("ultra", &levels), "high"); // unknown -> highest -> stays
    }

    #[test]
    fn clamp_xhigh_onto_argon_and_neon() {
        let argon = ["low", "medium", "high"];
        assert_eq!(clamp_level("xhigh", &argon), "high");
        let neon = ["low", "medium", "high", "xhigh"];
        assert_eq!(clamp_level("xhigh", &neon), "xhigh");
        assert_eq!(clamp_level("x-high", &neon), "xhigh");
        assert_eq!(clamp_level("minimal", &neon), "low"); // no MINIMAL on Gemini 4
    }

    #[test]
    fn clamp_unknown_word_treated_as_highest_then_down() {
        let levels = ["minimal", "low", "medium", "high"];
        assert_eq!(clamp_level("med", &levels), "high");
        // 3.7-style set (no minimal): unknown words clamp down to high as well.
        let levels37 = ["low", "medium", "high"];
        assert_eq!(clamp_level("minimal", &levels37), "low");
    }
}
