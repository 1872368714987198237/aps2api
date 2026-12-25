//! Configuration loading and validation (spec §2).
//!
//! `config.yaml` and `model.json` are read from the directory the binary
//! lives in (Termux-friendly: no /etc, no /opt). As a development
//! convenience, when the file is not found next to the executable the
//! current working directory is consulted as a fallback (`cargo run` from
//! the repo root).

use std::collections::HashMap;
use std::path::PathBuf;

use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    /// Local auth key; clients send `Authorization: Bearer <key>` or `x-goog-api-key`.
    pub api_key: String,
    /// Listen port (must be > 1024 to stay usable on Android/Termux).
    pub port: u16,
    /// Global outbound SOCKS5 proxy, e.g. `socks5://user:pass@host:port`.
    /// Commented out / absent = direct connection (a first-class mode).
    #[serde(default)]
    pub socks5: Option<String>,
    #[serde(default)]
    pub express: ExpressConfig,
    /// Forced thinking level: minimal | low | medium | high | xhigh, empty =
    /// the model family's default.
    #[serde(default)]
    pub thinking_level: String,
    #[serde(default)]
    pub retry: RetryConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ExpressConfig {
    #[serde(default)]
    pub api_key: String,
    #[serde(default)]
    pub project_id: String,
    #[serde(default = "default_location")]
    pub location: String,
}

impl Default for ExpressConfig {
    fn default() -> Self {
        ExpressConfig {
            api_key: String::new(),
            project_id: String::new(),
            location: default_location(),
        }
    }
}

fn default_location() -> String {
    "global".to_string()
}

#[derive(Debug, Clone, Deserialize)]
pub struct RetryConfig {
    /// Retries after a failure; total attempts = max + 1 (max=0 still tries once).
    #[serde(default = "default_retry_max")]
    pub max: u32,
    /// "fixed" = wait `interval` seconds each time;
    /// "backoff" = linear growth: wait n seconds before retry n (1s, 2s, 3s, ...).
    #[serde(default = "default_retry_strategy")]
    pub strategy: String,
    #[serde(default = "default_retry_interval")]
    pub interval: u64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        RetryConfig {
            max: default_retry_max(),
            strategy: default_retry_strategy(),
            interval: default_retry_interval(),
        }
    }
}

fn default_retry_max() -> u32 {
    3
}

fn default_retry_strategy() -> String {
    "backoff".to_string()
}

fn default_retry_interval() -> u64 {
    2
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct ModelFile {
    #[serde(default)]
    pub models: Vec<String>,
    /// Optional client-name → listed-name rewrite applied before routing
    /// (router.rs).
    #[serde(default)]
    pub alias_map: HashMap<String, String>,
}

/// Legal `thinking_level` words, after `normalize_effort_word`.
const THINKING_LEVELS: [&str; 5] = ["minimal", "low", "medium", "high", "xhigh"];

impl Config {
    /// The express channel is configured iff its API key is filled in.
    pub fn express_enabled(&self) -> bool {
        !self.express.api_key.trim().is_empty()
    }

    fn validate(&mut self) -> Result<(), String> {
        if self.api_key.trim().is_empty() {
            return Err("`api_key` must not be empty".to_string());
        }
        if self.port == 0 {
            return Err("`port` must be a positive number".to_string());
        }
        if let Some(url) = &self.socks5 {
            let lower = url.to_lowercase();
            if !(lower.starts_with("socks5://") || lower.starts_with("socks5h://")) {
                return Err(format!(
                    "`socks5` must start with socks5:// or socks5h:// (got {url:?})"
                ));
            }
        }
        if !self.express_enabled() {
            return Err(
                "express channel is not configured: fill in `express.api_key` in config.yaml"
                    .to_string(),
            );
        }
        if self.express.project_id.trim().is_empty() {
            return Err("express channel is enabled but `express.project_id` is empty".to_string());
        }
        if self.express.location.trim().is_empty() {
            self.express.location = "global".to_string();
        }
        if !self.thinking_level.is_empty() {
            let level = crate::rewrite::normalize_level_word(&self.thinking_level);
            if !THINKING_LEVELS.contains(&level.as_str()) {
                return Err(
                    "`thinking_level` must be one of minimal | low | medium | high | xhigh (or empty)"
                        .to_string(),
                );
            }
            self.thinking_level = level;
        }
        match self.retry.strategy.as_str() {
            "fixed" | "backoff" => {}
            other => {
                return Err(format!(
                    "`retry.strategy` must be fixed or backoff (got {other:?})"
                ))
            }
        }
        Ok(())
    }
}

/// Directory the binary lives in (fallback: CWD) — home of config.yaml,
/// model.json, nodes.yaml and the extracted mihomo core.
pub fn data_dir() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(|p| p.to_path_buf()))
        .filter(|p| p.is_dir())
        .unwrap_or_else(|| PathBuf::from("."))
}

fn resolve_data_file(name: &str) -> Result<PathBuf, String> {
    if let Some(dir) = std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(|p| p.to_path_buf()))
    {
        let candidate = dir.join(name);
        if candidate.is_file() {
            return Ok(candidate);
        }
    }
    let candidate = PathBuf::from(name);
    if candidate.is_file() {
        return Ok(candidate);
    }
    Err(format!(
        "{name} not found: expected next to the executable or in the current working directory"
    ))
}

/// Load and validate `config.yaml`. Fatal on any problem: prints a message
/// naming the offending field and exits the process (spec §1.3).
pub fn load_config() -> Config {
    let path = resolve_data_file("config.yaml").unwrap_or_else(|e| fatal(&e));
    let raw = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| fatal(&format!("cannot read {path:?}: {e}")));
    let mut cfg: Config = serde_yaml::from_str(&raw)
        .unwrap_or_else(|e| fatal(&format!("invalid config.yaml ({path:?}): {e}")));
    cfg.validate()
        .unwrap_or_else(|e| fatal(&format!("invalid config.yaml: {e}")));
    cfg
}

/// Load `model.json` (spec §2.3). `models` must be non-empty.
pub fn load_models() -> ModelFile {
    let path = resolve_data_file("model.json").unwrap_or_else(|e| fatal(&e));
    let raw = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| fatal(&format!("cannot read {path:?}: {e}")));
    let mf: ModelFile = serde_json::from_str(&raw)
        .unwrap_or_else(|e| fatal(&format!("invalid model.json ({path:?}): {e}")));
    if mf.models.is_empty() {
        fatal("model.json: `models` must not be empty");
    }
    mf
}

fn fatal(msg: &str) -> ! {
    eprintln!("aps2api: {msg}");
    std::process::exit(1);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid() -> Config {
        Config {
            api_key: "k".into(),
            port: 8080,
            socks5: None,
            express: ExpressConfig {
                api_key: "AQ.key".into(),
                project_id: "proj".into(),
                location: "global".into(),
            },
            thinking_level: String::new(),
            retry: RetryConfig::default(),
        }
    }

    #[test]
    fn valid_config_passes_and_normalizes_xhigh() {
        let mut cfg = valid();
        cfg.thinking_level = "x-high".into();
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.thinking_level, "xhigh");
        assert!(cfg.express_enabled());
    }

    #[test]
    fn express_is_mandatory() {
        let mut cfg = valid();
        cfg.express.api_key = "  ".into();
        let e = cfg.validate().unwrap_err();
        assert!(e.contains("express.api_key"), "{e}");
        let mut cfg = valid();
        cfg.express.project_id = String::new();
        let e = cfg.validate().unwrap_err();
        assert!(e.contains("project_id"), "{e}");
    }

    #[test]
    fn thinking_level_words_are_checked() {
        let mut cfg = valid();
        cfg.thinking_level = "ultra".into();
        assert!(cfg.validate().unwrap_err().contains("thinking_level"));
        let mut cfg = valid();
        cfg.thinking_level = "xhigh".into();
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn socks5_scheme_is_enforced() {
        let mut cfg = valid();
        cfg.socks5 = Some("http://h:1".into());
        assert!(cfg.validate().unwrap_err().contains("socks5"));
        cfg.socks5 = Some("socks5h://h:1".into());
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn defaults() {
        let r = RetryConfig::default();
        assert_eq!((r.max, r.strategy.as_str(), r.interval), (3, "backoff", 2));
        let e = ExpressConfig::default();
        assert_eq!(e.location, "global");
    }
}
