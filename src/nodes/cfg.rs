//! `nodes.yaml` — the proxy-pool configuration file (subscription sources,
//! health policy, core settings). Optional: without the file (or with an
//! empty `subscriptions`) the gateway goes direct exactly as before.
//!
//! Everything the pool needs lives in this one file and in memory: there is
//! no database, no state on disk besides the generated mihomo config.

use std::fmt;
use std::path::Path;

use serde::de::{self, Deserializer, MapAccess, Visitor};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct NodesConfig {
    /// Subscription URLs. Each entry is either a bare URL string or a mapping
    /// `{url, skip_cert_verify?, user_agent?}`.
    #[serde(default)]
    pub subscriptions: Vec<Source>,
    /// Re-download the subscriptions every N seconds (0 = once at startup).
    #[serde(default = "default_refresh")]
    pub refresh: u64,
    #[serde(default)]
    pub health: HealthConfig,
    #[serde(default)]
    pub core: CoreConfig,
    #[serde(default)]
    pub filter: FilterConfig,
}

impl Default for NodesConfig {
    fn default() -> Self {
        NodesConfig {
            subscriptions: Vec::new(),
            refresh: default_refresh(),
            health: HealthConfig::default(),
            core: CoreConfig::default(),
            filter: FilterConfig::default(),
        }
    }
}

/// One subscription source.
#[derive(Debug, Clone)]
pub struct Source {
    pub url: String,
    /// Accept the server certificate even when it does not verify (expired
    /// / unknown issuer). Only for subscription hosts you trust.
    pub skip_cert_verify: bool,
    /// Override the `User-Agent` of the fetch (default: a Clash-family UA so
    /// panels answer with Clash YAML).
    pub user_agent: Option<String>,
}

impl Default for Source {
    fn default() -> Self {
        Source {
            url: String::new(),
            skip_cert_verify: false,
            user_agent: None,
        }
    }
}

impl<'de> Deserialize<'de> for Source {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Source;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a subscription URL string or a mapping with a `url` key")
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Source, E> {
                Ok(Source {
                    url: v.trim().to_string(),
                    ..Source::default()
                })
            }
            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Source, A::Error> {
                #[derive(Deserialize)]
                struct Raw {
                    url: String,
                    #[serde(default)]
                    skip_cert_verify: bool,
                    #[serde(default)]
                    user_agent: Option<String>,
                }
                let raw = Raw::deserialize(de::value::MapAccessDeserializer::new(map))?;
                Ok(Source {
                    url: raw.url.trim().to_string(),
                    skip_cert_verify: raw.skip_cert_verify,
                    user_agent: raw.user_agent,
                })
            }
        }
        d.deserialize_any(V)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct HealthConfig {
    /// Periodic probe interval in seconds.
    #[serde(default = "default_interval")]
    pub interval: u64,
    /// Per-probe timeout in seconds.
    #[serde(default = "default_timeout")]
    pub timeout: u64,
    /// Probe URL: must answer quickly; a 2xx is a pass.
    #[serde(default = "default_probe_url")]
    pub url: String,
    /// Probes run in parallel, at most this many at a time (nodes flap under
    /// bursts — 10 parallel probes made healthy nodes fail on a real device).
    #[serde(default = "default_concurrency")]
    pub concurrency: usize,
    /// First bench ("cold palace") duration in seconds; doubles on each
    /// re-entry up to `cold_max`.
    #[serde(default = "default_cold")]
    pub cold_secs: u64,
    #[serde(default = "default_cold_max")]
    pub cold_max_secs: u64,
    /// Consecutive failed requests before a node is benched.
    #[serde(default = "default_failures")]
    pub failures: u32,
    /// Consecutive failed probes before a node is benched.
    #[serde(default = "default_probe_failures")]
    pub probe_failures: u32,
    /// Always rotate at least this many candidates when they exist.
    #[serde(default = "default_min_healthy")]
    pub min_healthy: usize,
}

impl Default for HealthConfig {
    fn default() -> Self {
        HealthConfig {
            interval: default_interval(),
            timeout: default_timeout(),
            url: default_probe_url(),
            concurrency: default_concurrency(),
            cold_secs: default_cold(),
            cold_max_secs: default_cold_max(),
            failures: default_failures(),
            probe_failures: default_probe_failures(),
            min_healthy: default_min_healthy(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct CoreConfig {
    /// One local listener per node: `127.0.0.1:(base_port + index)`.
    #[serde(default = "default_base_port")]
    pub base_port: u16,
    /// mihomo external controller (`host:port`), diagnostics only; empty = off.
    #[serde(default = "default_controller")]
    pub controller: String,
    /// Path of an external core binary; empty = the embedded one (or a
    /// `mihomo` executable placed next to aps2api).
    #[serde(default)]
    pub binary: String,
}

impl Default for CoreConfig {
    fn default() -> Self {
        CoreConfig {
            base_port: default_base_port(),
            controller: default_controller(),
            binary: String::new(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct FilterConfig {
    /// Drop nodes whose name contains any of these (case-insensitive):
    /// airports insert "remaining traffic / expires on / website" pseudo-nodes.
    #[serde(default = "default_exclude_keywords")]
    pub exclude_keywords: Vec<String>,
    /// When non-empty, keep only names containing one of these.
    #[serde(default)]
    pub include_keywords: Vec<String>,
    /// Drop nodes whose `server` equals one of these (case-insensitive), on
    /// top of the built-in loopback / placeholder address check.
    #[serde(default)]
    pub exclude_servers: Vec<String>,
}

impl Default for FilterConfig {
    fn default() -> Self {
        FilterConfig {
            exclude_keywords: default_exclude_keywords(),
            include_keywords: Vec::new(),
            exclude_servers: Vec::new(),
        }
    }
}

pub fn default_refresh() -> u64 {
    3600
}
fn default_interval() -> u64 {
    600
}
fn default_timeout() -> u64 {
    8
}
fn default_probe_url() -> String {
    "https://www.gstatic.com/generate_204".to_string()
}
fn default_concurrency() -> usize {
    4
}
fn default_cold() -> u64 {
    300
}
fn default_cold_max() -> u64 {
    7200
}
fn default_failures() -> u32 {
    3
}
fn default_probe_failures() -> u32 {
    2
}
fn default_min_healthy() -> usize {
    3
}
fn default_base_port() -> u16 {
    32100
}
fn default_controller() -> String {
    "127.0.0.1:39090".to_string()
}

fn default_exclude_keywords() -> Vec<String> {
    [
        "流量",
        "重置",
        "到期",
        "过期",
        "官网",
        "网址",
        "防失联",
        "订阅",
        "剩余",
        "距离",
        "邮箱",
        "客服",
        "电报",
        "频道",
        "公告",
        "通知",
        "建议",
        "维护",
        "故障",
        "发布",
        "体验",
        "更新",
        "请联系",
        "请访问",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect()
}

/// Upper bound on listeners: keeps `base_port + index` inside u16.
pub const MAX_NODES: usize = 512;

impl NodesConfig {
    /// Parse and validate `nodes.yaml`.
    pub fn parse(text: &str) -> Result<NodesConfig, String> {
        let mut cfg: NodesConfig =
            serde_yaml::from_str(text).map_err(|e| format!("invalid nodes.yaml: {e}"))?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&mut self) -> Result<(), String> {
        for s in &self.subscriptions {
            let lower = s.url.to_lowercase();
            if !(lower.starts_with("https://") || lower.starts_with("http://")) {
                return Err(format!(
                    "subscriptions[].url must start with http:// or https:// (host {:?})",
                    host_of(&s.url)
                ));
            }
        }
        let h = &mut self.health;
        if h.interval < 30 {
            h.interval = 30;
        }
        if h.timeout == 0 {
            h.timeout = 1;
        }
        h.timeout = h.timeout.min(60);
        if h.concurrency == 0 {
            h.concurrency = 1;
        }
        h.concurrency = h.concurrency.min(16);
        if h.cold_secs == 0 {
            h.cold_secs = 30;
        }
        h.cold_max_secs = h.cold_max_secs.max(h.cold_secs);
        if h.failures == 0 {
            h.failures = 1;
        }
        if h.probe_failures == 0 {
            h.probe_failures = 1;
        }
        if h.min_healthy == 0 {
            h.min_healthy = 1;
        }
        let probe = h.url.to_lowercase();
        if !(probe.starts_with("https://") || probe.starts_with("http://")) {
            return Err("health.url must start with http:// or https://".to_string());
        }
        let base = self.core.base_port as u32;
        if base < 1024 || base + MAX_NODES as u32 > 65535 {
            return Err(format!(
                "core.base_port must be between 1024 and {}",
                65535 - MAX_NODES as u32
            ));
        }
        Ok(())
    }

    pub fn enabled(&self) -> bool {
        !self.subscriptions.is_empty()
    }
}

/// Host of a URL for log lines — never the full URL (it carries tokens).
pub fn host_of(url: &str) -> String {
    let rest = url.split_once("://").map(|(_, r)| r).unwrap_or(url);
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..end];
    // Drop userinfo (user:pass@) as well: only the host:port survives.
    authority
        .rsplit_once('@')
        .map(|(_, h)| h.to_string())
        .unwrap_or_else(|| authority.to_string())
}

/// Load `nodes.yaml` from `dir` (the binary's directory). `Ok(None)` when
/// the file does not exist — the pool is then disabled.
pub fn load(dir: &Path) -> Result<Option<NodesConfig>, String> {
    let path = dir.join("nodes.yaml");
    match std::fs::read_to_string(&path) {
        Ok(text) => {
            let cfg = NodesConfig::parse(&text)
                .map_err(|e| format!("invalid nodes.yaml ({}): {e}", path.display()))?;
            Ok(Some(cfg))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("cannot read {}: {e}", path.display())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bare_urls_and_mappings_both_parse() {
        let cfg = NodesConfig::parse(
            "subscriptions:\n  - https://a.example/sub?clash=3\n  - url: https://b.example/sub\n    skip_cert_verify: true\n",
        )
        .unwrap();
        assert_eq!(cfg.subscriptions.len(), 2);
        assert_eq!(cfg.subscriptions[0].url, "https://a.example/sub?clash=3");
        assert!(!cfg.subscriptions[0].skip_cert_verify);
        assert!(cfg.subscriptions[1].skip_cert_verify);
        assert_eq!(cfg.subscriptions[1].user_agent, None);
    }

    #[test]
    fn defaults_apply_without_sections() {
        let cfg = NodesConfig::parse("subscriptions: []\n").unwrap();
        assert!(!cfg.enabled());
        let h = cfg.health;
        assert_eq!((h.interval, h.timeout, h.concurrency), (600, 8, 4));
        assert_eq!((h.cold_secs, h.cold_max_secs), (300, 7200));
        assert_eq!((h.failures, h.probe_failures, h.min_healthy), (3, 2, 3));
        assert_eq!(cfg.core.base_port, 32100);
        assert_eq!(cfg.core.controller, "127.0.0.1:39090");
        assert_eq!(cfg.refresh, 3600);
        assert!(cfg.filter.exclude_keywords.iter().any(|k| k == "到期"));
        assert!(cfg.filter.include_keywords.is_empty());
    }

    #[test]
    fn validation_clamps_and_rejects() {
        let cfg = NodesConfig::parse(
            "subscriptions:\n  - https://a.example/x\nhealth:\n  interval: 5\n  timeout: 999\n  concurrency: 99\n  failures: 0\ncore:\n  base_port: 80\n",
        )
        .unwrap_err();
        assert!(cfg.contains("base_port"), "{cfg}");
        let cfg = NodesConfig::parse(
            "subscriptions:\n  - https://a.example/x\nhealth:\n  interval: 5\n  timeout: 999\n  concurrency: 99\n  failures: 0\n",
        )
        .unwrap();
        let h = &cfg.health;
        assert_eq!((h.interval, h.timeout, h.concurrency), (30, 60, 16));
        assert_eq!(h.failures, 1);
        assert!(NodesConfig::parse("subscriptions:\n  - ftp://x\n")
            .unwrap_err()
            .contains("http"));
        assert!(
            NodesConfig::parse("subscriptions:\n  - https://x\nhealth:\n  url: nope\n")
                .unwrap_err()
                .contains("health.url")
        );
        assert!(NodesConfig::parse("subscriptions: [").is_err());
    }

    #[test]
    fn host_of_never_returns_the_path_or_token() {
        assert_eq!(host_of("https://h.example/p?token=zzz"), "h.example");
        assert_eq!(host_of("https://u:p@h.example:8443/p"), "h.example:8443");
        assert_eq!(host_of("no-scheme.example/x"), "no-scheme.example");
        assert_eq!(host_of("https://h.example"), "h.example");
    }

    #[test]
    fn missing_file_means_disabled() {
        let dir = std::env::temp_dir().join(format!("aps-nodes-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let got = load(&dir).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(got.is_none());
    }
}
