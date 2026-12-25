//! Subscription loading: fetch Clash-format YAML from every source, keep the
//! `proxies:` entries, drop pseudo-nodes and duplicates, give every node a
//! stable identity (for refresh comparison) and a unique name (mihomo keys
//! proxies by name).

use std::collections::HashSet;
use std::hash::{Hash, Hasher};
use std::time::Duration;

use serde_json::{Map, Value};

use super::cfg::{host_of, FilterConfig, NodesConfig, Source};

/// Clash-family UA: panels that pick the format by User-Agent answer with
/// Clash YAML (v2board & friends), which is what mihomo consumes directly.
pub const DEFAULT_USER_AGENT: &str = "clash.meta/1.19.36";
const FETCH_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_BODY: usize = 8 * 1024 * 1024;

/// Proxy types mihomo speaks and that make sense as an egress.
const SUPPORTED_TYPES: &[&str] = &[
    "ss",
    "ssr",
    "vmess",
    "vless",
    "trojan",
    "hysteria",
    "hysteria2",
    "tuic",
    "anytls",
    "http",
    "socks5",
    "wireguard",
    "ssh",
    "snell",
    "mieru",
];

#[derive(Debug, Clone)]
pub struct NodeSpec {
    pub name: String,
    /// The proxy mapping as mihomo expects it (`name` already unique).
    pub mapping: Map<String, Value>,
    /// Hash of the mapping without `name`: survives renames, changes when
    /// server/port/credentials change.
    pub identity: u64,
    pub source: usize,
}

/// Result of one full load over all sources.
#[derive(Debug, Default, Clone)]
pub struct Loaded {
    pub nodes: Vec<NodeSpec>,
    pub sources_ok: usize,
    pub sources_failed: usize,
    pub dropped: usize,
}

impl Loaded {
    /// Order-independent identity set: two loads with the same fingerprint
    /// describe the same node set (no core restart needed).
    pub fn fingerprint(&self) -> Vec<u64> {
        let mut ids: Vec<u64> = self.nodes.iter().map(|n| n.identity).collect();
        ids.sort_unstable();
        ids
    }
}

/// Fetch every source and merge the nodes (first source wins on duplicates).
pub async fn load_all(cfg: &NodesConfig) -> Loaded {
    let mut loaded = Loaded::default();
    let mut names = HashSet::new();
    let mut ids = HashSet::new();
    for (i, src) in cfg.subscriptions.iter().enumerate() {
        match fetch(src).await {
            Ok(text) => {
                let (kept, dropped) = parse_proxies(
                    &text,
                    &cfg.filter,
                    i,
                    &mut names,
                    &mut ids,
                    &mut loaded.nodes,
                );
                loaded.dropped += dropped;
                tracing::info!(
                    source = %host_of(&src.url),
                    kept,
                    dropped,
                    "subscription loaded"
                );
                loaded.sources_ok += 1;
            }
            Err(e) => {
                tracing::warn!(
                    source = %host_of(&src.url),
                    error = %e,
                    "subscription fetch failed (previously loaded nodes stay in service)"
                );
                loaded.sources_failed += 1;
            }
        }
    }
    loaded
}

/// GET one subscription. The URL itself never appears in errors (it carries
/// the account token) — only the host does.
async fn fetch(src: &Source) -> Result<String, String> {
    let builder = if src.skip_cert_verify {
        crate::httpx::insecure_client_builder()
    } else {
        crate::httpx::base_client_builder()
    }
    .map_err(|e| format!("tls setup: {e}"))?;
    let client = builder
        .timeout(FETCH_TIMEOUT)
        .build()
        .map_err(|e| format!("client: {e}"))?;
    let ua = src
        .user_agent
        .as_deref()
        .map(str::trim)
        .filter(|u| !u.is_empty())
        .unwrap_or(DEFAULT_USER_AGENT);
    let resp = client
        .get(&src.url)
        .header(reqwest::header::USER_AGENT, ua)
        .header(
            reqwest::header::ACCEPT,
            "text/yaml, application/yaml, text/plain, */*",
        )
        .send()
        .await
        .map_err(|e| format!("request: {}", super::redact_urls(&e.to_string())))?;
    let status = resp.status();
    if !status.is_success() {
        return Err(format!("http {}", status.as_u16()));
    }
    if let Some(len) = resp.content_length() {
        if len as usize > MAX_BODY {
            return Err(format!("body too large ({len} bytes)"));
        }
    }
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| format!("read: {}", super::redact_urls(&e.to_string())))?;
    if bytes.len() > MAX_BODY {
        return Err(format!("body too large ({} bytes)", bytes.len()));
    }
    String::from_utf8(bytes.to_vec()).map_err(|_| "body is not UTF-8".to_string())
}

/// Parse a Clash YAML document; append the accepted proxies to `out`.
/// Returns `(kept, dropped)`. A malformed document logs a warning and
/// yields `(0, 0)` — one bad source never takes the pool down.
pub fn parse_proxies(
    text: &str,
    filter: &FilterConfig,
    source: usize,
    names: &mut HashSet<String>,
    ids: &mut HashSet<u64>,
    out: &mut Vec<NodeSpec>,
) -> (usize, usize) {
    let yaml: serde_yaml::Value = match serde_yaml::from_str(text) {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(error = %e, "subscription is not valid YAML");
            return (0, 0);
        }
    };
    let doc = match serde_json::to_value(&yaml) {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(error = %e, "subscription YAML cannot be converted");
            return (0, 0);
        }
    };
    let proxies = match doc.get("proxies") {
        Some(Value::Array(list)) => list,
        _ => {
            tracing::warn!("subscription has no `proxies` list (wrong format?)");
            return (0, 0);
        }
    };

    let mut kept = 0usize;
    let mut dropped = 0usize;
    for p in proxies {
        let Some(obj) = p.as_object() else {
            dropped += 1;
            continue;
        };
        let name = obj
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        let kind = obj
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_lowercase();
        let server = obj.get("server").and_then(Value::as_str).unwrap_or("");
        let port = obj.get("port").and_then(Value::as_u64).unwrap_or(0);
        let reject = name.is_empty()
            || !SUPPORTED_TYPES.contains(&kind.as_str())
            || port == 0
            || port > 65535
            || is_placeholder_server(server, &filter.exclude_servers)
            || !name_allowed(name, filter);
        if reject {
            dropped += 1;
            continue;
        }
        let mut mapping = obj.clone();
        let final_name = unique_name(name, names);
        mapping.insert("name".into(), Value::String(final_name.clone()));
        let identity = identity_of(&mapping);
        if !ids.insert(identity) {
            dropped += 1;
            continue;
        }
        out.push(NodeSpec {
            name: final_name,
            mapping,
            identity,
            source,
        });
        kept += 1;
    }
    (kept, dropped)
}

/// Built-in placeholder check: loopback / unspecified / link-local addresses
/// and the well-known filler hosts airports use for info pseudo-nodes.
fn is_placeholder_server(server: &str, exclude: &[String]) -> bool {
    let s = server.trim().to_ascii_lowercase();
    if s.is_empty() {
        return true;
    }
    if let Ok(ip) = s.parse::<std::net::IpAddr>() {
        let dead = match ip {
            std::net::IpAddr::V4(v4) => {
                v4.is_loopback()
                    || v4.is_unspecified()
                    || v4.is_link_local()
                    || v4.is_private()
                    || v4.is_broadcast()
                    || v4.is_documentation()
            }
            std::net::IpAddr::V6(v6) => {
                v6.is_loopback() || v6.is_unspecified() || v6.is_unicast_link_local()
            }
        };
        if dead {
            return true;
        }
    }
    const FILLER: &[&str] = &[
        "localhost",
        "1.1.1.1",
        "1.0.0.1",
        "8.8.8.8",
        "8.8.4.4",
        "9.9.9.9",
        "example.com",
        "127.0.0.1",
        "0.0.0.0",
    ];
    FILLER.contains(&s.as_str()) || exclude.iter().any(|e| e.trim().eq_ignore_ascii_case(&s))
}

fn name_allowed(name: &str, filter: &FilterConfig) -> bool {
    let lower = name.to_lowercase();
    if filter
        .exclude_keywords
        .iter()
        .any(|k| !k.is_empty() && lower.contains(&k.to_lowercase()))
    {
        return false;
    }
    if filter.include_keywords.is_empty() {
        return true;
    }
    filter
        .include_keywords
        .iter()
        .any(|k| !k.is_empty() && lower.contains(&k.to_lowercase()))
}

/// `name`, or `name #2`, `name #3`, … when already taken (mihomo refuses
/// duplicate proxy names).
fn unique_name(name: &str, names: &mut HashSet<String>) -> String {
    if names.insert(name.to_string()) {
        return name.to_string();
    }
    (2..10_000)
        .map(|k| format!("{name} #{k}"))
        .find(|c| names.insert(c.clone()))
        .unwrap_or_else(|| format!("{name} #{}", names.len()))
}

fn identity_of(mapping: &Map<String, Value>) -> u64 {
    let mut copy = mapping.clone();
    copy.remove("name");
    let canonical = Value::Object(copy).to_string();
    let mut h = std::collections::hash_map::DefaultHasher::new();
    canonical.hash(&mut h);
    h.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn filter() -> FilterConfig {
        FilterConfig::default()
    }

    fn run(doc: &str, f: &FilterConfig) -> (Vec<NodeSpec>, usize, usize) {
        let mut names = HashSet::new();
        let mut ids = HashSet::new();
        let mut out = Vec::new();
        let (kept, dropped) = parse_proxies(doc, f, 0, &mut names, &mut ids, &mut out);
        (out, kept, dropped)
    }

    const DOC: &str = r#"
port: 7890
proxies:
  - {name: 'A 01', server: a.example.com, port: 443, type: vless, tls: true, uuid: u1}
  - {name: "剩余流量：12.5 GB", server: 1.1.1.1, port: 443, type: ss, cipher: aes-256-gcm, password: p}
  - {name: B, server: 127.0.0.1, port: 443, type: ss, cipher: aes-256-gcm, password: p}
  - {name: C, server: c.example.com, port: 0, type: trojan, password: p}
  - {name: D, server: d.example.com, port: 443, type: weird, password: p}
  - {name: A 01, server: a2.example.com, port: 443, type: vless, tls: true, uuid: u2}
  - {name: E, server: a.example.com, port: 443, type: vless, tls: true, uuid: u1}
  - name: F
    server: f.example.com
    port: 443
    type: vmess
    uuid: u3
    alterId: 0
proxy-groups:
  - {name: auto, type: select, proxies: [A 01]}
"#;

    #[test]
    fn parses_filters_and_dedupes() {
        let (out, kept, dropped) = run(DOC, &filter());
        assert_eq!((kept, dropped), (3, 5));
        let got: Vec<&str> = out.iter().map(|n| n.name.as_str()).collect();
        // E (same server + credentials as A 01 under another name) is a
        // duplicate identity and is dropped; the second "A 01" is renamed.
        assert_eq!(got, ["A 01", "A 01 #2", "F"]);
        assert_ne!(out[0].identity, out[1].identity);
        assert_eq!(out[2].mapping["port"], 443);
        assert_eq!(out[2].mapping["type"], "vmess");
        assert!(out[0].mapping.get("uuid").is_some());
    }

    #[test]
    fn exclude_and_include_keywords() {
        let mut f = filter();
        f.exclude_keywords = vec!["beta".into()];
        f.include_keywords = vec!["alpha".into()];
        let doc = "proxies:\n  - {name: alpha one, server: a.example.com, port: 1, type: ss, cipher: x, password: p}\n  - {name: beta one, server: b.example.com, port: 1, type: ss, cipher: x, password: p}\n  - {name: gamma one, server: c.example.com, port: 1, type: ss, cipher: x, password: p}\n";
        let (out, kept, dropped) = run(doc, &f);
        assert_eq!((kept, dropped), (1, 2));
        assert_eq!(out[0].name, "alpha one");
    }

    #[test]
    fn exclude_servers_list_is_honored() {
        let ex = vec!["Skip.Me".to_string()];
        assert!(is_placeholder_server("skip.me", &ex));
        assert!(is_placeholder_server(" 127.0.0.1 ", &[]));
        assert!(is_placeholder_server("::1", &[]));
        assert!(is_placeholder_server("localhost", &[]));
        assert!(!is_placeholder_server("node1.example.com", &[]));
        assert!(!is_placeholder_server("10.0.0.1", &[]));
    }

    #[test]
    fn non_yaml_or_missing_proxies_are_reported_not_fatal() {
        assert_eq!(run("not: [valid", &filter()).1, 0);
        assert_eq!(run("rules:\n  - MATCH,DIRECT\n", &filter()).1, 0);
        assert_eq!(run("proxies: {a: 1}\n", &filter()).1, 0);
        assert_eq!(run("proxies:\n  - justastring\n", &filter()).2, 1);
    }

    #[test]
    fn unique_name_chain() {
        let mut names = HashSet::new();
        assert_eq!(unique_name("x", &mut names), "x");
        assert_eq!(unique_name("x", &mut names), "x #2");
        assert_eq!(unique_name("x", &mut names), "x #3");
        assert_eq!(unique_name("y", &mut names), "y");
        assert_eq!(unique_name("x #2", &mut names), "x #2 #2");
    }

    #[test]
    fn identity_ignores_the_name_only() {
        let mut a = Map::new();
        a.insert("name".into(), Value::String("a".into()));
        a.insert("server".into(), Value::String("s".into()));
        let mut b = a.clone();
        b.insert("name".into(), Value::String("renamed".into()));
        assert_eq!(identity_of(&a), identity_of(&b));
        b.insert("port".into(), Value::from(443u16));
        assert_ne!(identity_of(&a), identity_of(&b));
    }

    #[test]
    fn fingerprint_is_order_independent() {
        let doc1 = "proxies:\n  - {name: A, server: a.example.com, port: 1, type: ss, cipher: x, password: p}\n  - {name: B, server: b.example.com, port: 1, type: ss, cipher: x, password: p}\n";
        let doc2 = "proxies:\n  - {name: B, server: b.example.com, port: 1, type: ss, cipher: x, password: p}\n  - {name: A, server: a.example.com, port: 1, type: ss, cipher: x, password: p}\n";
        let (a, _, _) = run(doc1, &filter());
        let (b, _, _) = run(doc2, &filter());
        let la = Loaded {
            nodes: a,
            ..Loaded::default()
        };
        let lb = Loaded {
            nodes: b,
            ..Loaded::default()
        };
        assert_eq!(la.fingerprint(), lb.fingerprint());
        assert_eq!(la.fingerprint().len(), 2);
    }
}
