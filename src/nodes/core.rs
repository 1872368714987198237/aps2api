//! The mihomo core: config generation, the embedded binary, the process.
//!
//! One `mixed` listener per node, each pinned to its proxy through the
//! listener's `proxy` field (mihomo: "special proxy" — the connection skips
//! rule matching and leaves through exactly that node). The pool then picks
//! a node per request simply by choosing the local port it dials.
//!
//! Nothing else from the subscriptions is used: the generated config has
//! no rule that needs GeoIP/GeoSite data (nothing is downloaded at start),
//! and `MATCH,REJECT` makes any stray connection fail loudly.

use std::collections::VecDeque;
use std::hash::{Hash, Hasher};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

use super::cfg::CoreConfig;
use super::subs::NodeSpec;

/// gzip-compressed mihomo, placed by CI (build.rs); empty when absent.
pub const MIHOMO_GZ: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/mihomo.bin.gz"));
const WORK_DIR: &str = ".aps2api-mihomo";
const BIN_NAME: &str = "aps2api-mihomo";
const BIN_ID: &str = ".aps2api-mihomo.id";
const READY_TIMEOUT: Duration = Duration::from_secs(20);
const TAIL_LINES: usize = 40;

pub fn embedded() -> bool {
    !MIHOMO_GZ.is_empty()
}

/// Local port of node `index`.
pub fn listener_port(base: u16, index: usize) -> u16 {
    base + index as u16
}

/// The mihomo configuration for exactly these nodes.
pub fn build_config(nodes: &[NodeSpec], core: &CoreConfig, secret: Option<&str>) -> String {
    let s = |v: &str| serde_yaml::Value::String(v.to_string());
    let n = |v: u64| serde_yaml::Value::Number(v.into());
    let mut root = serde_yaml::Mapping::new();
    root.insert(s("mode"), s("rule"));
    root.insert(s("log-level"), s("warning"));
    root.insert(s("ipv6"), serde_yaml::Value::Bool(false));
    root.insert(s("allow-lan"), serde_yaml::Value::Bool(false));
    root.insert(s("bind-address"), s("127.0.0.1"));
    if !core.controller.trim().is_empty() {
        root.insert(s("external-controller"), s(core.controller.trim()));
        if let Some(secret) = secret.filter(|x| !x.is_empty()) {
            root.insert(s("secret"), s(secret));
        }
    }
    let mut profile = serde_yaml::Mapping::new();
    profile.insert(s("store-selected"), serde_yaml::Value::Bool(false));
    profile.insert(s("store-fake-ip"), serde_yaml::Value::Bool(false));
    root.insert(s("profile"), serde_yaml::Value::Mapping(profile));

    // The proxy mappings, verbatim except for the (unique) name.
    let proxies: serde_yaml::Sequence = nodes
        .iter()
        .filter_map(|node| {
            serde_yaml::to_value(serde_json::Value::Object(node.mapping.clone())).ok()
        })
        .collect();
    // One mixed inbound per node, pinned to it (mihomo's `proxy` field).
    let listeners: serde_yaml::Sequence = nodes
        .iter()
        .enumerate()
        .map(|(i, node)| {
            let mut l = serde_yaml::Mapping::new();
            l.insert(s("name"), s(&format!("aps-in-{i}")));
            l.insert(s("type"), s("mixed"));
            l.insert(s("listen"), s("127.0.0.1"));
            l.insert(s("port"), n(listener_port(core.base_port, i) as u64));
            l.insert(s("udp"), serde_yaml::Value::Bool(false));
            l.insert(s("proxy"), s(&node.name));
            serde_yaml::Value::Mapping(l)
        })
        .collect();
    root.insert(s("proxies"), serde_yaml::Value::Sequence(proxies));
    root.insert(s("listeners"), serde_yaml::Value::Sequence(listeners));
    // No GeoIP/GeoSite rule: nothing is downloaded at startup; stray
    // connections (none exist — every listener bypasses rules) fail loudly.
    root.insert(
        s("rules"),
        serde_yaml::Value::Sequence(vec![s("MATCH,REJECT")]),
    );

    serde_yaml::to_string(&serde_yaml::Value::Mapping(root))
        .unwrap_or_else(|e| format!("# config serialization failed: {e}\n"))
}

/// A mihomo started by aps2api, recognized by argv[0] — never by the rest
/// of the command line, so a shell or editor that merely mentions the work
/// dir is never mistaken for a core. The embedded binary is unambiguous; an
/// external `mihomo` counts only when it was given our work dir.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn is_our_core(cmdline: &str) -> bool {
    let argv0 = cmdline.split(' ').next().unwrap_or("");
    let base = argv0.rsplit('/').next().unwrap_or(argv0);
    match base {
        b if b == BIN_NAME => true,
        "mihomo" | "mihomo.exe" | "clash-meta" | "clash-meta.exe" => cmdline.contains(WORK_DIR),
        _ => false,
    }
}

/// SIGKILL every aps2api-started mihomo except `keep` (and never ourselves).
/// The invariant is exactly one core per aps2api: two cores double the
/// memory and fight over the listener ports. Returns how many were killed.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub fn kill_other_cores(keep: Option<u32>) -> usize {
    let me = std::process::id();
    let mut killed = 0usize;
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return 0;
    };
    for entry in entries.flatten() {
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<u32>() else {
            continue;
        };
        if pid == me || Some(pid) == keep {
            continue;
        }
        let Ok(cmd) = std::fs::read(entry.path().join("cmdline")) else {
            continue;
        };
        let text = String::from_utf8_lossy(&cmd).replace('\0', " ");
        if is_our_core(&text) && !owned_by_another_aps2api(entry.path()) {
            // The pid was read from /proc a moment ago and matched by name.
            unsafe {
                libc::kill(pid as libc::pid_t, libc::SIGKILL);
            }
            killed += 1;
        }
    }
    killed
}

/// A core whose parent is a LIVE aps2api process (not us) belongs to
/// another instance — e.g. a second aps2api on another port. It is that
/// instance's business (and dies with it through pdeathsig); killing it
/// would only make two instances fight.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn owned_by_another_aps2api(proc_dir: &Path) -> bool {
    let Ok(status) = std::fs::read_to_string(proc_dir.join("status")) else {
        return false;
    };
    let Some(ppid) = status
        .lines()
        .find_map(|l| l.strip_prefix("PPid:").map(|v| v.trim().to_string()))
    else {
        return false;
    };
    let Ok(ppid) = ppid.parse::<u32>() else {
        return false;
    };
    if ppid == 0 || ppid == std::process::id() {
        return false;
    }
    let Ok(cmd) = std::fs::read(format!("/proc/{ppid}/cmdline")) else {
        return false; // parent gone: an orphan
    };
    let argv0 = cmd
        .split(|b| *b == 0)
        .next()
        .unwrap_or_default();
    std::str::from_utf8(argv0)
        .map(|s| {
            s.rsplit('/')
                .next()
                .unwrap_or(s)
                .eq_ignore_ascii_case("aps2api")
        })
        .unwrap_or(false)
}

/// Cores left behind by an earlier aps2api that could not run its shutdown
/// (pre-pdeathsig builds, or a `kill -9`): they still hold the listener
/// ports and would make every restart fail.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub fn kill_stale_cores() -> usize {
    kill_other_cores(None)
}

/// Where the core executable comes from, in order: `core.binary`, a
/// `mihomo` next to the aps2api binary (user-supplied override / update),
/// the embedded one (extracted once next to the binary).
pub fn ensure_binary(dir: &Path, override_path: &str) -> Result<PathBuf, String> {
    let o = override_path.trim();
    if !o.is_empty() {
        let p = PathBuf::from(o);
        if p.is_file() {
            return Ok(p);
        }
        return Err(format!("core.binary {} does not exist", p.display()));
    }
    let external = dir.join("mihomo");
    if external.is_file() {
        tracing::info!(path = %external.display(), "using the external mihomo core");
        return Ok(external);
    }
    if MIHOMO_GZ.is_empty() {
        return Err(
            "mihomo core is not embedded in this build: put a `mihomo` executable next to \
             aps2api, or set `core.binary` in nodes.yaml"
                .to_string(),
        );
    }
    let id = format!("{:016x}\n", {
        let mut h = std::collections::hash_map::DefaultHasher::new();
        MIHOMO_GZ.hash(&mut h);
        h.finish()
    });
    let target = dir.join(BIN_NAME);
    let id_path = dir.join(BIN_ID);
    let current = std::fs::read_to_string(&id_path).unwrap_or_default();
    if target.is_file() && current == id {
        return Ok(target);
    }
    let started = Instant::now();
    let mut raw = Vec::with_capacity(MIHOMO_GZ.len() * 4);
    let mut gz = flate2::read::GzDecoder::new(MIHOMO_GZ);
    gz.read_to_end(&mut raw)
        .map_err(|e| format!("embedded mihomo is corrupt: {e}"))?;
    std::fs::write(&target, &raw).map_err(|e| format!("cannot write {}: {e}", target.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o700))
            .map_err(|e| format!("cannot chmod {}: {e}", target.display()))?;
    }
    std::fs::write(&id_path, id).map_err(|e| format!("cannot write {}: {e}", id_path.display()))?;
    tracing::info!(
        path = %target.display(),
        bytes = raw.len(),
        elapsed_ms = started.elapsed().as_millis() as u64,
        "extracted the embedded mihomo core"
    );
    Ok(target)
}

/// A running core process.
pub struct Running {
    child: Child,
    tail: Arc<Mutex<VecDeque<String>>>,
}

impl Running {
    /// Write `yaml` into the work dir, spawn the core, wait for the first
    /// listener to accept connections.
    pub async fn start(
        bin: &Path,
        dir: &Path,
        yaml: &str,
        first_port: u16,
    ) -> Result<Running, String> {
        let work = dir.join(WORK_DIR);
        std::fs::create_dir_all(&work)
            .map_err(|e| format!("cannot create {}: {e}", work.display()))?;
        let cfg_path = work.join("config.yaml");
        std::fs::write(&cfg_path, yaml)
            .map_err(|e| format!("cannot write {}: {e}", cfg_path.display()))?;

        let t0 = Instant::now();
        let mut cmd = Command::new(bin);
        cmd.arg("-d")
            .arg(&work)
            .arg("-f")
            .arg(&cfg_path)
            .current_dir(&work)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        // Linux/Android: if aps2api dies without running its destructors
        // (SIGKILL, Android's activity manager), the core must not be left
        // behind holding the listener ports — it follows the parent.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        unsafe {
            let _ = cmd.pre_exec(|| {
                libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL);
                Ok(())
            });
        }
        let mut child = cmd
            .spawn()
            .map_err(|e| format!("cannot start mihomo ({}): {e}", bin.display()))?;
        let tail: Arc<Mutex<VecDeque<String>>> = Arc::new(Mutex::new(VecDeque::new()));
        if let Some(out) = child.stdout.take() {
            tokio::spawn(pump(out, tail.clone()));
        }
        if let Some(err) = child.stderr.take() {
            tokio::spawn(pump(err, tail.clone()));
        }

        let deadline = Instant::now() + READY_TIMEOUT;
        loop {
            if let Some(status) = child
                .try_wait()
                .map_err(|e| format!("mihomo wait failed: {e}"))?
            {
                return Err(format!(
                    "mihomo exited at startup (status {status}): {}",
                    tail_join(&tail)
                ));
            }
            let attempt = tokio::time::timeout(
                Duration::from_millis(300),
                tokio::net::TcpStream::connect(("127.0.0.1", first_port)),
            )
            .await;
            if matches!(attempt, Ok(Ok(_))) {
                break;
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "mihomo did not open its listeners within {}s: {}",
                    READY_TIMEOUT.as_secs(),
                    tail_join(&tail)
                ));
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        tracing::info!(
            pid = child.id().unwrap_or(0),
            startup_ms = t0.elapsed().as_millis() as u64,
            "mihomo core is up"
        );
        Ok(Running { child, tail })
    }

    /// `Some(status)` once the process has exited on its own.
    pub fn exited(&mut self) -> Option<std::process::ExitStatus> {
        self.child.try_wait().ok().flatten()
    }

    /// Pid of the core process.
    pub fn pid(&self) -> Option<u32> {
        self.child.id()
    }

    /// Can the first listener still be reached? (After a duplicate cleanup
    /// the core that answered readiness may have been the duplicate.)
    pub async fn listener_alive(&self, port: u16) -> bool {
        matches!(
            tokio::time::timeout(
                Duration::from_millis(500),
                tokio::net::TcpStream::connect(("127.0.0.1", port))
            )
            .await,
            Ok(Ok(_))
        )
    }

    pub fn last_lines(&self) -> String {
        tail_join(&self.tail)
    }

    /// Kill and reap.
    pub async fn stop(mut self) {
        let _ = self.child.start_kill();
        let _ = tokio::time::timeout(Duration::from_secs(5), self.child.wait()).await;
        tracing::info!("mihomo core stopped");
    }
}

async fn pump<R: tokio::io::AsyncRead + Unpin>(reader: R, tail: Arc<Mutex<VecDeque<String>>>) {
    let mut lines = BufReader::new(reader).lines();
    loop {
        match lines.next_line().await {
            Ok(Some(line)) => {
                if line.trim().is_empty() {
                    continue;
                }
                {
                    let mut t = tail.lock().unwrap_or_else(|e| e.into_inner());
                    if t.len() >= TAIL_LINES {
                        t.pop_front();
                    }
                    t.push_back(line.clone());
                }
                // Core output carries node names; keep it at debug level so
                // the default log stays free of them.
                tracing::debug!(target: "mihomo", line = %line, "mihomo");
            }
            Ok(None) => break,
            Err(_) => break,
        }
    }
}

fn tail_join(tail: &Mutex<VecDeque<String>>) -> String {
    let t = tail.lock().unwrap_or_else(|e| e.into_inner());
    let lines: Vec<String> = t
        .iter()
        .filter(|l| {
            let lower = l.to_lowercase();
            lower.contains("error")
                || lower.contains("fatal")
                || lower.contains("panic")
                || lower.contains("level=warning")
                || lower.contains("level=error")
        })
        .cloned()
        .collect();
    let picked: Vec<String> = lines.iter().rev().take(5).rev().cloned().collect();
    if picked.is_empty() {
        t.iter()
            .rev()
            .take(3)
            .rev()
            .cloned()
            .collect::<Vec<_>>()
            .join(" | ")
    } else {
        picked.join(" | ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn nodes() -> Vec<NodeSpec> {
        vec![
            NodeSpec {
                name: "A".into(),
                mapping: serde_json::from_value(json!({
                    "name": "A", "type": "ss", "server": "a.example.com", "port": 443,
                    "cipher": "aes-256-gcm", "password": "p"
                }))
                .unwrap(),
                identity: 1,
            },
            NodeSpec {
                name: "B: \"quoted\"".into(),
                mapping: serde_json::from_value(json!({
                    "name": "B: \"quoted\"", "type": "vless", "server": "b.example.com",
                    "port": 443, "uuid": "u", "tls": true
                }))
                .unwrap(),
                identity: 2,
            },
        ]
    }

    #[test]
    fn config_pins_every_listener_to_its_node() {
        let core = CoreConfig::default();
        let yaml = build_config(&nodes(), &core, Some("s3cret"));
        let doc: serde_yaml::Value = serde_yaml::from_str(&yaml).unwrap();
        assert_eq!(doc["mode"].as_str(), Some("rule"));
        assert_eq!(doc["external-controller"].as_str(), Some("127.0.0.1:39090"));
        assert_eq!(doc["secret"].as_str(), Some("s3cret"));
        assert_eq!(doc["rules"][0].as_str(), Some("MATCH,REJECT"));
        let proxies = doc["proxies"].as_sequence().unwrap();
        assert_eq!(proxies.len(), 2);
        assert_eq!(proxies[0]["server"].as_str(), Some("a.example.com"));
        assert_eq!(proxies[1]["uuid"].as_str(), Some("u"));
        let listeners = doc["listeners"].as_sequence().unwrap();
        assert_eq!(listeners.len(), 2);
        assert_eq!(listeners[0]["port"].as_u64(), Some(32100));
        assert_eq!(listeners[1]["port"].as_u64(), Some(32101));
        assert_eq!(listeners[0]["proxy"].as_str(), Some("A"));
        assert_eq!(listeners[1]["proxy"].as_str(), Some("B: \"quoted\""));
        assert_eq!(listeners[1]["listen"].as_str(), Some("127.0.0.1"));
        assert_eq!(listeners[1]["type"].as_str(), Some("mixed"));
        // No GeoIP/GeoSite rule: nothing gets downloaded at startup.
        assert!(!yaml.contains("GEOIP"));
        assert!(!yaml.contains("GEOSITE"));
    }

    #[test]
    fn controller_and_secret_are_optional() {
        let mut core = CoreConfig::default();
        core.controller = String::new();
        let yaml = build_config(&nodes(), &core, Some("x"));
        assert!(!yaml.contains("external-controller"));
        assert!(!yaml.contains("secret"));
        let yaml = build_config(&[], &CoreConfig::default(), None);
        assert!(!yaml.contains("secret:"));
        let doc: serde_yaml::Value = serde_yaml::from_str(&yaml).unwrap();
        assert!(doc["listeners"].as_sequence().unwrap().is_empty());
    }

    #[test]
    fn listener_ports_follow_the_index() {
        assert_eq!(listener_port(32100, 0), 32100);
        assert_eq!(listener_port(32100, 97), 32197);
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn our_core_is_recognized_by_work_dir_or_binary_name() {
        assert!(is_our_core(
            "/x/express2api/aps2api-mihomo -d /x/express2api/.aps2api-mihomo -f /x/express2api/.aps2api-mihomo/config.yaml"
        ));
        assert!(is_our_core(
            "/usr/bin/mihomo -d /x/express2api/.aps2api-mihomo -f cfg"
        ));
        assert!(!is_our_core("./aps2api"));
        assert!(!is_our_core("/usr/bin/mihomo -d /home/u/.config/clash"));
        assert!(!is_our_core("sh -c grep mihomo"));
        // A shell that merely mentions the work dir is not a core.
        assert!(!is_our_core(
            "/bin/sh -c tail -f /x/express2api/.aps2api-mihomo/config.yaml"
        ));
        assert!(!is_our_core(
            "tail -f /x/express2api/.aps2api-mihomo/config.yaml"
        ));
    }

    #[test]
    fn override_path_wins_and_is_checked() {
        let dir = std::env::temp_dir().join(format!("aps-core-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let missing = ensure_binary(&dir, "/definitely/missing/mihomo");
        assert!(missing.unwrap_err().contains("does not exist"));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
