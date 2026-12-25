//! Proxy pool: the airport nodes behind an embedded mihomo core, one local
//! listener per node, a per-request rotation policy and a health system.
//!
//! Request path: `ctx.route(exclude)` hands out a `Route` — either a node
//! (a `reqwest` client bound to that node's local proxy port) or the direct
//! connection — and the attempt reports back through `Route::report`, which
//! feeds the node's statistics. Retries call `route` again with the nodes
//! already tried, so a retry always leaves through a different node.
//!
//! Enabled only when `nodes.yaml` exists next to the binary and lists at
//! least one subscription. No database anywhere: node set + health live in
//! memory and are rebuilt from the subscriptions on start.

pub mod cfg;
pub mod core;
pub mod health;
pub mod subs;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::Mutex as AsyncMutex;

use cfg::NodesConfig;
use health::{Outcome, Registry};

/// How long a core restart waits for in-flight requests to drain before it
/// forces their hand (they fail and retry on the new set).
const RESTART_QUIET_WAIT: Duration = Duration::from_secs(120);
const MIN_BACKOFF: Duration = Duration::from_secs(5);
const MAX_BACKOFF: Duration = Duration::from_secs(60);

pub struct NodePool {
    cfg: NodesConfig,
    dir: PathBuf,
    reg: Registry,
    direct: reqwest::Client,
    secret: Option<String>,
    /// Bumps on every core start with a (possibly new) node set.
    generation: AtomicU32,
    /// Requests currently routed through a node (gates core restarts).
    active: AtomicUsize,
    ready: AtomicBool,
    /// Set by the refresher; the supervisor reloads and compares.
    refresh_pending: AtomicBool,
    /// Set by the probe loop when two whole rounds passed without a single
    /// node answering: the core is alive but deaf, the supervisor restarts it.
    hung: AtomicBool,
    core: AsyncMutex<Option<core::Running>>,
    /// `(generation, index)` → client bound to that node's listener.
    clients: Mutex<HashMap<(u32, usize), Arc<reqwest::Client>>>,
    load_info: AsyncMutex<Value>,
}

/// One upstream route: a pool node or the direct connection.
pub struct Route {
    pool: Option<Arc<NodePool>>,
    node: Option<usize>,
    http: reqwest::Client,
    reported: bool,
}

impl Route {
    fn direct(http: reqwest::Client) -> Route {
        Route {
            pool: None,
            node: None,
            http,
            reported: true,
        }
    }

    /// Node index when routed through the pool.
    pub fn node(&self) -> Option<usize> {
        self.node
    }

    pub fn client(&self) -> reqwest::Client {
        self.http.clone()
    }

    /// Short label for log lines.
    pub fn label(&self) -> String {
        match self.node {
            Some(i) => format!("node #{i}"),
            None => "direct".to_string(),
        }
    }

    /// Record how the attempt went (consumes the route).
    pub fn report(mut self, outcome: Outcome, ttfb_ms: Option<u64>) {
        if let (Some(pool), Some(i)) = (self.pool.clone(), self.node) {
            pool.reg.report(i, outcome, ttfb_ms);
            pool.active.fetch_sub(1, Ordering::SeqCst);
            self.reported = true;
        }
    }
}

impl Drop for Route {
    fn drop(&mut self) {
        if let (Some(pool), Some(i)) = (&self.pool, self.node) {
            if !self.reported {
                pool.reg.release(i);
                pool.active.fetch_sub(1, Ordering::SeqCst);
            }
        }
    }
}

impl NodePool {
    /// `cfg` = parsed nodes.yaml; `None` when the file is absent (pool off).
    pub fn new(
        cfg: Option<NodesConfig>,
        dir: PathBuf,
        direct: reqwest::Client,
        secret: Option<String>,
    ) -> Arc<NodePool> {
        let cfg = cfg.unwrap_or_default();
        Arc::new(NodePool {
            reg: Registry::new(cfg.health.clone()),
            cfg,
            dir,
            direct,
            secret,
            generation: AtomicU32::new(0),
            active: AtomicUsize::new(0),
            ready: AtomicBool::new(false),
            refresh_pending: AtomicBool::new(false),
            hung: AtomicBool::new(false),
            core: AsyncMutex::new(None),
            clients: Mutex::new(HashMap::new()),
            load_info: AsyncMutex::new(Value::Null),
        })
    }

    pub fn enabled(&self) -> bool {
        self.cfg.enabled()
    }

    pub fn ready(&self) -> bool {
        self.ready.load(Ordering::SeqCst)
    }

    fn generation(&self) -> u32 {
        self.generation.load(Ordering::SeqCst)
    }

    /// Spawn the supervisor (load → start core → restart on crash or change)
    /// and the probe loop. Returns immediately.
    pub fn start(self: &Arc<Self>) {
        if !self.enabled() {
            tracing::info!(
                "proxy pool disabled (no nodes.yaml or empty subscriptions): upstream goes direct"
            );
            return;
        }
        // Cores orphaned by an earlier run (kill -9, pre-pdeathsig builds)
        // still hold the listener ports; clear them before starting ours.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        {
            let stale = core::kill_stale_cores();
            if stale > 0 {
                tracing::warn!(stale, "killed mihomo cores left behind by an earlier run");
            }
        }
        tracing::info!(
            sources = self.cfg.subscriptions.len(),
            base_port = self.cfg.core.base_port,
            embedded_core = core::embedded(),
            "proxy pool starting"
        );
        let sup = self.clone();
        tokio::spawn(async move { sup.supervise().await });
        let prober = self.clone();
        tokio::spawn(async move { prober.probe_loop().await });
    }

    /// Route for one upstream attempt. `exclude` lists nodes already tried
    /// by this request (retries); they are skipped unless nothing else exists.
    /// Falls back to the direct connection while the pool is not ready or no
    /// node can serve.
    pub fn route(self: &Arc<Self>, exclude: &[usize]) -> Route {
        if !self.ready() {
            return Route::direct(self.direct.clone());
        }
        match self.reg.pick(exclude) {
            Some(index) => {
                let gen = self.generation();
                let port = self.reg.port_of(index).unwrap_or(self.cfg.core.base_port);
                match self.node_client(gen, index, port) {
                    Ok(http) => {
                        self.reg.begin(index);
                        self.active.fetch_add(1, Ordering::SeqCst);
                        Route {
                            pool: Some(self.clone()),
                            node: Some(index),
                            http: (*http).clone(),
                            reported: false,
                        }
                    }
                    Err(e) => {
                        tracing::error!(
                            node = index,
                            error = %e,
                            "cannot build a client for the node; going direct"
                        );
                        Route::direct(self.direct.clone())
                    }
                }
            }
            None => {
                tracing::warn!(
                    nodes = self.reg.len(),
                    "no pool node can serve this request (all benched or saturated); going direct"
                );
                Route::direct(self.direct.clone())
            }
        }
    }

    /// Client for image fetches: any node, no bookkeeping beyond the drop.
    pub fn any_client(self: &Arc<Self>) -> reqwest::Client {
        self.route(&[]).client()
    }

    fn node_client(
        &self,
        gen: u32,
        index: usize,
        port: u16,
    ) -> Result<Arc<reqwest::Client>, String> {
        let key = (gen, index);
        if let Some(c) = self
            .clients
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
        {
            return Ok(c.clone());
        }
        let built = Arc::new(crate::httpx::node_client(port)?);
        self.clients
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key, built.clone());
        Ok(built)
    }

    fn drop_old_clients(&self, keep_gen: u32) {
        self.clients
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(g, _), _| *g == keep_gen);
    }

    async fn record_load(&self, loaded: &subs::Loaded) {
        *self.load_info.lock().await = json!({
            "sources_ok": loaded.sources_ok,
            "sources_failed": loaded.sources_failed,
            "kept": loaded.nodes.len(),
            "dropped": loaded.dropped,
        });
    }

    async fn start_core(self: &Arc<Self>, loaded: &subs::Loaded) -> Result<(), String> {
        let yaml = core::build_config(&loaded.nodes, &self.cfg.core, self.secret.as_deref());
        let dir = self.dir.clone();
        let override_path = self.cfg.core.binary.clone();
        let bin = tokio::task::spawn_blocking(move || core::ensure_binary(&dir, &override_path))
            .await
            .map_err(|e| format!("core binary task: {e}"))??;
        let first = core::listener_port(self.cfg.core.base_port, 0);
        let run = core::Running::start(&bin, &self.dir, &yaml, first).await?;
        // Exactly one core per aps2api: anything else that aps2api ever
        // started dies now, and if the duplicate had been the one answering
        // the readiness probe, ours is restarted rather than left deaf.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        {
            let extra = core::kill_other_cores(run.pid());
            if extra > 0 {
                tracing::warn!(extra, "killed duplicate mihomo cores; exactly one is kept");
                if !run.listener_alive(first).await {
                    run.stop().await;
                    return Err("the core lost its listeners after the duplicate cleanup".into());
                }
            }
        }
        let nodes = loaded
            .nodes
            .iter()
            .enumerate()
            .map(|(i, n)| {
                (
                    n.name.clone(),
                    core::listener_port(self.cfg.core.base_port, i),
                    n.identity,
                )
            })
            .collect();
        self.reg.replace(nodes);
        let gen = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        self.drop_old_clients(gen);
        *self.core.lock().await = Some(run);
        self.ready.store(true, Ordering::SeqCst);
        let (usable, benched) = self.reg.counts();
        tracing::info!(
            nodes = loaded.nodes.len(),
            usable,
            benched,
            generation = gen,
            "proxy pool ready: upstream requests now rotate over the nodes"
        );
        Ok(())
    }

    /// Load → start → watch. Reloads when the refresher asks, restarts the
    /// core when the node set changed (waiting for idle first) or after a
    /// crash, retries with backoff while the core cannot start.
    async fn supervise(self: Arc<Self>) {
        let mut current: Option<subs::Loaded> = None;
        let mut fingerprint: Vec<u64> = Vec::new();
        let mut backoff = MIN_BACKOFF;
        let mut quiet_since: Option<Instant> = None;
        // Every ~30s the single-core invariant is re-checked (defense in
        // depth; a duplicate means double memory and port fights).
        let mut ticks: u32 = 0;
        loop {
            ticks = ticks.wrapping_add(1);
            if ticks % 15 == 0 {
                #[cfg(any(target_os = "linux", target_os = "android"))]
                {
                    let keep = self.core.lock().await.as_ref().and_then(core::Running::pid);
                    let extra = core::kill_other_cores(keep);
                    if extra > 0 {
                        tracing::warn!(extra, "killed a duplicate mihomo core");
                    }
                }
            }
            if current.is_none() {
                let loaded = subs::load_all(&self.cfg).await;
                self.record_load(&loaded).await;
                if loaded.nodes.is_empty() {
                    tracing::error!(
                        failed_sources = loaded.sources_failed,
                        "no usable nodes from the subscriptions; retrying in 60s (upstream stays direct)"
                    );
                    tokio::time::sleep(MAX_BACKOFF).await;
                    continue;
                }
                fingerprint = loaded.fingerprint();
                current = Some(loaded);
            }

            // `restart` = the node set changed and the core must be replaced.
            let mut restart = false;
            let mut start_now = false;
            {
                let mut guard = self.core.lock().await;
                let mut crashed: Option<std::process::ExitStatus> = None;
                let mut core_log = String::new();
                if let Some(run) = guard.as_mut() {
                    if let Some(status) = run.exited() {
                        core_log = run.last_lines();
                        crashed = Some(status);
                    }
                }
                if let Some(status) = crashed {
                    tracing::error!(
                        status = %status,
                        core_log = %core_log,
                        "mihomo core exited; restarting"
                    );
                    *guard = None;
                    self.ready.store(false, Ordering::SeqCst);
                    quiet_since = None;
                }
                // Alive but deaf: every node failed two rounds in a row.
                if guard.is_some() && self.hung.swap(false, Ordering::SeqCst) {
                    tracing::error!("mihomo core answers no probe at all; restarting it");
                    if let Some(run) = guard.take() {
                        run.stop().await;
                    }
                    self.ready.store(false, Ordering::SeqCst);
                    quiet_since = None;
                }
                if guard.is_some() && self.refresh_pending.swap(false, Ordering::SeqCst) {
                    let fresh = subs::load_all(&self.cfg).await;
                    self.record_load(&fresh).await;
                    match (!fresh.nodes.is_empty(), fresh.fingerprint() != fingerprint) {
                        (true, true) => {
                            tracing::info!(
                                nodes = fresh.nodes.len(),
                                "subscriptions changed; restarting the core once requests drain"
                            );
                            fingerprint = fresh.fingerprint();
                            current = Some(fresh);
                            restart = true;
                        }
                        (true, false) => {
                            tracing::info!(
                                nodes = fresh.nodes.len(),
                                "subscriptions refreshed: node set unchanged"
                            );
                        }
                        (false, _) => {
                            tracing::warn!("subscriptions refreshed but yielded no nodes; keeping the current set");
                        }
                    }
                }
                if restart {
                    let since = *quiet_since.get_or_insert_with(Instant::now);
                    let busy = self.active.load(Ordering::SeqCst) > 0
                        && since.elapsed() < RESTART_QUIET_WAIT;
                    if !busy {
                        if let Some(run) = guard.take() {
                            run.stop().await;
                        }
                        self.ready.store(false, Ordering::SeqCst);
                        quiet_since = None;
                        restart = false;
                    }
                    // Still busy: re-check on the next pass (2s).
                }
                if !restart && guard.is_none() {
                    start_now = true;
                }
            }
            if start_now {
                let loaded = current
                    .clone()
                    .expect("a node set is loaded before starting");
                match self.start_core(&loaded).await {
                    Ok(()) => backoff = MIN_BACKOFF,
                    Err(e) => {
                        tracing::error!(
                            error = %e,
                            "cannot start the mihomo core; upstream stays direct until it is up"
                        );
                        self.ready.store(false, Ordering::SeqCst);
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(MAX_BACKOFF);
                        continue;
                    }
                }
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }

    async fn probe_loop(self: Arc<Self>) {
        let interval = Duration::from_secs(self.cfg.health.interval);
        let refresh = Duration::from_secs(self.cfg.refresh);
        // Two quick rounds right after a (re)start so dead nodes — DNS
        // failures, decommissioned lines — are benched within a minute
        // instead of after `interval` (bench needs `probe_failures` misses).
        let quick = Duration::from_secs(30);
        let mut next_due: Option<(u32, Instant)> = None;
        let mut rounds = 0u32;
        let mut zero_rounds: u32 = 0;
        let mut last_refresh = Instant::now();
        loop {
            if self.cfg.refresh > 0 && last_refresh.elapsed() >= refresh {
                last_refresh = Instant::now();
                self.refresh_pending.store(true, Ordering::SeqCst);
            }
            let gen = self.generation();
            let due = match next_due {
                None => true,
                Some((g, at)) => g != gen || Instant::now() >= at,
            };
            if !self.ready() {
                next_due = None;
                zero_rounds = 0;
                rounds = 0;
            } else if due && !self.reg.is_empty() {
                let (ok, failed, min_ms, p50_ms) = self.probe_round(gen).await;
                let (usable, benched) = self.reg.counts();
                tracing::info!(
                    probed = ok + failed,
                    ok,
                    failed,
                    min_ms,
                    p50_ms,
                    usable,
                    benched,
                    "node health round"
                );
                rounds += 1;
                // Two rounds with zero passes while the core runs = the core
                // itself is stuck (a dead node set fails with a few passes at
                // least through direct-ish nodes; a hung core fails all).
                if ok == 0 {
                    zero_rounds += 1;
                    if zero_rounds >= 2 {
                        self.hung.store(true, Ordering::SeqCst);
                        zero_rounds = 0;
                    }
                } else {
                    zero_rounds = 0;
                }
                let wait = if rounds < 2 { quick } else { interval };
                next_due = Some((gen, Instant::now() + wait));
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    /// Probe every node with bounded concurrency; `(ok, failed, min_ms, p50_ms)`.
    async fn probe_round(self: &Arc<Self>, gen: u32) -> (usize, usize, u64, u64) {
        let n = self.reg.len();
        let sem = Arc::new(tokio::sync::Semaphore::new(
            self.cfg.health.concurrency.max(1),
        ));
        let mut handles = Vec::with_capacity(n);
        for index in 0..n {
            let permit = sem.clone().acquire_owned().await;
            let Ok(permit) = permit else { break };
            let pool = self.clone();
            handles.push(tokio::spawn(async move {
                let _permit = permit;
                let t0 = Instant::now();
                let ok = match pool
                    .reg
                    .port_of(index)
                    .ok_or_else(|| String::from("no port"))
                    .and_then(|port| pool.node_client(gen, index, port))
                {
                    Ok(c) => {
                        let get = c.get(&pool.cfg.health.url).send();
                        match tokio::time::timeout(
                            Duration::from_secs(pool.cfg.health.timeout),
                            get,
                        )
                        .await
                        {
                            Ok(Ok(r)) => r.status().is_success(),
                            _ => false,
                        }
                    }
                    Err(_) => false,
                };
                pool.reg.probe(index, ok, t0.elapsed().as_millis() as u64);
            }));
        }
        for h in handles {
            let _ = h.await;
        }
        let stats = self.reg.snapshot();
        let mut lat: Vec<u64> = stats
            .iter()
            .filter_map(|s| s.probe.as_ref().filter(|p| p.ok).map(|p| p.ms))
            .collect();
        lat.sort_unstable();
        let ok = lat.len();
        (
            ok,
            n - ok,
            lat.first().copied().unwrap_or(0),
            lat.get(lat.len() / 2).copied().unwrap_or(0),
        )
    }

    /// JSON view for `GET /nodes`.
    pub async fn stats(&self) -> Value {
        let (usable, benched) = self.reg.counts();
        let nodes: Vec<Value> = self
            .reg
            .snapshot()
            .iter()
            .map(|s| {
                let probe = s
                    .probe
                    .as_ref()
                    .map(|p| json!({ "ok": p.ok, "ms": p.ms, "age_secs": p.age_secs }));
                json!({
                    "index": s.index,
                    "name": s.name,
                    "port": s.port,
                    "state": s.state,
                    "score": s.score,
                    "success": s.success,
                    "latency_ms": s.latency_ms,
                    "consecutive_failures": s.consecutive_failures,
                    "benched_for_secs": s.benched_for_secs,
                    "bench_count": s.bench_count,
                    "in_flight": s.in_flight,
                    "uses": s.uses,
                    "clean": s.clean,
                    "degraded": s.degraded,
                    "failed": s.failed,
                    "probe": probe,
                })
            })
            .collect();
        json!({
            "enabled": self.enabled(),
            "ready": self.ready(),
            "generation": self.generation(),
            "core": {
                "embedded": core::embedded(),
                "binary": self.cfg.core.binary.clone(),
                "controller": self.cfg.core.controller.clone(),
            },
            "policy": {
                "health_interval": self.cfg.health.interval,
                "probe_url": self.cfg.health.url.clone(),
                "failures_before_bench": self.cfg.health.failures,
                "probe_failures_before_bench": self.cfg.health.probe_failures,
                "cold_secs": self.cfg.health.cold_secs,
                "cold_max_secs": self.cfg.health.cold_max_secs,
                "min_healthy": self.cfg.health.min_healthy,
                "refresh": self.cfg.refresh,
            },
            "sources": self.cfg.subscriptions.len(),
            "load": self.load_info.lock().await.clone(),
            "nodes": nodes.len(),
            "usable": usable,
            "benched": benched,
            "in_flight": self.active.load(Ordering::SeqCst),
            "node_list": nodes,
        })
    }
}

/// Replace every `http(s)://…` in `msg` with `<url>`: subscription URLs
/// carry the account token and must never reach the log.
pub fn redact_urls(msg: &str) -> String {
    let mut out = String::with_capacity(msg.len());
    let mut rest = msg;
    while let Some(pos) = rest.find("http://").or_else(|| rest.find("https://")) {
        let https = rest[pos..].starts_with("https://");
        out.push_str(&rest[..pos]);
        out.push_str("<url>");
        let tail = &rest[pos + if https { 8 } else { 7 }..];
        let end = tail
            .find(|c: char| {
                c.is_whitespace() || matches!(c, ')' | '"' | '\'' | '>' | '}' | ']' | ',')
            })
            .unwrap_or(tail.len());
        rest = &tail[end..];
    }
    out.push_str(rest);
    out
}

/// Stop the core (shutdown path).
pub async fn shutdown(pool: &Arc<NodePool>) {
    if let Some(run) = pool.core.lock().await.take() {
        run.stop().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_urls_hides_subscription_tokens() {
        assert_eq!(
            redact_urls("error sending request for url (https://h.example/sub?token=SECRET)"),
            "error sending request for url (<url>)"
        );
        assert_eq!(
            redact_urls("see http://a.b/c and https://x.y?z=1, then stop"),
            "see <url> and <url>, then stop"
        );
        assert_eq!(redact_urls("no urls here"), "no urls here");
        assert_eq!(redact_urls("https://only"), "<url>");
    }

    fn pool_with(cfg: Option<NodesConfig>) -> Arc<NodePool> {
        let direct = reqwest::Client::new();
        NodePool::new(cfg, PathBuf::from("."), direct, Some("k".into()))
    }

    #[test]
    fn pool_without_subscriptions_is_disabled_and_routes_direct() {
        let pool = pool_with(None);
        assert!(!pool.enabled());
        assert!(!pool.ready());
        let r = pool.route(&[]);
        assert!(r.node().is_none());
        assert_eq!(r.label(), "direct");
        // report on a direct route is a no-op.
        r.report(Outcome::Clean, Some(10));
    }

    #[test]
    fn unready_pool_falls_back_to_direct() {
        let cfg = NodesConfig::parse("subscriptions:\n  - https://a.example/sub\n").unwrap();
        let pool = pool_with(Some(cfg));
        assert!(pool.enabled());
        assert!(!pool.ready());
        let r = pool.route(&[]);
        assert!(r.node().is_none());
        assert_eq!(r.label(), "direct");
    }

    #[tokio::test]
    async fn stats_have_the_policy_shape() {
        let pool = pool_with(None);
        let s = pool.stats().await;
        assert_eq!(s["enabled"], false);
        assert_eq!(s["nodes"], 0);
        assert_eq!(s["policy"]["failures_before_bench"], 3);
        assert_eq!(s["policy"]["cold_secs"], 300);
        assert!(s["node_list"].is_array());
        shutdown(&pool).await;
    }
}
