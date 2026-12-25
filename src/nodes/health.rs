//! Node health bookkeeping and the rotation policy. Everything lives in
//! memory: the picture is rebuilt from the first probe round after a restart
//! (nodes start optimistic, 0.75, and earn their way up or down).
//!
//! Policy, in one breath: every pick rotates over the best tier (so
//! consecutive requests — and retries — leave through different nodes); the
//! tier is re-ranked on every pick from an EWMA of request outcomes, probe
//! results, latency and current load, so proven-clean nodes stick around
//! the top while noisy ones sink; nodes that keep failing are benched ("cold
//! palace") for a doubling period and come back through a passing probe.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde::Serialize;

use super::cfg::HealthConfig;

/// EWMA step for outcomes and latency.
const ALPHA: f64 = 0.25;
/// A fresh node starts optimistic, below any proven-clean node.
const START_OK: f64 = 0.75;
/// Requests a node may carry at once; a fourth request picks another node.
const MAX_IN_FLIGHT: u32 = 3;

/// What one upstream attempt said about the node that carried it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Finished normally.
    Clean,
    /// Upstream answered but complained (429 / 5xx). `strike` counts toward
    /// the bench (rate limits follow the exit IP; server errors do not).
    Degraded { strike: bool },
    /// Transport failure / timeout.
    Failed,
    /// Says nothing about the node (client-side or terminal upstream error).
    Neutral,
}

#[derive(Debug, Clone, Copy)]
struct Probe {
    at: Instant,
    ok: bool,
    ms: u64,
}

#[derive(Debug, Clone)]
struct NodeState {
    name: String,
    port: u16,
    identity: u64,
    ok: f64,
    lat_ms: f64,
    fails: u32,
    probes_failed: u32,
    bench_until: Option<Instant>,
    bench_count: u32,
    in_flight: u32,
    uses: u64,
    clean: u64,
    degraded: u64,
    failed: u64,
    probe: Option<Probe>,
}

impl NodeState {
    fn new(name: String, port: u16, identity: u64) -> Self {
        NodeState {
            name,
            port,
            identity,
            ok: START_OK,
            lat_ms: 0.0,
            fails: 0,
            probes_failed: 0,
            bench_until: None,
            bench_count: 0,
            in_flight: 0,
            uses: 0,
            clean: 0,
            degraded: 0,
            failed: 0,
            probe: None,
        }
    }

    fn benched(&self, now: Instant) -> bool {
        self.bench_until.is_some_and(|t| now < t)
    }

    fn score(&self, now: Instant, probe_horizon: Duration) -> f64 {
        let probe = match self.probe {
            Some(p) if now.duration_since(p.at) < probe_horizon => {
                if p.ok {
                    0.10
                } else {
                    -0.30
                }
            }
            _ => 0.0,
        };
        let lat = (self.lat_ms.min(4000.0) / 4000.0) * 0.30;
        self.ok + probe - lat - 0.15 * f64::from(self.in_flight)
    }

    fn state(&self, now: Instant) -> &'static str {
        if self.benched(now) {
            return "benched";
        }
        if self.uses == 0 && self.probe.is_none() {
            return "new";
        }
        if self.fails > 0 || self.probes_failed > 0 {
            return "suspect";
        }
        if self.bench_count > 0 {
            return "probation";
        }
        "ok"
    }
}

/// JSON view of one node for `GET /nodes`.
#[derive(Debug, Clone, Serialize)]
pub struct NodeStat {
    pub index: usize,
    pub name: String,
    pub port: u16,
    pub state: &'static str,
    pub score: f64,
    pub success: f64,
    pub latency_ms: u64,
    pub consecutive_failures: u32,
    pub benched_for_secs: Option<u64>,
    pub bench_count: u32,
    pub in_flight: u32,
    pub uses: u64,
    pub clean: u64,
    pub degraded: u64,
    pub failed: u64,
    pub probe: Option<ProbeStat>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ProbeStat {
    pub ok: bool,
    pub ms: u64,
    pub age_secs: u64,
}

struct Inner {
    nodes: Vec<NodeState>,
    ticks: u64,
}

pub struct Registry {
    inner: Mutex<Inner>,
    pub cfg: HealthConfig,
}

impl Registry {
    pub fn new(cfg: HealthConfig) -> Self {
        Registry {
            inner: Mutex::new(Inner {
                nodes: Vec::new(),
                ticks: 0,
            }),
            cfg,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Install a new node set. Stats carry over for nodes whose identity
    /// survived the refresh (the index/port may have moved).
    pub fn replace(&self, nodes: Vec<(String, u16, u64)>) {
        let mut g = self.lock();
        let old = std::mem::take(&mut g.nodes);
        g.nodes = nodes
            .into_iter()
            .map(
                |(name, port, identity)| match old.iter().find(|n| n.identity == identity) {
                    Some(prev) => {
                        let mut n = prev.clone();
                        n.name = name;
                        n.port = port;
                        n.in_flight = 0;
                        n
                    }
                    None => NodeState::new(name, port, identity),
                },
            )
            .collect();
        g.ticks = 0;
    }

    pub fn len(&self) -> usize {
        self.lock().nodes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn port_of(&self, index: usize) -> Option<u16> {
        self.lock().nodes.get(index).map(|n| n.port)
    }

    pub fn identity_at(&self, index: usize) -> Option<u64> {
        self.lock().nodes.get(index).map(|n| n.identity)
    }

    /// Choose the node for the next attempt, never one of `exclude` unless
    /// nothing else is available. `None` when no node can serve at all.
    pub fn pick(&self, exclude: &[usize]) -> Option<usize> {
        let mut g = self.lock();
        let now = Instant::now();
        for n in g.nodes.iter_mut() {
            if n.bench_until.is_some_and(|t| now >= t) {
                // Served the full term: back on probation with a fresh
                // strike count (bench_count stays, so the next bench is longer).
                n.bench_until = None;
                n.fails = 0;
            }
        }
        let mut ranked: Vec<(usize, f64)> = g
            .nodes
            .iter()
            .enumerate()
            .filter(|(_, n)| !n.benched(now) && n.in_flight < MAX_IN_FLIGHT)
            .map(|(i, n)| (i, n.score(now, Duration::from_secs(self.cfg.interval * 2))))
            .collect();
        if ranked.is_empty() {
            return None;
        }
        ranked.sort_by(|a, b| {
            b.1.partial_cmp(&a.1)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then(a.0.cmp(&b.0))
        });
        let tier = ranked
            .len()
            .min(self.cfg.min_healthy.max(ranked.len().div_ceil(3)));
        let start = g.ticks;
        g.ticks = g.ticks.wrapping_add(1);
        for k in 0..tier {
            let (i, _) = ranked[(start.wrapping_add(k as u64) as usize) % tier];
            if !exclude.contains(&i) {
                return Some(i);
            }
        }
        // Only excluded nodes are available (single-node pool on a retry).
        let (i, _) = ranked[start as usize % tier];
        Some(i)
    }

    /// Mark the node as carrying one more request.
    pub fn begin(&self, index: usize) {
        let mut g = self.lock();
        if let Some(n) = g.nodes.get_mut(index) {
            n.in_flight += 1;
        }
    }

    /// Release without an outcome (client hung up before anything happened).
    pub fn release(&self, index: usize) {
        let mut g = self.lock();
        if let Some(n) = g.nodes.get_mut(index) {
            n.in_flight = n.in_flight.saturating_sub(1);
        }
    }

    /// Record how one attempt went.
    pub fn report(&self, index: usize, outcome: Outcome, ttfb_ms: Option<u64>) {
        let (name, benched_secs) = {
            let mut g = self.lock();
            let now = Instant::now();
            let cfg = &self.cfg;
            let Some(n) = g.nodes.get_mut(index) else {
                return;
            };
            n.in_flight = n.in_flight.saturating_sub(1);
            n.uses += 1;
            let mut benched: Option<u64> = None;
            match outcome {
                Outcome::Clean => {
                    n.clean += 1;
                    n.fails = 0;
                    n.ok += (1.0 - n.ok) * ALPHA;
                    n.bench_count = n.bench_count.saturating_sub(1);
                }
                Outcome::Degraded { strike } => {
                    n.degraded += 1;
                    n.ok += (0.5 - n.ok) * ALPHA;
                    if strike {
                        n.fails += 1;
                    }
                }
                Outcome::Failed => {
                    n.failed += 1;
                    n.fails += 1;
                    n.ok += (0.0 - n.ok) * ALPHA;
                }
                Outcome::Neutral => {}
            }
            if let Some(ms) = ttfb_ms.filter(|_| !matches!(outcome, Outcome::Neutral)) {
                if n.lat_ms == 0.0 {
                    n.lat_ms = ms as f64;
                } else {
                    n.lat_ms += (ms as f64 - n.lat_ms) * ALPHA;
                }
            }
            if n.fails >= cfg.failures && n.bench_until.is_none() {
                benched = Some(bench(n, now, cfg));
            }
            (n.name.clone(), benched)
        };
        if let Some(secs) = benched_secs {
            tracing::warn!(
                node = %name,
                secs,
                "node benched (cold palace): consecutive failures"
            );
        }
    }

    /// Record a probe result.
    pub fn probe(&self, index: usize, ok: bool, ms: u64) {
        let (name, event) = {
            let mut g = self.lock();
            let now = Instant::now();
            let cfg = &self.cfg;
            let Some(n) = g.nodes.get_mut(index) else {
                return;
            };
            n.probe = Some(Probe { at: now, ok, ms });
            let mut event: Option<(&'static str, u64)> = None;
            if ok {
                n.probes_failed = 0;
                if n.lat_ms == 0.0 {
                    n.lat_ms = ms as f64;
                } else {
                    n.lat_ms += (ms as f64 - n.lat_ms) * ALPHA;
                }
                if n.bench_until.is_some() && n.bench_count <= 2 {
                    n.bench_until = None;
                    n.fails = 0;
                    event = Some(("released by a passing probe", 0));
                }
            } else {
                n.probes_failed += 1;
                if n.probes_failed >= cfg.probe_failures && n.bench_until.is_none() {
                    let secs = bench(n, now, cfg);
                    event = Some(("benched: failed probes", secs));
                }
            }
            (n.name.clone(), event)
        };
        if let Some((what, secs)) = event {
            tracing::info!(node = %name, secs, "node {what}");
        }
    }

    pub fn snapshot(&self) -> Vec<NodeStat> {
        let g = self.lock();
        let now = Instant::now();
        let horizon = Duration::from_secs(self.cfg.interval * 2);
        g.nodes
            .iter()
            .enumerate()
            .map(|(index, n)| NodeStat {
                index,
                name: n.name.clone(),
                port: n.port,
                state: n.state(now),
                score: (n.score(now, horizon) * 1000.0).round() / 1000.0,
                success: (n.ok * 1000.0).round() / 1000.0,
                latency_ms: n.lat_ms.round() as u64,
                consecutive_failures: n.fails,
                benched_for_secs: n
                    .bench_until
                    .filter(|t| now < *t)
                    .map(|t| (t - now).as_secs()),
                bench_count: n.bench_count,
                in_flight: n.in_flight,
                uses: n.uses,
                clean: n.clean,
                degraded: n.degraded,
                failed: n.failed,
                probe: n.probe.map(|p| ProbeStat {
                    ok: p.ok,
                    ms: p.ms,
                    age_secs: now.duration_since(p.at).as_secs(),
                }),
            })
            .collect()
    }

    /// `(usable, benched)` counts right now.
    pub fn counts(&self) -> (usize, usize) {
        let g = self.lock();
        let now = Instant::now();
        let benched = g.nodes.iter().filter(|n| n.benched(now)).count();
        (g.nodes.len() - benched, benched)
    }
}

fn bench(n: &mut NodeState, now: Instant, cfg: &HealthConfig) -> u64 {
    n.bench_count = (n.bench_count + 1).min(8);
    let mul = 1u64 << (n.bench_count - 1);
    let secs = cfg
        .cold_secs
        .saturating_mul(mul)
        .clamp(cfg.cold_secs, cfg.cold_max_secs);
    n.bench_until = Some(now + Duration::from_secs(secs));
    secs
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reg(n: usize) -> Registry {
        let r = Registry::new(HealthConfig::default());
        let nodes = (0..n)
            .map(|i| (format!("n{i}"), 32100 + i as u16, i as u64 + 1))
            .collect();
        r.replace(nodes);
        r
    }

    #[test]
    fn picks_rotate_over_the_top_tier() {
        let r = reg(6);
        let a = r.pick(&[]).unwrap();
        let b = r.pick(&[]).unwrap();
        let c = r.pick(&[]).unwrap();
        assert_ne!(a, b);
        assert_ne!(b, c);
        assert_ne!(a, c);
        // Fresh nodes are identical: the tier is the first `min_healthy` by
        // index, so rotation cycles 0,1,2.
        let d = r.pick(&[]).unwrap();
        assert_eq!((a, b, c, d), (0, 1, 2, 0));
    }

    #[test]
    fn retry_never_reuses_the_excluded_node_when_others_exist() {
        let r = reg(4);
        let first = r.pick(&[]).unwrap();
        let second = r.pick(&[first]).unwrap();
        assert_ne!(first, second);
    }

    #[test]
    fn clean_nodes_stick_to_the_top_and_noisy_ones_sink() {
        let r = reg(5);
        // Node 0 fails three times in a row -> benched.
        for _ in 0..3 {
            r.begin(0);
            r.report(0, Outcome::Failed, None);
        }
        let s = r.snapshot();
        assert_eq!(s[0].state, "benched");
        assert_eq!(s[0].bench_count, 1);
        assert_eq!(s[0].benched_for_secs, Some(300));
        // It is never picked while benched.
        for _ in 0..20 {
            assert_ne!(r.pick(&[]), Some(0));
        }
        // Node 1 proves itself clean; its success outranks fresh nodes.
        for _ in 0..6 {
            r.begin(1);
            r.report(1, Outcome::Clean, Some(200));
        }
        let s = r.snapshot();
        assert!(s[1].success > s[2].success);
        assert!(s[1].score > s[2].score);
        assert_eq!(s[1].state, "ok");
        // A degraded node (429) is a strike too.
        for _ in 0..3 {
            r.begin(2);
            r.report(2, Outcome::Degraded { strike: true }, None);
        }
        assert_eq!(r.snapshot()[2].state, "benched");
        // Neutral outcomes leave the score alone and reset nothing.
        let before = r.snapshot()[3].success;
        r.begin(3);
        r.report(3, Outcome::Neutral, None);
        assert_eq!(r.snapshot()[3].success, before);
    }

    #[test]
    fn bench_doubles_and_caps_then_releases_on_probe() {
        let r = reg(2);
        for round in 0..3 {
            // Fail it three times; between rounds a passing probe lets it out
            // only while bench_count <= 2.
            for _ in 0..3 {
                r.begin(0);
                r.report(0, Outcome::Failed, None);
            }
            let s = &r.snapshot()[0];
            assert_eq!(s.bench_count, round as u32 + 1);
            let expected = [300u64, 600, 1200][round as usize];
            assert_eq!(s.benched_for_secs, Some(expected));
            r.probe(0, true, 100);
            if round < 2 {
                assert_ne!(r.snapshot()[0].state, "benched");
            } else {
                // Third offence serves the full term even if probes pass.
                assert_eq!(r.snapshot()[0].state, "benched");
            }
        }
        assert_eq!(r.counts(), (1, 1));
    }

    #[test]
    fn failed_probes_bench_a_node() {
        let r = reg(3);
        r.probe(1, false, 0);
        assert_eq!(r.snapshot()[1].state, "suspect");
        r.probe(1, false, 0);
        assert_eq!(r.snapshot()[1].state, "benched");
        assert_eq!(r.snapshot()[1].probe.as_ref().unwrap().ok, false);
        r.probe(1, true, 50);
        assert_eq!(r.snapshot()[1].state, "probation");
        assert_eq!(r.snapshot()[1].latency_ms, 50);
    }

    #[test]
    fn in_flight_load_spreads_and_caps() {
        let r = reg(4);
        for _ in 0..3 {
            r.pick(&[]);
            r.begin(0);
        }
        // Node 0 is saturated: picks must avoid it while others exist.
        for _ in 0..10 {
            assert_ne!(r.pick(&[]), Some(0));
        }
        assert_eq!(r.snapshot()[0].in_flight, 3);
        r.release(0);
        assert_eq!(r.snapshot()[0].in_flight, 2);
    }

    #[test]
    fn single_node_pool_still_serves_retries() {
        let r = reg(1);
        let a = r.pick(&[]).unwrap();
        let b = r.pick(&[a]).unwrap();
        assert_eq!(a, b);
        assert_eq!(r.len(), 1);
        assert_eq!(r.port_of(0), Some(32100));
        assert_eq!(r.identity_at(0), Some(1));
    }

    #[test]
    fn replace_carries_stats_over_by_identity() {
        let r = reg(3);
        for _ in 0..3 {
            r.begin(1);
            r.report(1, Outcome::Clean, Some(120));
        }
        // New set: node 1 (identity 2) moved to index 0, identity 3 dropped,
        // identity 9 is new.
        r.replace(vec![("moved".into(), 32100, 2), ("fresh".into(), 32101, 9)]);
        let s = r.snapshot();
        assert_eq!(s[0].name, "moved");
        assert_eq!(s[0].clean, 3);
        assert_eq!(s[0].port, 32100);
        assert_eq!(s[1].state, "new");
        assert_eq!(s[1].clean, 0);
    }

    #[test]
    fn report_for_unknown_index_is_ignored() {
        let r = reg(1);
        r.report(7, Outcome::Failed, None);
        r.probe(7, false, 0);
        r.begin(7);
        r.release(7);
        assert_eq!(r.counts(), (1, 0));
    }
}
