//! Execution pipeline (spec §12/§13): the retry loop driving the express
//! upstream, feeding events to a port emitter.
//!
//! Red lines implemented here:
//! - once ANY content byte was emitted to the client, never retry again;
//!   SSE heartbeat comment lines do not count (§12.3);
//! - first-response budget: 30s to the first semantic event on a stream
//!   (300s on the paths whose upstream is silent until the whole answer
//!   exists), lifted forever after it arrives (§5.4);
//! - client disconnect aborts retries and upstream reads (mpsc send failure).

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde_json::Value;
use tokio::sync::mpsc;

use crate::bypass::{self, Extractor, Plan};
use crate::channels::{EvStream, ExpressClient};
use crate::config::Config;
use crate::ir::{ApiError, ErrorKind, Ev, Ir, UpstreamError};
use crate::nodes::health::Outcome;
use crate::retry;

/// What the port layer plugs into the pipeline. Streaming methods produce
/// wire bytes; the aggregation methods build the non-streaming result.
pub trait PortEmitter: Send {
    /// Stream mode: bytes for one event.
    fn on_event(&mut self, ev: &Ev) -> Vec<Bytes>;
    /// Stream mode: bytes after the upstream stream ended normally.
    fn on_stream_end(&mut self) -> Vec<Bytes>;
    /// Stream mode: bytes for a terminal error.
    fn on_error(&mut self, e: &UpstreamError) -> Vec<Bytes>;
    /// Non-stream mode: final result JSON.
    fn take_result(&mut self) -> Value;
}

pub struct Ctx {
    pub config: Arc<Config>,
    /// Credential template for the express channel; the transport is
    /// swapped per attempt through `with_http` (pool node or direct).
    pub express: Option<ExpressClient>,
    /// Proxy pool (always present; disabled/no-op without nodes.yaml).
    pub pool: Arc<crate::nodes::NodePool>,
}

/// Adapter: mpsc receiver as a `Stream` for `Body::from_stream`.
pub struct ReceiverStream(pub tokio::sync::mpsc::Receiver<Result<Bytes, std::convert::Infallible>>);

impl ReceiverStream {
    pub fn new(rx: tokio::sync::mpsc::Receiver<Result<Bytes, std::convert::Infallible>>) -> Self {
        ReceiverStream(rx)
    }
}

impl futures_util::Stream for ReceiverStream {
    type Item = Result<Bytes, std::convert::Infallible>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

impl Ctx {
    fn client(&self) -> Result<&ExpressClient, ApiError> {
        self.express.as_ref().ok_or_else(|| {
            ApiError::bad_request(
                "express channel is not configured: fill in `express.api_key` in config.yaml",
            )
        })
    }

    /// Client for remote image fetching: through a pool node when the pool
    /// is up, otherwise the direct/socks5 route. Redirects are off on every
    /// route (images.rs rechecks each hop, §9.3).
    pub fn image_client(&self) -> reqwest::Client {
        self.pool.any_client()
    }

    /// Route for one upstream attempt (pool node or direct); retries pass
    /// the nodes already tried so they leave through another one.
    pub fn route(&self, tried: &[usize]) -> crate::nodes::Route {
        self.pool.route(tried)
    }

    /// Express client bound to `route`'s transport.
    fn express_on(&self, route: &crate::nodes::Route) -> Result<ExpressClient, ApiError> {
        self.client().map(|c| c.with_http(route.client()))
    }
}

/// What an upstream failure says about the node that carried it.
fn outcome_of(e: &UpstreamError) -> crate::nodes::health::Outcome {
    use crate::nodes::health::Outcome;
    match e.kind {
        ErrorKind::Transport => Outcome::Failed,
        // Rate limits follow the exit IP: a strike against the node.
        ErrorKind::RateLimit => Outcome::Degraded { strike: true },
        // Google-side server errors say little about the node.
        ErrorKind::Server => Outcome::Degraded { strike: false },
        ErrorKind::Auth | ErrorKind::Project | ErrorKind::Invalid | ErrorKind::NotFound => {
            Outcome::Neutral
        }
    }
}
/// Seconds to wait before the next attempt. Through a pool node a 429 is
/// almost always the exit IP's problem (airport IPs are shared by many
/// users), and the next node is a different exit: retry at once instead of
/// sitting out the configured interval. Everything else keeps the configured
/// strategy.
fn attempt_delay(cfg: &Config, attempt: u32, e: Option<&UpstreamError>, via_node: bool) -> u64 {
    match e {
        Some(e) if via_node && e.kind == ErrorKind::RateLimit => 1,
        _ => retry::retry_delay(&cfg.retry, attempt),
    }
}


async fn backoff_sleep_secs(secs: u64) {
    tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
}

/// Retry visibility (owner request 2026-08-30): every retry decision must be
/// plainly visible in the log — which retry of how many, the backoff delay
/// about to run, and why. Without this a silent retry loop is impossible to
/// distinguish from a hung upstream.
fn log_retry(model: &str, retry_no: u32, max: u32, delay_secs: u64, error: &str) {
    tracing::warn!(
        model = %model,
        retry = retry_no,
        max = max,
        delay_secs = delay_secs,
        "upstream attempt failed; retrying ({error})"
    );
}

/// Terminal upstream failure about to reach the client (no retry possible or
/// budget gone). `emitted` distinguishes the never-retry-after-output red
/// line (§12.3) from an exhausted budget.
fn log_give_up(model: &str, retries_used: u32, max: u32, emitted: bool, e: &UpstreamError) {
    let why = if !e.retryable() {
        "non-retryable"
    } else if emitted {
        "content already emitted; retry forbidden"
    } else {
        "retry budget exhausted"
    };
    tracing::error!(
        model = %model,
        retries_used = retries_used,
        max = max,
        error = %e.message,
        "upstream failed ({why}); returning the error to the client"
    );
}

/// Seconds at two-decimal precision for summary fields — a raw f64 printout
/// of a Duration trails garbage digits (13.6123456789 s) that read as noise.
fn secs_f64(d: Duration) -> f64 {
    (d.as_secs_f64() * 100.0).round() / 100.0
}

/// Client-side sender of the wire bytes (the axum body's other end).
type WireTx = mpsc::Sender<Result<Bytes, std::convert::Infallible>>;

/// The client hung up: quota red line (spec §12.3, owner bug report
/// 2026-09-02). Every abandoned upstream attempt keeps generating — and keeps
/// billing — until its HTTP response is dropped, so this must be visible in
/// the log and must be followed by an immediate `return` from the pump: that
/// drops the `EvStream`, which aborts its reader task, which drops the
/// upstream response and resets the stream.
fn log_disconnect(model: &str) {
    tracing::info!(
        model = %model,
        "client disconnected; aborting the upstream request and any pending retries"
    );
}

/// Await `fut` unless the client hangs up first; `None` = client gone.
///
/// Every await inside a streaming pump goes through this. Without it the pump
/// only learned about a gone client at its next SUCCESSFUL send, so a cancel
/// during dialing, during the wait for the first token, or in any mid-stream
/// gap left the upstream generating a full response nobody would ever read —
/// the reported quota burn. `biased` checks the disconnect first so an already
/// gone client never gets one more upstream request.
async fn unless_disconnected<F>(tx: &WireTx, fut: F) -> Option<F::Output>
where
    F: std::future::Future,
{
    tokio::select! {
        biased;
        _ = tx.closed() => None,
        v = fut => Some(v),
    }
}

/// Logs the disconnect when a NON-streaming request is dropped mid-flight.
///
/// The non-streaming pumps have no client-facing channel to watch: hyper drops
/// the whole handler future when the connection dies, which cancels the
/// upstream request through the same `EvStream` drop path. That teardown is
/// correct but invisible, and spec §16.2 requires the disconnect to be
/// visible in the log — so the guard reports it from `Drop`.
struct CancelGuard {
    model: String,
    completed: bool,
}

impl CancelGuard {
    fn new(model: &str) -> Self {
        CancelGuard {
            model: model.to_string(),
            completed: false,
        }
    }

    fn disarm(&mut self) {
        self.completed = true;
    }
}

impl Drop for CancelGuard {
    fn drop(&mut self) {
        if !self.completed {
            log_disconnect(&self.model);
        }
    }
}

/// Write one emitter batch to the client; `false` = the client is gone.
async fn send_all(tx: &WireTx, chunks: Vec<Bytes>) -> bool {
    for b in chunks {
        if tx.send(Ok(b)).await.is_err() {
            return false;
        }
    }
    true
}

/// Output token count from a usageMetadata object: candidatesTokenCount
/// plus thoughtsTokenCount when present — thought text is part of the
/// streamed output, so both count toward generation speed. None when the
/// upstream reports no usable counts.
fn usage_output_tokens(usage: &Value) -> Option<u64> {
    match (
        usage.get("candidatesTokenCount").and_then(Value::as_u64),
        usage.get("thoughtsTokenCount").and_then(Value::as_u64),
    ) {
        (Some(c), Some(t)) => Some(c + t),
        (Some(c), None) => Some(c),
        (None, Some(t)) => Some(t),
        (None, None) => None,
    }
}

/// Why waiting for the next upstream event ended without one.
enum WaitFail {
    Disconnected,
    Budget,
}

/// Wait for the next upstream event. With `heartbeat` (bypass streams) a
/// `: keep-alive` comment goes out every step of silence — the upstream may
/// not produce a byte for the whole generation — and the wait gives up once
/// `budget` of total silence has passed (`None` = unbounded, mid-stream).
async fn wait_next(
    stream: &mut EvStream,
    tx: &WireTx,
    heartbeat: bool,
    budget: Option<Duration>,
) -> Result<Option<Ev>, WaitFail> {
    let step = if heartbeat {
        retry::HEARTBEAT_EVERY
    } else {
        budget.unwrap_or(retry::HEARTBEAT_EVERY)
    };
    wait_next_with_step(stream, tx, heartbeat, budget, step).await
}

async fn wait_next_with_step(
    stream: &mut EvStream,
    tx: &WireTx,
    heartbeat: bool,
    budget: Option<Duration>,
    step: Duration,
) -> Result<Option<Ev>, WaitFail> {
    let mut waited = Duration::ZERO;
    loop {
        let tick = tokio::time::timeout(step, stream.next());
        let Some(polled) = unless_disconnected(tx, tick).await else {
            return Err(WaitFail::Disconnected);
        };
        match polled {
            Ok(v) => return Ok(v),
            Err(_) => {
                waited += step;
                if budget.is_some_and(|b| waited >= b) {
                    return Err(WaitFail::Budget);
                }
                if heartbeat
                    && tx
                        .send(Ok(Bytes::from_static(retry::HEARTBEAT)))
                        .await
                        .is_err()
                {
                    return Err(WaitFail::Disconnected);
                }
            }
        }
    }
}

/// Arm the tool-call bypass on a rewritten request body: the transport tool
/// and its control instruction go into the body, and the extractor that turns
/// the tool's argument stream back into text comes back for the event loop.
fn arm_bypass(bypass: bool, body: &mut Value, model: &str, stream: bool) -> Option<Extractor> {
    if !bypass {
        return None;
    }
    let plan = Plan::new();
    plan.apply(body, stream);
    tracing::info!(model = %model, tool = %plan.tool(), stream, "tool-call bypass armed");
    Some(Extractor::new(&plan, stream))
}

/// Route one upstream event: through the bypass extractor when armed, else
/// verbatim (a function call is dropped — no tool was declared).
fn route_event(ev: Ev, bx: Option<&mut Extractor>) -> Vec<Ev> {
    match bx {
        Some(x) => bypass::adapt(ev, x),
        None => match ev {
            Ev::ToolCallDelta { name, .. } => {
                tracing::warn!(tool = %name, "dropping a function call: no tools were declared");
                Vec::new()
            }
            Ev::ToolCallPiece { .. } => Vec::new(),
            other => vec![other],
        },
    }
}

/// End of stream on the bypass path: fold the complete args into what
/// streamed (only the missing tail is handed out) and log the probe /
/// completion lines.
fn finish_bypass(x: &mut Extractor) -> String {
    x.finish()
}

/// Streaming execution: spawns the retry pump, returns the receiver the axum
/// body streams from. Each element is a wire-ready byte segment.
pub async fn run_stream(
    ctx: &Ctx,
    ir: &Ir,
    mut body: Value,
    received_at: Instant,
    mut em: Box<dyn PortEmitter>,
) -> mpsc::Receiver<Result<Bytes, std::convert::Infallible>> {
    let (tx, rx) = mpsc::channel::<Result<Bytes, std::convert::Infallible>>(64);
    let cfg = ctx.config.clone();
    // Resolve to OWNED handles: the spawned pump must not borrow ctx.
    let client_owned = ctx.client().cloned();
    let pool = ctx.pool.clone();
    let model = ir.model.clone();
    let bypass = ir.bypass;
    let mut bx = arm_bypass(bypass, &mut body, &model, ir.stream);
    let budget = if bypass {
        retry::LONG_RESPONSE_BUDGET
    } else {
        retry::FIRST_RESPONSE_BUDGET
    };
    tokio::spawn(async move {
        let client = match client_owned {
            Ok(c) => c,
            Err(e) => {
                send_all(
                    &tx,
                    em.on_error(&UpstreamError {
                        kind: ErrorKind::Invalid,
                        status: Some(400),
                        message: e.message,
                    }),
                )
                .await;
                return;
            }
        };
        let mut attempt: u32 = 0; // retries used so far
        let mut emitted = false;
        // Pool nodes already tried by this request: a retry never reuses one.
        let mut tried: Vec<usize> = Vec::new();
        // Gateway-own pre-upstream cost (owner request 2026-08-30): request
        // received → dispatched. Measured once on the first attempt — a retry
        // would fold its backoff wait in and stop meaning anything.
        let mut prep_us: Option<u64> = None;
        'outer: loop {
            // TTFB baseline: reset per attempt (a retry restarts the clock).
            let started = Instant::now();
            if prep_us.is_none() {
                prep_us = Some(started.saturating_duration_since(received_at).as_micros() as u64);
            }
            // Proxy pool route for THIS attempt (node or direct).
            let route = pool.route(&tried);
            if let Some(i) = route.node() {
                tried.push(i);
            }
            tracing::info!(
                model = %model,
                route = %route.label(),
                attempt,
                "upstream route"
            );
            let mut ttfb_ms: Option<u64> = None;
            // Stream-summary bookkeeping (owner request 2026-08-30), per
            // attempt like the clock: when the first token landed and how
            // many output tokens the usage trailer reported.
            let mut first_token_at: Option<Instant> = None;
            let mut output_tokens: Option<u64> = None;
            // Each attempt rebuilds the request inside start() (the body is
            // time-independent, §12.3).
            //
            // Guarded by the disconnect watch: a client that cancels during
            // dialing/TLS must not leave a request running upstream (quota red
            // line). Dropping the start future cancels the in-flight request.
            let attempt_client = client.with_http(route.client());
            let start_fut = attempt_client.start(body.clone(), &model, true);
            let started_stream = match unless_disconnected(&tx, start_fut).await {
                Some(v) => v,
                None => {
                    log_disconnect(&model);
                    return;
                }
            };
            let mut stream = match started_stream {
                Ok(s) => s,
                Err(e) => {
                    let via_node = route.node().is_some();
                    route.report(outcome_of(&e), None);
                    if !emitted && e.retryable() && attempt < cfg.retry.max {
                        attempt += 1;
                        let delay = attempt_delay(&cfg, attempt, Some(&e), via_node);
                        log_retry(
                            &model,
                            attempt,
                            cfg.retry.max,
                            delay,
                            &e.message,
                        );
                        if !retry::wait_with_heartbeat(
                            delay,
                            true,
                            &tx,
                        )
                        .await
                        {
                            log_disconnect(&model);
                            return; // client gone
                        }
                        continue 'outer;
                    }
                    log_give_up(&model, attempt, cfg.retry.max, emitted, &e);
                    send_all(&tx, em.on_error(&e)).await;
                    return;
                }
            };

            // First-response budget. The disconnect watch runs alongside it:
            // the whole point of the budget window is that the upstream is
            // silent, so a send failure could not detect the cancel here.
            let first = match wait_next(&mut stream, &tx, bypass, Some(budget)).await {
                Ok(v) => v,
                Err(WaitFail::Disconnected) => {
                    log_disconnect(&model);
                    return;
                }
                Err(WaitFail::Budget) => {
                    route.report(Outcome::Failed, None);
                    if !emitted && attempt < cfg.retry.max {
                        attempt += 1;
                        log_retry(
                            &model,
                            attempt,
                            cfg.retry.max,
                            retry::retry_delay(&cfg.retry, attempt),
                            "no first event within the first-response budget",
                        );
                        if !retry::wait_with_heartbeat(
                            retry::retry_delay(&cfg.retry, attempt),
                            true,
                            &tx,
                        )
                        .await
                        {
                            log_disconnect(&model);
                            return;
                        }
                        continue 'outer;
                    }
                    let e = UpstreamError {
                        kind: ErrorKind::Transport,
                        status: None,
                        message: format!(
                            "upstream did not produce any content within the first-response budget \
                             ({}s)",
                            budget.as_secs()
                        ),
                    };
                    log_give_up(&model, attempt, cfg.retry.max, false, &e);
                    send_all(&tx, em.on_error(&e)).await;
                    return;
                }
            };

            // TTFB visibility (owner request 2026-08-30): time to the FIRST
            // semantic upstream event, logged for every successful response.
            // The instant is kept for the end-of-stream summary (generation
            // window + TPS).
            if let Some(ev) = &first {
                if !matches!(ev, Ev::Error(_)) {
                    first_token_at = Some(Instant::now());
                    ttfb_ms = Some(started.elapsed().as_millis() as u64);
                    tracing::info!(
                        model = %model,
                        prep_us = prep_us.unwrap_or_default(),
                        ttfb_ms = ttfb_ms.unwrap_or_default(),
                        "upstream first response"
                    );
                }
            }

            let mut next = first;
            loop {
                let Some(ev) = next else {
                    // Upstream closed the stream normally.
                    route.report(Outcome::Clean, ttfb_ms);
                    if let Some(x) = bx.as_mut() {
                        let rest = finish_bypass(x);
                        if !rest.is_empty() {
                            emitted = true;
                            if !send_all(&tx, em.on_event(&Ev::Text(rest))).await {
                                log_disconnect(&model);
                                return;
                            }
                        }
                    }
                    // Stream summary (owner request 2026-08-30): one line per
                    // successful stream — wall clock, generation window, TPS,
                    // retries consumed. Streaming only: the non-stream path
                    // (run_nonstream) logs no summary.
                    if emitted {
                        let total_s = secs_f64(started.elapsed());
                        match first_token_at {
                            Some(ft) => {
                                let gen_dur = ft.elapsed();
                                let gen_s = secs_f64(gen_dur);
                                match output_tokens
                                    .filter(|&t| t > 0 && gen_dur.as_secs_f64() > 0.0)
                                {
                                    Some(tokens) => tracing::info!(
                                        model = %model,
                                        total_s = total_s,
                                        gen_s = gen_s,
                                        tokens,
                                        tps = (tokens as f64 / gen_dur.as_secs_f64() * 10.0)
                                            .round()
                                            / 10.0,
                                        retries = attempt,
                                        "stream complete"
                                    ),
                                    None => tracing::info!(
                                        model = %model,
                                        total_s = total_s,
                                        gen_s = gen_s,
                                        retries = attempt,
                                        "stream complete"
                                    ),
                                }
                            }
                            None => tracing::info!(
                                model = %model,
                                total_s = total_s,
                                retries = attempt,
                                "stream complete"
                            ),
                        }
                    }
                    // The stream is already complete: a failed write here means
                    // the client left with the answer in flight, which is not
                    // a cancellation (nothing upstream is left to abort).
                    send_all(&tx, em.on_stream_end()).await;
                    return;
                };
                if let Ev::Error(e) = ev {
                    let via_node = route.node().is_some();
                    route.report(outcome_of(&e), ttfb_ms);
                    if !emitted && e.retryable() && attempt < cfg.retry.max {
                        attempt += 1;
                        let delay = attempt_delay(&cfg, attempt, Some(&e), via_node);
                        log_retry(
                            &model,
                            attempt,
                            cfg.retry.max,
                            delay,
                            &e.message,
                        );
                        if !retry::wait_with_heartbeat(
                            delay,
                            true,
                            &tx,
                        )
                        .await
                        {
                            log_disconnect(&model);
                            return;
                        }
                        continue 'outer;
                    }
                    log_give_up(&model, attempt, cfg.retry.max, emitted, &e);
                    send_all(&tx, em.on_error(&e)).await;
                    return;
                }
                let events = route_event(ev, bx.as_mut());
                if !events.is_empty() {
                    emitted = true;
                    for ev in &events {
                        if let Ev::Usage(u) = ev {
                            output_tokens = usage_output_tokens(u);
                        }
                        if !send_all(&tx, em.on_event(ev)).await {
                            // Client disconnected: returning drops the
                            // EvStream, which aborts its reader task and closes
                            // the upstream response — the upstream stops
                            // generating (quota red line).
                            log_disconnect(&model);
                            return;
                        }
                    }
                }
                // Mid-stream cancel in a silent gap: no send is due, so only
                // the watch can see it. The upstream would otherwise run to
                // completion on our quota.
                match wait_next(&mut stream, &tx, bypass, None).await {
                    Ok(v) => next = v,
                    Err(_) => {
                        log_disconnect(&model);
                        return;
                    }
                }
            }
        }
    });
    rx
}

/// Non-streaming execution: aggregates events into the port result.
/// Heartbeats do not apply; retryable failures still loop. The whole body
/// has to land within the long response budget: nothing arrives before the
/// answer is complete.
///
/// Cancellation (spec §12.3): this runs INSIDE the request handler, so a
/// client hangup makes hyper drop the whole handler future — which drops the
/// in-flight `start()` future or the `EvStream`, cancelling the upstream
/// request either way. `CancelGuard` exists to make that teardown visible in
/// the log; the teardown itself is structural.
pub async fn run_nonstream(
    ctx: &Ctx,
    ir: &Ir,
    mut body: Value,
    received_at: Instant,
    mut em: Box<dyn PortEmitter>,
) -> Result<Value, UpstreamError> {
    let cfg = ctx.config.clone();
    // Credentials must exist (clear 400 instead of a dial); the transport
    // is chosen per attempt below.
    ctx.client().map_err(|e| UpstreamError {
        kind: ErrorKind::Invalid,
        status: Some(400),
        message: e.message,
    })?;
    let model = ir.model.clone();
    let mut bx = arm_bypass(ir.bypass, &mut body, &model, false);
    let mut cancel_guard = CancelGuard::new(&model);
    let mut attempt: u32 = 0;
    let mut emitted = false;
    // Pool nodes already tried by this request: a retry never reuses one.
    let mut tried: Vec<usize> = Vec::new();
    // Gateway-own pre-upstream cost: request received → dispatched, measured
    // once on the first attempt (a retry would fold its backoff wait in).
    let mut prep_us: Option<u64> = None;
    'outer: loop {
        // TTFB baseline: reset per attempt (a retry restarts the clock).
        let started = Instant::now();
        if prep_us.is_none() {
            prep_us = Some(started.saturating_duration_since(received_at).as_micros() as u64);
        }
        // Proxy pool route for THIS attempt (node or direct).
        let route = ctx.route(&tried);
        if let Some(i) = route.node() {
            tried.push(i);
        }
        tracing::info!(
            model = %model,
            route = %route.label(),
            attempt,
            "upstream route"
        );
        let client = ctx.express_on(&route).map_err(|e| UpstreamError {
            kind: ErrorKind::Invalid,
            status: Some(400),
            message: e.message,
        })?;
        let mut ttfb_ms: Option<u64> = None;
        let mut stream = match client.start(body.clone(), &model, false).await {
            Ok(s) => s,
            Err(e) => {
                let via_node = route.node().is_some();
                route.report(outcome_of(&e), None);
                if !emitted && e.retryable() && attempt < cfg.retry.max {
                    attempt += 1;
                    let delay = attempt_delay(&cfg, attempt, Some(&e), via_node);
                    log_retry(
                        &model,
                        attempt,
                        cfg.retry.max,
                        delay,
                        &e.message,
                    );
                    backoff_sleep_secs(delay).await;
                    continue 'outer;
                }
                log_give_up(&model, attempt, cfg.retry.max, emitted, &e);
                cancel_guard.disarm();
                return Err(e);
            }
        };
        // First-response budget on the very first event.
        let first = match tokio::time::timeout(retry::LONG_RESPONSE_BUDGET, stream.next()).await {
            Ok(v) => v,
            Err(_) => {
                route.report(Outcome::Failed, None);
                if !emitted && attempt < cfg.retry.max {
                    attempt += 1;
                    log_retry(
                        &model,
                        attempt,
                        cfg.retry.max,
                        retry::retry_delay(&cfg.retry, attempt),
                        "no response within the first-response budget",
                    );
                    backoff_sleep_secs(retry::retry_delay(&cfg.retry, attempt)).await;
                    continue 'outer;
                }
                let e = UpstreamError {
                    kind: ErrorKind::Transport,
                    status: None,
                    message: format!(
                        "upstream did not produce the response within the first-response budget \
                         ({}s)",
                        retry::LONG_RESPONSE_BUDGET.as_secs()
                    ),
                };
                log_give_up(&model, attempt, cfg.retry.max, false, &e);
                cancel_guard.disarm();
                return Err(e);
            }
        };
        // TTFB visibility (owner request 2026-08-30): even non-streaming
        // replies carry a time-to-first-event reading.
        if let Some(ev) = &first {
            if !matches!(ev, Ev::Error(_)) {
                ttfb_ms = Some(started.elapsed().as_millis() as u64);
                tracing::info!(
                    model = %model,
                    prep_us = prep_us.unwrap_or_default(),
                    ttfb_ms = ttfb_ms.unwrap_or_default(),
                    "upstream first response"
                );
            }
        }
        let mut next = first;
        loop {
            let Some(ev) = next else {
                route.report(Outcome::Clean, ttfb_ms);
                if let Some(x) = bx.as_mut() {
                    let rest = finish_bypass(x);
                    if !rest.is_empty() {
                        em.on_event(&Ev::Text(rest));
                    }
                }
                cancel_guard.disarm();
                return Ok(em.take_result());
            };
            if let Ev::Error(e) = ev {
                let via_node = route.node().is_some();
                route.report(outcome_of(&e), ttfb_ms);
                if !emitted && e.retryable() && attempt < cfg.retry.max {
                    attempt += 1;
                    let delay = attempt_delay(&cfg, attempt, Some(&e), via_node);
                    log_retry(
                        &model,
                        attempt,
                        cfg.retry.max,
                        delay,
                        &e.message,
                    );
                    backoff_sleep_secs(delay).await;
                    continue 'outer;
                }
                log_give_up(&model, attempt, cfg.retry.max, emitted, &e);
                cancel_guard.disarm();
                return Err(e);
            }
            let events = route_event(ev, bx.as_mut());
            if !events.is_empty() {
                emitted = true;
                for ev in &events {
                    em.on_event(ev); // aggregates in non-stream mode
                }
            }
            next = stream.next().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usage_output_tokens_sums_candidates_and_thoughts() {
        // Live express sample 2026-08-30: 1/5/103 — thoughts are a separate
        // counter and part of the streamed output, so both count for TPS.
        let u = serde_json::json!({
            "promptTokenCount": 1,
            "candidatesTokenCount": 5,
            "thoughtsTokenCount": 97,
            "totalTokenCount": 103
        });
        assert_eq!(usage_output_tokens(&u), Some(102));
        assert_eq!(
            usage_output_tokens(&serde_json::json!({"candidatesTokenCount": 7})),
            Some(7)
        );
        assert_eq!(
            usage_output_tokens(&serde_json::json!({"thoughtsTokenCount": 3})),
            Some(3)
        );
        assert_eq!(usage_output_tokens(&serde_json::json!({})), None);
        // Zero output stays Some(0): the summary then drops tps instead of
        // logging a fake division result.
        assert_eq!(
            usage_output_tokens(&serde_json::json!({"candidatesTokenCount": 0})),
            Some(0)
        );
    }

    #[test]
    fn secs_two_decimals() {
        use std::time::Duration;
        assert_eq!(secs_f64(Duration::from_millis(13_612)), 13.61);
        assert_eq!(secs_f64(Duration::from_millis(13_600)), 13.6);
        assert_eq!(secs_f64(Duration::ZERO), 0.0);
    }

    #[test]
    fn rate_limit_through_a_node_retries_at_once() {
        let cfg = Config {
            api_key: "k".into(),
            port: 8080,
            socks5: None,
            express: crate::config::ExpressConfig::default(),
            thinking_level: String::new(),
            retry: crate::config::RetryConfig {
                max: 3,
                strategy: "fixed".into(),
                interval: 10,
            },
        };
        let rl = UpstreamError {
            kind: ErrorKind::RateLimit,
            status: Some(429),
            message: String::new(),
        };
        let tr = UpstreamError {
            kind: ErrorKind::Transport,
            status: None,
            message: String::new(),
        };
        assert_eq!(attempt_delay(&cfg, 1, Some(&rl), true), 1);
        assert_eq!(attempt_delay(&cfg, 2, Some(&rl), false), 10);
        assert_eq!(attempt_delay(&cfg, 1, Some(&tr), true), 10);
        assert_eq!(attempt_delay(&cfg, 1, None, true), 10);
    }

    #[tokio::test]
    async fn route_event_drops_undeclared_tool_calls_without_bypass() {
        let ev = Ev::ToolCallDelta {
            name: "get_weather".into(),
            delta: "{}".into(),
        };
        assert!(route_event(ev, None).is_empty());
        assert!(route_event(
            Ev::ToolCallPiece {
                path: "$.content".into(),
                value: "hi".into()
            },
            None
        )
        .is_empty());
        assert_eq!(route_event(Ev::Finish("STOP".into()), None).len(), 1);
        // With the bypass armed, the transport tool's arguments become text
        // at the end of the stream (whole-block delivery).
        let plan = Plan::new();
        let mut x = Extractor::new(&plan, true);
        let out = route_event(
            Ev::ToolCallDelta {
                name: plan.tool().to_string(),
                delta: "{\"content\":\"hi\"}".into(),
            },
            Some(&mut x),
        );
        assert!(
            out.is_empty(),
            "complete args are folded in at finish, never emitted twice"
        );
        assert_eq!(finish_bypass(&mut x), "hi");
    }

    /// An upstream that never produces an event.
    fn silent_stream() -> EvStream {
        // The reader task OWNS the upstream sender: dropping it here would
        // close the channel and make `next()` return None at once.
        let (tx, rx) = mpsc::channel::<Ev>(4);
        let pump = tokio::spawn(async move {
            std::future::pending::<()>().await;
            let _hold = tx; // lives as long as the task
        });
        EvStream::new(rx, pump)
    }

    #[tokio::test]
    async fn waiting_with_heartbeats_gives_up_at_the_budget() {
        let mut stream = silent_stream();
        let (tx, mut rx) = mpsc::channel::<Result<Bytes, std::convert::Infallible>>(16);
        let step = Duration::from_millis(10);
        let outcome = wait_next_with_step(
            &mut stream,
            &tx,
            true,
            Some(Duration::from_millis(25)),
            step,
        )
        .await;
        assert!(matches!(outcome, Err(WaitFail::Budget)));
        // Two full steps of silence produced two heartbeats; the third step
        // crossed the budget and gave up without one.
        let mut beats = 0;
        while let Some(Ok(b)) = rx.try_recv().ok() {
            assert_eq!(&b[..], retry::HEARTBEAT);
            beats += 1;
        }
        assert_eq!(beats, 2);
    }

    #[tokio::test]
    async fn waiting_without_a_budget_only_watches_the_client() {
        let mut stream = silent_stream();
        let (tx, rx) = mpsc::channel::<Result<Bytes, std::convert::Infallible>>(16);
        // The client hangs up mid-wait: the wait ends as a disconnect, with
        // no heartbeat written (heartbeat mode is off).
        let watcher = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            drop(rx);
        });
        let outcome =
            wait_next_with_step(&mut stream, &tx, false, None, Duration::from_millis(5)).await;
        watcher.await.unwrap();
        assert!(matches!(outcome, Err(WaitFail::Disconnected)));
        assert!(tx.is_closed());
    }

    #[tokio::test]
    async fn waiting_returns_the_event_when_it_arrives() {
        let (upstream_tx, rx) = mpsc::channel::<Ev>(4);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            let _ = upstream_tx.send(Ev::Finish("STOP".into())).await;
        });
        let mut stream = EvStream::new(rx, tokio::spawn(std::future::pending::<()>()));
        let (tx, _rx) = mpsc::channel::<Result<Bytes, std::convert::Infallible>>(16);
        let outcome = wait_next_with_step(
            &mut stream,
            &tx,
            true,
            Some(Duration::from_secs(1)),
            Duration::from_millis(5),
        )
        .await;
        assert!(matches!(outcome, Ok(Some(Ev::Finish(f))) if f == "STOP"));
    }

    #[test]
    fn arm_bypass_only_when_requested() {
        let mut body = serde_json::json!({
            "contents": [{ "role": "user", "parts": [{ "text": "hi" }] }]
        });
        assert!(arm_bypass(false, &mut body, "m", true).is_none());
        assert!(body.get("tools").is_none());
        let x = arm_bypass(true, &mut body, "m", true).unwrap();
        assert_eq!(
            body["tools"][0]["functionDeclarations"][0]["name"],
            x.tool()
        );
        assert_eq!(
            body["toolConfig"]["functionCallingConfig"]["streamFunctionCallArguments"],
            true
        );
        assert!(body["contents"][0]["parts"][0]["text"]
            .as_str()
            .unwrap()
            .contains(x.tool()));
    }
}
