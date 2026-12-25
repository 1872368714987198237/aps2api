# aps2api


> Maintainer handoff (environment, rules, protocol, pitfalls, workflow): [HANDOFF.md](HANDOFF.md). Read it first.
[![CI](https://github.com/1872368714987198237/aps2api/actions/workflows/ci.yml/badge.svg)](https://github.com/1872368714987198237/aps2api/actions/workflows/ci.yml)

**aps2api** is a single-binary proxy, written in Rust, that turns Vertex AI
(Gemini, express mode) into a self-hosted OpenAI-compatible (and
Gemini-native) API: it accepts standard LLM chat requests on an
OpenAI-compatible endpoint (`/v1/chat/completions`, `/v1/models`) and a
Gemini-native endpoint (`/v1beta/...`), sanitizes and rebuilds the payload,
and forwards it to Vertex AI's official Gemini endpoint
(`…/publishers/google/models/{model}:generateContent` / `:streamGenerateContent?alt=sse`),
then streams the response back in the client's protocol.

## Features

- **OpenAI-compatible endpoint** — `POST /v1/chat/completions` (streaming SSE
  and JSON) and `GET /v1/models`.
- **Gemini-native endpoint** — `POST /v1beta/models/{model}:generateContent`,
  `:streamGenerateContent` (SSE), `GET /v1beta/models`.
- **One upstream surface** — Vertex AI in express mode through its official
  Gemini `generateContent` surface, authenticated with the express API key
  (`x-goog-api-key`), project-pinned `global` location, no masquerade. (The
  OpenAI-compatible Vertex endpoint is not usable with an API key: it answers
  401 "API keys are not supported by this API".)
- **Payload rebuilding (never pass-through)** — penalty parameters, `top_k`,
  `max_tokens` and client tools are stripped, sampling parameters follow the
  model profile, the thinking level is forced per configuration (or the model
  family default), and a full safety block (`BLOCK_NONE`) is injected on
  every request. The system prompt is always forwarded as `systemInstruction`.
- **Model routing built from `model.json`** — every listed model is exposed
  three times: `gemini-4-argon` (normal), `bypass-gemini-4-argon` (tool-call
  bypass) and `gemini-4-argon-search` (Google Search grounding). Both
  endpoints honor all three names; bypass and search are mutually exclusive.
- **Tool-call bypass (anti-truncation)** — on a `bypass-` alias the model
  delivers its whole reply through one synthetic function call instead of the
  prose stream, and the gateway turns the argument back into normal text.
  The argument streams incrementally (`streamFunctionCallArguments` →
  `partialArgs` pieces), so a bypass stream is a real stream.
- **Google Search grounding (`-search`)** — the official `googleSearch` tool
  is added to the request; citations come back as OpenAI `annotations`
  (`url_citation`) on the OAI endpoint and as `groundingMetadata` on the
  Gemini endpoint.
- **Proxy pool with an embedded core** — optional `nodes.yaml` lists airport
  subscriptions; the binary carries a mihomo core, gives every node its own
  local listener, rotates requests (and retries) over the healthiest nodes,
  probes them periodically and benches the ones that keep failing. Without
  `nodes.yaml` nothing changes: every request goes out directly.
- **Multimodal input** — text + images (base64 data URLs, or remote http(s)
  images fetched server-side with SSRF protection).
- **Thought transparency** — reasoning comes back as `reasoning_content` on
  the OpenAI endpoint and `thought: true` parts on the Gemini endpoint.
- **Automatic retry** — on upstream 429/50x and transient stream errors, with
  fixed-interval or linear-backoff strategy, SSE keep-alive heartbeats while
  waiting, and a strict never-retry-after-emitting guarantee.
- **Observable by design** — every retry is a `WARN` log line with its reason
  and backoff, every successful response logs time-to-first-token plus the
  gateway's own prep cost, and each finished stream gets a one-line summary
  with total time and tokens/TPS. See [Logging](#logging).
- **Local API key auth** and a global **authenticated SOCKS5 proxy** option
  (`socks5://user:pass@host:port`) that applies to every upstream connection.

## Quick Start

1. Download the archive for your platform from the
   [Actions](https://github.com/1872368714987198237/aps2api/actions) page
   (debug artifacts) or Releases, and unpack it — you get the `aps2api`
   binary, `config.example.yaml`, and `model.json` side by side.
2. `config.example.yaml` → `config.yaml`; fill in `api_key` (the key **your
   own clients** will present), `express.api_key` and `express.project_id`.
3. List the models you want in `model.json` (`models`); `alias_map` is an
   optional client-name → listed-name rewrite.
4. Run the binary. Verify: `curl http://127.0.0.1:8080/health` →
   `{"status":"ok"}`.
5. Point your client at `http://127.0.0.1:8080/v1` with your `api_key`.

### Termux (Android)

The Termux build is a native `aarch64-linux-android` binary (bionic libc —
not a glibc Linux build). It links against `libc++_shared.so`, which Termux
provides through its `libc++` package — install that once before the first
run. Ports are >1024; the binary reads `config.yaml`/`model.json` from its
own directory; Android has no `/etc/resolv.conf`, so DNS goes through the
system resolver.

```bash
pkg install libc++              # provides libc++_shared.so required by the binary
chmod +x aps2api
./aps2api                      # config.yaml + model.json live next to the binary

# keep it alive in the background (Android is aggressive about killing background apps)
termux-wake-lock
# or run it as a termux-services service
```

## Configuration

All settings live in `config.yaml` next to the binary; see the commented
[config.example.yaml](config.example.yaml). Highlights:

| Field | Meaning |
|-------|---------|
| `api_key` / `port` | local auth key and listen port (required) |
| `socks5` | global outbound SOCKS5 proxy (commented out = direct); supports `user:pass@` and `socks5h://` |
| `express.api_key` / `express.project_id` / `express.location` | Vertex express-mode credentials; keep `location: global` |
| `thinking_level` | forced thinking level: `minimal`/`low`/`medium`/`high`/`xhigh`, empty = family default; a level the model lacks is clamped down (`xhigh` on `gemini-4-argon` → `high`) |
| `retry.max` / `retry.strategy` / `retry.interval` | retry count (`max+1` attempts total), `fixed`/`backoff`, fixed interval seconds |

Thinking levels per model follow the official table (Gemini 4 Neon /
Hydrogen take `xhigh`; Argon and Carbon top out at `high`; no Gemini 4 model
takes `minimal`).

## Proxy pool (`nodes.yaml`)

Optional. Copy [nodes.example.yaml](nodes.example.yaml) to `nodes.yaml` next
to the binary and list your airport subscriptions; the upstream traffic of
both endpoints then leaves through those nodes. No file (or an empty
`subscriptions`) = every request goes out directly, exactly as before.

- **Core**: the binary embeds [mihomo](https://github.com/MetaCubeX/mihomo)
  (fetched per platform by CI, pinned v1.19.36). It is extracted once next to
  the binary (`.aps2api-mihomo`) and run as a child process; a `mihomo`
  executable placed next to aps2api, or `core.binary`, overrides it.
- **One listener per node**: the generated config gives node *i* a `mixed`
  inbound on `127.0.0.1:(base_port+i)` pinned to that node (mihomo's
  listener `proxy` field), so the pool routes a request simply by choosing
  the port it dials. Nothing from the subscriptions is trusted beyond the
  `proxies:` entries — no rules, groups or DNS settings are used, and no
  GeoIP data is ever downloaded.
- **Rotation**: every upstream attempt — including every retry — is routed
  through another node. Candidates are ranked by an EWMA of request outcomes
  (clean = 1, 429/5xx = 0.5, transport failure = 0), the latest probe, latency
  and current load; the pick rotates over the best tier (at least
  `min_healthy` nodes), so proven-clean nodes stay at the top while noisy ones
  sink. Retries never reuse a node this request already tried. A 429 through
  a node, or a transport failure through one, is retried on the next node
  after 1s instead of the configured
  interval (airport exit IPs are shared, so the rate limit usually belongs to
  the IP, not to the account).
- **Health probes**: every `health.interval` seconds (default 600, plus right
  after the core comes up) each node fetches `health.url` through its own
  listener with bounded concurrency; a pass updates its latency, two
  consecutive failures bench it.
- **Cold palace (benching)**: `failures` consecutive failed requests (or
  `probe_failures` failed probes) bench a node for `cold_secs`, doubling on
  each re-entry up to `cold_max_secs`. A passing probe releases first- and
  second-time offenders early; third-time offenders serve the full term.
  While benched a node is never picked. If no node can serve a request the
gateway falls back to the direct connection and says so in the log.
- **Subscriptions** are re-fetched every `refresh` seconds; a changed node set
  restarts the core once in-flight requests have drained. Info pseudo-nodes
  ("remaining traffic", "expires on" …), placeholder servers, unknown
  proxy types and duplicates are dropped. A source whose certificate does
  not verify can be accepted with `skip_cert_verify: true`.
- **`GET /nodes`** shows every node with its state, score, success rate,
  latency, bench and counters. Log lines to look for: `proxy pool ready`,
  `upstream route` (per attempt: `node #i` or `direct`), `node health round`,
  `node benched`, `no pool node can serve this request`.
- Nothing is persisted: health lives in memory and is rebuilt by the first
  probe round after a restart.

## Model routing

`model.json` is the alias table:

```json
{
  "models": ["gemini-4-argon", "gemini-4-neon"],
  "alias_map": { "gpt-4o": "gemini-4-argon" }
}
```

- `gemini-4-argon` → normal generation. `bypass-gemini-4-argon` (or
  `bypass/gemini-4-argon`) → the same model through the tool-call bypass.
  `gemini-4-argon-search` → the same model with Google Search grounding.
- `bypass-` and `-search` are mutually exclusive: `bypass-gemini-4-argon-search`
  is a 404 (the bypass delivers text through a tool call; grounding needs a
  tool of its own).
- `alias_map` renames a client-facing name **before** routing, so
  `bypass-gpt-4o` and `gpt-4o-search` work too.
- Anything else is a 404 (`model … is not in model.json`).
- `/v1/models` and `/v1beta/models` list every entry with its `bypass-` and
  `-search` aliases.

## Google Search grounding (`-search`)

A `<model>-search` request gets `tools: [{"googleSearch": {}}]` — the
official Vertex grounding tool (REST v1 `Tool.googleSearch`); nothing else
about the request changes. The response's `groundingMetadata` is surfaced as:

- **OpenAI endpoint**: `message.annotations` / streamed `delta.annotations`
  of type `url_citation` (`url`, `title`, `start_index`, `end_index`), built
  from `groundingSupports` with Vertex's byte offsets converted to character
  offsets; chunks without supports are cited over the whole message.
- **Gemini endpoint**: `candidates[0].groundingMetadata` passed through as-is
  (streamed as its own chunk, as Google does).

## Tool-call bypass (anti-truncation)

External output filters scan the model's **prose stream**. On a `bypass-`
alias the gateway declares one synthetic function (random name, a single
required `content` string), appends a control instruction to the end of the
conversation telling the model to deliver the whole reply through it, and
turns the function call's `content` argument back into normal text on the
way out. The system instruction is never touched. The instruction and tool
texts are copied verbatim from the reference gateways (an interactive-fiction
delivery channel): no bypass wording, no commanding tone.

- One call carries the whole reply: there are no continuation turns and no
  "are you done?" prompts.
- Arguments stream incrementally (`toolConfig.functionCallingConfig.streamFunctionCallArguments`):
  the reply arrives as `partialArgs` pieces (`$.content` / `stringValue`,
  already unescaped) and each piece goes straight to the client; the complete
  `args` at the end are folded against what already streamed, so only the
  missing tail is added and nothing is repeated. Should upstream ignore the
  flag and deliver the call in one piece, the reply lands in one block at the
  end of the stream (logged, not an error).
- Pieces are decoded text fragments, so a multi-byte character can never be
  cut by a frame boundary (and the SSE pump decodes complete lines only);
  a malformed or truncated argument still hands out everything that arrived
  through the repair chain.
- `tool_choice` stays free (no `mode`): a model that ignores the instruction
  still answers in plain text, which is delivered as-is (an `INFO` log line).
- Upstream is silent until generation starts:
  bypass streams send `: keep-alive` every 3s and get a 300s first-response
  budget instead of 30s.
- A reply whose last XML/HTML tag is left open is delivered as-is and flagged
  with `bypass: the output may be incomplete`.

## Thought signatures

Every replayed model turn carries the official sentinel
`skip_thought_signature_validator` instead of a real signature: the gateway
never holds the real ones, a missing one is a 400 on function-call turns, and
a fabricated one is worse. Client-provided signatures (Gemini-native clients)
are replaced the same way; client `thought: true` parts are dropped — the
upstream wants either the full thought context or none of it.

## API Endpoints

| Method | Path | Description |
|--------|------|-------------|
| GET | `/health` | liveness probe, no auth |
| GET | `/nodes` | proxy-pool state: node list with health, scores, benches |
| GET | `/v1/models` | OpenAI-style model list (`model.json` entries + `bypass-` / `-search` aliases) |
| POST | `/v1/chat/completions` | OpenAI chat completions, `stream: true/false` |
| GET | `/v1beta/models` | Gemini-style model list |
| GET | `/v1beta/models/{model}` | single model info |
| POST | `/v1beta/models/{model}:generateContent` | Gemini generate (JSON) |
| POST | `/v1beta/models/{model}:streamGenerateContent` | Gemini streaming (SSE; `?alt=sse` accepted and ignored) |

`{model}` may carry the `bypass-` prefix or the `-search` suffix on both
endpoints, e.g. `/v1beta/models/bypass-gemini-4-argon:streamGenerateContent`
or `/v1beta/models/gemini-4-argon-search:generateContent`.

Auth for every endpoint except `/health`: `Authorization: Bearer <api_key>`
or `x-goog-api-key: <api_key>`.

## Logging

The server logs to stdout at `info` level by default (override with
`RUST_LOG`, e.g. `RUST_LOG=aps2api=debug,info`). A request is fully visible
in a few log lines:

| Log line | Level | Meaning |
|----------|-------|---------|
| `chat completion` / `gemini generate` | INFO | request accepted: `model`, `stream`, `bypass` |
| `tool-call bypass armed` | INFO | a bypass request: the synthetic `tool` name |
| `upstream attempt failed; retrying` | WARN | a retry was scheduled: `retry`/`max` within the budget, `delay_secs` backoff, failure reason |
| `upstream first response` | INFO | first token arrived: `ttfb_ms` (per attempt, reset on retry) and `prep_us` — the gateway's own pre-upstream cost (request received → dispatched) |
| `stream complete` | INFO | the stream ended normally: `total_s` wall clock, `gen_s` first-token→end window, `retries` consumed, and `tokens`/`tps` from the upstream usage |
| `upstream failed (...); returning the error to the client` | ERROR | terminal failure and its class: non-retryable, content-already-emitted (never-retry guarantee), or retry budget exhausted |
| `bypass: the model did not call the transport tool…` / `bypass: the output may be incomplete` | WARN | the reply was delivered, but read the line |
| `client disconnected; aborting the upstream request and any pending retries` | INFO | the client hung up: the in-flight upstream request is cancelled immediately and no retry is attempted |

Notes:

- Non-streaming requests log `upstream first response` (the body arrives
  complete) but no summary line.
- When a client cancels a request, the upstream call is torn down at once
  rather than left running to completion — that matters for quota, since an
  abandoned generation is billed just like a delivered one. Cancellation is
  detected in every waiting state (dialing, waiting for the first token,
  mid-stream gaps, and retry backoff).

## Project Structure

```
aps2api/
├── Cargo.toml
├── build.rs                        # embeds third_party/mihomo.bin.gz when CI fetched it
├── config.example.yaml              # commented config template
├── nodes.example.yaml              # proxy-pool template (subscriptions, health, core)
├── model.json                       # default model list (models + alias_map)
├── .github/actions/fetch-mihomo/    # per-platform mihomo download for the build jobs
├── .github/workflows/ci.yml         # fmt (committed back) / clippy / test + three-platform debug builds
├── .github/workflows/release.yml    # tag-triggered three-platform release packaging
├── .github/workflows/debug-build.yml # manual three-platform debug artifacts
└── src/
    ├── main.rs                      # boot: load config + model list, axum serve, route assembly
    ├── app.rs                       # AppState assembly: config + model list + clients + pool
    ├── auth.rs                      # local API key middleware (Bearer / x-goog-api-key)
    ├── bypass.rs                    # tool-call bypass: tool declaration, instruction, incremental argument extraction
    ├── config.rs                    # config.yaml / model.json loading and validation
    ├── errs.rs                      # upstream error taxonomy (§14) + user-facing hints
    ├── gemini_port/
    │   ├── mod.rs                   # /v1beta dispatch: %2F decode, routing, routes
    │   ├── parse.rs                 # Gemini request normalization -> ir (§10.2)
    │   └── emit.rs                  # events -> SSE chunks / aggregated response (§10.3)
    ├── httpx.rs                     # outbound reqwest clients, socks5h, explicit rustls config, node clients
    ├── images.rs                    # remote image fetch with SSRF protection (§9.3)
    ├── ir.rs                        # internal representation + unified event stream (§4)
    ├── modelcaps.rs                 # model capability profiles: thinking levels (§3)
    ├── nodes/
    │   ├── mod.rs                   # NodePool: routes, supervisor (load/start/restart), probe loop, /nodes
    │   ├── cfg.rs                   # nodes.yaml schema + validation
    │   ├── subs.rs                  # subscription fetch + Clash `proxies` parsing, filtering, dedupe
    │   ├── core.rs                  # mihomo config builder, embedded binary, process lifecycle
    │   └── health.rs                # node stats, scoring, rotation, benching
    ├── oai/
    │   ├── mod.rs                   # /v1 routes: model list + chat completions (§9)
    │   ├── parse.rs                 # OAI request -> ir (§9.2)
    │   └── emit.rs                  # events -> OAI SSE chunks / chat.completion JSON (§9.4)
    ├── pipeline.rs                  # retry loop: per-attempt pool route, emitted guard, budgets, heartbeats, disconnect (§12)
    ├── retry.rs                     # backoff/fixed waits + SSE keep-alive heartbeats (§12.4)
    ├── rewrite.rs                   # outbound request rewrite matrix + safety injection + googleSearch tool (§8)
    ├── router.rs                    # model.json -> alias table, bypass- / -search routing
    └── channels/
        ├── mod.rs                   # upstream byte pumps + chat.completions -> events (§13)
        └── express.rs               # express channel: official Gemini endpoint (§5)
```

## License

MIT — see [LICENSE](LICENSE).
