# aps2api 交接文档（HANDOFF）

> 给下一次 compact 之后的自己：**先读完这份，再读 README.md，再动代码。**
> 这份文档只记"不看代码就想不起来的事"：环境、红线、决定、协议细节、踩坑、流程。
> 最后更新：2026-12-25（北京时间），版本 0.9.0（未打 tag），main `5c6dcac`，CI 全绿，手机上跑的就是这一版。

---

## 1. 项目一句话

Vertex AI（express 模式，`AQ.*` API key）→ 本地 OpenAI 兼容 + Gemini 原生兼容代理，Rust（axum + reqwest + tokio），
单二进制，用户在 **Android / Termux** 上跑，手机编不了，全靠 **GitHub Actions** 编译后拉回来。
核心卖点：`bypass-<model>` 别名 = **工具调用抗截断 + 真流式**（`partialArgs` 逐片到达）。

- 仓库：`https://github.com/1872368714987198237/aps2api`（**私有**，用户是 ADMIN，直接推 main，不开分支）
- 代码量：src 约 7,400 行 + 测试；CI clippy `-D warnings` 干净，124 个测试全过，三平台 debug 构建全过

---

## 2. 环境事实（Termux，每次都会忘）

| 事实 | 影响 |
|---|---|
| **没有 cargo / rustc / rustup** | 本机永远编译不了，CI 是唯一编译器；写代码要靠脑子检查类型 |
| 没有 python / perl | 文本处理只有 sed/awk；sed 替换串里 `&` = 整个匹配，要写 `\&` |
| 没有 `/tmp` | 临时文件用 `$HOME/.tmp_xxx`，用完删 |
| 工具的 shell 是 `sh` 不是 bash | `<(...)` 进程替换不可用；长命令先 `cd` 再写 |
| `gh` 已装并登录（token 在 gh 里） | **永远不要打印 token**；`gh auth token` 只用于 curl 下载 |
| 网络偶尔抖（curl exit 35 / gh 超时） | 下载 artifact 用 `curl -C - --retry 5 --retry-all-errors` 循环重试，别用 `gh run download` |
| 目录 | `~/aps2api-main/aps2api-main` = 源码 clone（唯一 aps 源码目录）；`~/express2api` = 运行目录 |
| 运行目录内容 | `aps2api`（CI debug 产物，118MB）、`config.yaml`（**含真 key，永不回显**）、`model.json`、`config.example.yaml`、`aps2api.v0.7.0.bak`（老二进制备份，可删） |
| 老 v0.7.1 源码 | 不在磁盘上了，`git show v0.7.1:src/rewrite.rs` 可看 |

参考项目（genshin 的 bypass.js、Go 版 express2api）**已按用户要求删除**，需要的东西都已搬进本仓库的代码和测试里。

---

## 3. 用户规则（红线，违反任何一条都是事故）

1. **绝不用用户的 express key / project_id 发任何请求**——配额和限速惩罚很重。我只做两件事：CI 编译 + 本机打 `/health`、`/v1/models`（纯本地，不碰上游）。真实上游测试是用户的事。
2. **永不回显凭据**。读 `~/express2api/config.yaml` 只能看键名（`grep -E '^\s*[A-Za-z_]+:' | sed 's/:.*//'`）；曾因打码脚本写错把 key/cookie 打印到会话里，用户说"aq 那个没问题的"不再追究，**不要再提**。
3. **system 角色永远不能丢**：OAI 的 `system` 消息 → `systemInstruction`，任何情况下不降级成 user 轮。
4. **中文 / emoji 绝不能变 U+FFFD（菱形问号）**：任何按字节切块的地方只能按完整行/完整字符解码；新增解帧逻辑必须配"在每个字节偏移处切断"的暴力测试（见 `channels/mod.rs` 的 `multibyte_chars_survive_any_chunk_split_sse`）。
5. **端点决策归用户**。现状：**只走原生 Gemini 端点**。OpenAI 兼容端点（`/endpoints/openapi/chat/completions`）实测 401 "API keys are not supported by this API"，express key 用不了，**不要再回去**。
6. 推送直接到 main；提交用 `git -c user.name="aps2api" -c user.email="aps2api@users.noreply.github.com" commit`。CI 的 fmt job 会**往 main 回提交**，所以每次 push 前：`git -c user.name=... -c user.email=... pull --rebase origin main`。rebase 被打断会出现 `(no branch, rebasing main)` → `git -c ... rebase --continue`。
7. 回复用中文，简洁；用户要"汇报工作状况"时按现状/已完成/待办/风险分段。
8. **完成的 todo 要删掉**（手机上 todo 会挡字）。
9. 看参考代码**只看需要的部分**，别整读（"太浪费上下文"）。
10. 决定记录（C1–C8，已实现）：C1 所有 thoughtSignature 换成哨兵 `skip_thought_signature_validator`；C2 用户主力 `gemini-4-argon`，不做 2.5-budget / 旧 no-thinking 适配；C3 假流式全删；C4 bypass 指令挂在最后一轮 user 尾部，system 不动；C5 `tool_choice` 自由（不设 mode，prefer 模式）；C6 保留 `images.rs`（远程 URL 图片识别）；C7 删 socks5 启动探测；C8 流式 bypass 靠 `streamFunctionCallArguments`。

---

## 4. 模块地图

| 文件 | 职责 |
|---|---|
| `main.rs` / `app.rs` | axum 路由：`/v1/models`、`/v1/chat/completions`、`/v1beta/{*rest}`、`/health`；AppState |
| `auth.rs` | 本地 `api_key`：`Authorization: Bearer` 或 `x-goog-api-key` |
| `config.rs` | `config.yaml`：`api_key` / `port` / `socks5`（注释掉=直连）/ `express{api_key,project_id,location}` / `thinking_level` / `retry{max,strategy,interval}`。`ExpressConfig` 手写了 `Default`（location→"global"），别加 derive |
| `router.rs` | `model.json` → 每个模型暴露两份：`gemini-4-argon` 和 `bypass-gemini-4-argon`（`bypass-` / `bypass/` 前缀都认）；`alias_map` 在 404 之前套用 |
| `modelcaps.rs` | Gemini 4 家族能力表：argon/carbon 最高 `high`，neon/hydrogen 有 `xhigh`；无 `minimal`；`clamp_level` |
| `ir.rs` | `Ir`（已是 Gemini 形状：contents / system / generation_config）+ 事件 `Ev`：`Text` `Thought` `ToolCallDelta{name,delta}`（整块 args 的 JSON 文本）`ToolCallPiece{path,value}`（一片 partialArgs）`Finish(String)`（原生 finishReason）`Blocked(String)`（promptFeedback）`Usage(Value)` `Error` |
| `oai/parse.rs` → `ir` | OAI 请求 → Gemini 形状；`reasoning_effort`/tools 等全部丢弃；system 永远保留 |
| `gemini_port/parse.rs` → `ir` | 原生请求透传解析；snake_case→camelCase；client `thought:true` 部分丢弃；client 带的 `thoughtSignature` 换成哨兵 |
| `rewrite.rs` | `build_request(ir, port, forced_level, profile)` → 官方 `GenerateContentRequest`：`contents`（每条 model 轮挂哨兵：首个 functionCall part，没有则首个 part，不覆盖已有值）/ `systemInstruction` / `generationConfig`（白名单 temperature、topP、stopSequences、seed、responseMimeType、responseSchema、responseLogprobs、logprobs、mediaResolution、thinkingConfig）/ `safetySettings`（8 类 BLOCK_NONE）。topK / maxOutputTokens / 惩罚项 / tools 永远不出网 |
| `bypass.rs` | 见 §5。`Plan::new()` 工具名 `emit_`+16hex；`plan.apply(body, stream)`；`Extractor::new(&plan, stream)`；`adapt(ev, &mut x)`；`x.finish()` 返回补齐的尾巴 |
| `channels/express.rs` | 上游客户端：URL 拼装、`x-goog-api-key`、`location==global` 时加 `X-Vertex-AI-LLM-Request-Type: shared` / `X-Vertex-AI-LLM-Shared-Request-Type: priority`；`error_message` |
| `channels/mod.rs` | 字节级缓冲的 SSE 泵（整行才解码，流尾无换行的最后一行也会派发）、单 JSON 泵（64MB 上限）、`extract_gemini`（一帧 → Ev：promptFeedback→Blocked；text/thought；functionCall 的 name→ToolCallDelta、partialArgs→ToolCallPiece、args→ToolCallDelta；finishReason 过滤 `*_UNSPECIFIED`；usageMetadata） |
| `pipeline.rs` | 重试泵、首响应预算（普通 30s，bypass 300s）、3s 心跳 `: keep-alive`、客户端断开即 abort 上游（省配额红线）；`arm_bypass` / `route_event` / `finish_bypass` |
| `retry.rs` / `errs.rs` / `httpx.rs` | 预算常量；错误分类（401 Auth 不重试；429/5xx/传输错重试）；reqwest 客户端 + 显式 rustls 配置（见踩坑） |
| `images.rs` | 远程 http(s) 图片内联（SSRF 防护），只影响 URL 图片 |

---

## 5. 上游协议（已实测，2026-12-16 起）

```
POST https://aiplatform.googleapis.com/v1/projects/{project}/locations/{location}/publishers/google/models/{model}:generateContent
POST .../{model}:streamGenerateContent?alt=sse        （必须 alt=sse）
x-goog-api-key: <express key>                          （用头，不用 ?key=）
Content-Type: application/json
```

**请求体**：`{contents, systemInstruction?, tools?, toolConfig?, safetySettings, generationConfig?}`，全 camelCase。
**流式响应**：每帧一个 `GenerateContentResponse`：`candidates[].content.parts[]`（`{text}` / `{text,thought:true}` / `{functionCall}`）、`candidates[].finishReason`（可缺席）、`usageMetadata`（末帧）、`promptFeedback.blockReason`。
**错误体**：`{"error":{"code":N,"message":"...","status":"..."}}`。

**bypass 的请求侧**（`Plan::apply`，在 `build_request` 之后）：
```json
"tools": [{ "functionDeclarations": [{ "name": "emit_<16hex>", "description": "<逐字照抄>", 
            "parameters": { "type": "OBJECT", "properties": { "content": { "type": "STRING", "description": "<逐字照抄>" } }, "required": ["content"] } }] }],
"toolConfig": { "functionCallingConfig": { "streamFunctionCallArguments": true } }   // 仅 stream=true；非流式带了真机 400
```
不设 `mode`（prefer）。指令追加到最后一条 user 轮最后一个 text part（`\n\n` 连接）；末轮是纯 functionResponse 轮或没有 user 轮则另起一条 user 轮。**指令与工具文案逐字照抄参考实现**（互动式小说投递通道；出现 bypass/jailbreak 字样或高压语气会诱发拒答，别改）。

**bypass 的响应侧**（`Extractor`）：
- 首个 functionCall part 带 `name` → `saw_call`；之后续片**不带 name**，只有 `partialArgs: [{jsonPath:"$.content", stringValue:"...", willContinue}]`，`stringValue` 是**已解码**的文本片段 → 直接下发。
- 整块 `args`（同帧或后帧）只记录，`finish()` 时 `collapse(full, tool_text)`：相同→无；前缀增长→补差；更短/更旧→丢弃；累积重发（头尾 64 字节探针）→补差；否则 KMP 最长重叠（≥12 字节）只追加不重叠的尾巴。多字节边界用 `str::get` 防 panic。
- 工具外正文：合并，但和已发尾部逐字重复（≥12 字节）的丢弃。
- 日志：`bypass: argument pieces streamed incrementally pieces=N`（真流式成立）/ `no partialArgs seen … served as one block`（上游没理标志）/ `the model did not call the transport tool`（prefer 未命中，正文原样交付）/ `the output may be incomplete`（最后一个标签未闭合，只告警）。
- 参数修复链保留：`content` → 其他键名 → 唯一字符串字段 → 剥围栏 → 结构修复 → 手工扫描 `"content": "…"`。

**finishReason 映射**：Gemini 端口原样透传；OAI 端口 `MAX_TOKENS`→length，安全类（SAFETY/RECITATION/PROHIBITED_CONTENT/BLOCKLIST/SPII/LANGUAGE/IMAGE_*）→content_filter，其余→stop。`promptFeedback.blockReason`：Gemini 端口透传 `promptFeedback`，OAI 端口 content_filter + 提示文案。

**thinkingLevel**：大写；Gemini 4 不接受 `MINIMAL`；`XHIGH` 只有 neon/hydrogen；argon 自动降到 `HIGH`。OAI 端口总是用 config 强制值或家族默认；Gemini 端口未强制时透传 client 的 thinkingConfig（级别会 clamp）。

---

## 6. 运行与验证（我这边只做本地部分）

```bash
cd ~/express2api && ./aps2api            # 监听 0.0.0.0:2156（用户改过端口），本地口令在 config.yaml
RUST_LOG=debug ./aps2api                 # 会打印 outbound 的 thinkingConfig / safety / tools / toolConfig（不含 contents）
curl -s http://127.0.0.1:2156/health
curl -s -H "Authorization: Bearer <本地口令>" http://127.0.0.1:2156/v1/models   # 4 个模型 + 4 个 bypass- 别名
```
用户的实测三条（普通 / `bypass-gemini-4-argon` 流式 / 非流式）**已通过**，且用户已长期在用。
`model.json` 当前：argon / carbon / neon / hydrogen，`alias_map: {}`。

---

## 7. 构建、交付、发版流程

1. 改代码 → 本地 `git add -A && git -c user.name="aps2api" -c user.email="aps2api@users.noreply.github.com" commit -m "..."`
2. `git -c ... pull --rebase origin main` → `git push origin main`
3. `sleep 40; gh run list --limit 1` 拿 run id；轮询 `gh run view <id> --json status,jobs`；**整轮 completed 之后**日志才可读：`gh run view <id> --log-failed | sed 's/\^\[\[[0-9;]*m//g'`（日志里有字面 `^[[` ANSI 序列）
4. 失败常见三类：clippy `-D warnings`（含 dead_code）、测试编译错（E0508：`matches!(slice[..], [Ev::X(s)])` 要写 `&slice[..]`）、断言写错
5. 绿了之后拉手机包：
   ```bash
   aid=$(gh api repos/1872368714987198237/aps2api/actions/runs/<id>/artifacts --jq '.artifacts[] | select(.name=="aps2api-debug-aarch64-linux-android") | .id')
   curl -sL -C - --retry 5 --retry-all-errors -H "Authorization: Bearer $(gh auth token)" -o a.zip "https://api.github.com/repos/1872368714987198237/aps2api/actions/artifacts/$aid/zip"
   unzip -o -q a.zip -d bin && cp bin/aps2api ~/express2api/aps2api && chmod +x ~/express2api/aps2api
   ```
   然后本机起服务打 `/health` + `/v1/models` 确认 config 能加载（不发上游），kill 掉。
6. **发版**：`git tag v0.9.0 && git push origin v0.9.0` 触发 `release.yml`（校验 tag == Cargo.toml 版本，出 strip 过的三平台正式包，内嵌 mihomo 后 android 包约 40MB）。**0.9.0 还没打 tag**，用户没要求；加新功能时版本号要同步改 `Cargo.toml`。

CI 产物名：`aps2api-debug-aarch64-linux-android`（手机）、`aps2api-debug-x86_64-unknown-linux-gnu`、`aps2api-debug-x86_64-pc-windows-msvc`。NDK r27c + cargo-ndk 4.1.2 在 workflow 里钉死。

---

## 8. 当前状态与待办

- 0.9.0 新增两件事：**代理池**（`nodes.yaml` + 内嵌 mihomo，见 §10）和 **`-search` 模型尾缀**（§11）。CI 全绿，`~/express2api/aps2api` 已是 0.9.0（debug 构建，151MB，含内嵌核心），`~/express2api/nodes.yaml` 已写好（两个订阅，第二个 `skip_cert_verify`）。
- 真机已验证（2026-12-25）：三种形态（原名 / bypass 流式 / -search）都通过节点池走通；VPN 关闭时 56/94 节点通，开着时约 45/94；重试换节点、429 1s 换节点、冷宫、pdeathsig 都在日志里看到了。用户平时应在**关 VPN** 状态下跑。
- 可选：删 `~/express2api/aps2api.v0.7.0.bak`；用户要求时再打 `v0.9.0`。
- 已知未验证项：`xhigh` 在 neon/hydrogen 上的真实表现、`bypass-` 在长文（>65536 token）下的表现——都只能用户实测。

---

## 10. 代理池（0.9.0）

- 入口 `src/nodes/`：`cfg.rs`（nodes.yaml）→ `subs.rs`（拉订阅、只取 `proxies:`、过滤/去重/身份哈希）→ `core.rs`（生成 mihomo 配置、解压内嵌核心、拉子进程、就绪探测）→ `health.rs`（统计/打分/轮换/冷宫）→ `mod.rs`（`NodePool`：`route(exclude)`、supervisor、probe loop、`/nodes`）。
- 请求路径：`pipeline.rs` 每次尝试 `ctx.route(&tried)` 拿一个 `Route`（节点或 direct），`client.with_http(route.client())` 换传输层，结束时 `route.report(outcome, ttfb_ms)`；重试把试过的节点传进去，绝不重复。走节点遇到 429 或传输错误时 1s 后就换节点重试（不走配置里的间隔），因为机场出口 IP 是共享的，429 多半是 IP 的问题。
- **单实例不变量**（用户要求，防内存爆）：只允许一个 mihomo 活着。四道保险：① 子进程 `PR_SET_PDEATHSIG`，aps2api 怎么死它都跟着死（真机 `kill -9` 验证过）；② 启动时先杀遗留核心；③ 每次核心起来后杀掉其它核心并复查自己的监听端口；④ supervisor 每 30s 扫一次 `/proc` 杀多余的（真机验证：手动起一个重复核心，30s 内被杀，日志 `killed a duplicate mihomo core`）。识别只看 argv[0]（内嵌二进制名，或 `mihomo`/`clash-meta` 且带我们的工作目录），绝不按整条命令行匹配——否则会误杀提到那个路径的 shell。另外 main.rs 先 bind 端口再 `pool.start()`，第二个 aps2api 实例根本起不了核心。运行时的轮询/测活/拉订阅都**不碰进程**（只是选端口、发 HTTP），唯一会起新核心的是 supervisor 的两条路径（崩溃、订阅变化），都是单任务里"停→等退出→再起"，不可能并存；杀重复时还会跳过"父进程是另一个活着的 aps2api"的核心（避免两个实例互相杀）；核心活着但连续两轮测活全挂会被当作卡死重启。
- 真机观察（2026-12-25）：刚启动的第一轮测活偏少（冷启动 DNS + 握手），30s 后的第二轮会多出约一倍；两轮都挂的才进冷宫。实测出现过连续 4 个节点 429 然后第 5 个成功的情况。
- 节点 i 监听 `127.0.0.1:(base_port+i)`，mihomo `listeners[].proxy` 直指该节点（已在真机验证可用）。
- 二进制内嵌：`build.rs` 把 `third_party/mihomo.bin.gz` 塞进 `OUT_DIR`，CI 各平台 job 用 `.github/actions/fetch-mihomo` 下载（mihomo **v1.19.36**：android-arm64-v8 / linux-amd64-compatible / windows-amd64-compatible）。没这个文件也能编译，运行时找 `mihomo` 同目录文件或 `core.binary`。
- **Android 必须用 android-arm64 资产**（cgo/NDK 构建，走 bionic 解析 DNS）；静态 linux-arm64 版在 Termux 里可能解析不了域名。
- 用户机场：两个订阅（一个 ss/vmess 为主，一个 vless 为主），第二个的证书**已过期**，`nodes.yaml` 里用 `skip_cert_verify: true`。两个订阅都带“剩余流量/套餐到期”伪节点，靠 `exclude_keywords` + 占位 server 过滤。
- 实测（VPN 开着）：并行 3 个探测时 54/98 节点通；并行 10 个会掉到 48。所以 `health.concurrency` 默认 4。
- **输出红线**：mihomo 日志、订阅 YAML、节点名一律**不得原样打印到会话里**（节点名含国家/地区，用户说过有审查）。只能输出计数/分类。sed 的 `[^[:print:]]` 在本机不屏蔽 CJK/emoji，别用它“打码”。
- 杀 mihomo：`pkill -x mihomo` 在本机无效，`pkill -f 'mihomo -d'` 会把当前 shell 一起杀掉；正确做法是把扫描 `/proc/*/cmdline` 的循环写进**脚本文件**再执行（模式串出现在命令行里就会匹配到自己）。杀 aps2api 同理。
- reqwest 的发送阶段错误会带上完整 URL（含 project id），已在 `ExpressClient::redact` 里把 project id / key 打码；任何新加的错误路径都要走它，不然就违反“不回显配置值”。

---

## 11. `-search` 模型尾缀（0.9.0）

- 三形态：原名 / `bypass-<m>` / `<m>-search`；`bypass-<m>-search` → 404（互斥）。`router::split_model_name` 返回 `Split{name,bypass,search}`，`resolve` 返回 `Resolved`。
- 请求：`rewrite::build_request` 在 `ir.search` 时加 `tools: [{"googleSearch": {}}]`（官方 discovery 文档 `Tool.googleSearch`，用户给的参考项目 gzzhongqi/vertex2openai 用 SDK 的 `types.Tool(google_search=...)`，同一件事）。
- 响应：`channels::extract_gemini` 把 `candidates[].groundingMetadata` 变成 `Ev::Grounding(Value)`；OAI 端口转成 `annotations`（`url_citation`，字节偏移→字符偏移，流式在 finish chunk 前单独发一个 delta.annotations），Gemini 端口原样透传。

---

## 9. 踩坑记录（别再踩）

- OpenAI 兼容端点拒 API key（401），express key 只能走原生端点。
- `streamFunctionCallArguments` 只能出现在流式请求上。
- reqwest 0.13 的裸 `rustls` feature 会装 rustls-platform-verifier，在 Termux 裸进程里要 JNI 上下文 → panic。所以 `httpx.rs` 用显式 rustls config + `webpki-roots`，别改回默认。
- `Ev::Finish(String)`：模式匹配里字面量要 `"STOP".into()`；对 `Vec<Ev>` 切片做 `matches!` 要取 `&`，否则 E0508。
- 测试专用访问器要放在 `#[cfg(test)] impl` 里，否则 `-D warnings` 报 dead_code。
- Rust 原始字符串以 `"` 结尾时 `r#"…"#` 会把那个引号吃成分界符 → 用 `serde_json::to_string` 构造。
- `collapse` 的重叠长度按**字节**算（"of the story" 是 12 字节），写断言前先数一遍。
- 配置文件可能是 CRLF 混用；迁移脚本先 `sub(/\r$/, "")`。
- `gh run view --log-failed` 在 run 未完成时只有一行提示，别当成“没错误”。
- reqwest 0.13.4：`tls_backend_preconfigured` 给了 `BuiltRustls` 后，`tls_danger_accept_invalid_certs` 被忽略（client.rs 里 BuiltRustls 原样透传），要跳过证书校验必须自己塞 `ServerCertVerifier`（httpx.rs `NoVerifier`）。另外 `danger_accept_invalid_certs` 已 deprecated，用了会被 `-D warnings` 打死，要用 `tls_danger_accept_invalid_certs`。
- `if let Some(run) = guard.as_mut() { ... *guard = None; }` 编不过（Option<&mut> 临时值活到块尾），要先取出信息再在块外赋值。
- mihomo 的 `listeners[].proxy` 填的必须是 `proxies[].name` 的**原样字符串**；订阅里名字可能带引号/冒号，必须用 YAML 解析器取值，不能用 awk 切字符串。
