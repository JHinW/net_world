# t3 — 基于 net_world 的远程 agent 控制面（规划稿）

状态：仅规划，未实现任何产品代码。日期：2026-12-23。
本文只落在 `t3/` 目录内；不改 `main.go`、`core/`、`go.mod`、生产 bridge 与生产配置。

## 0. 目标与边界

**目标**：做一个 T3-Code 形态的"远程遥控本机 coding agent"控制面，但把远程接入层整体换成 net_world（MeshBridge）：

- `t3 env` 跑在持有仓库与凭据的机器上，托管 agent 会话并对外提供受认证的 API；
- `t3 edge` 跑在操作者的机器上，提供本机 loopback origin（内嵌 UI + 反向代理），把请求经 mesh 送到 env；
- 同一份 Web UI 有两个传输适配器：`origin`（经 edge，走本机进程，可直连）与 `meshWasm`（浏览器内经 tailcat WASM 拨号）。

**明确不做**：手机 App、公网中继/TLS 终止服务、云身份、guest link、peer link、webhook 转发、SOCKS5/UDP/QUIC、动态节点注册、Electron/Wails 壳、替换生产 bridge。

**范围前提**：只在 mesh/LAN 内可达，不要求公网可达；不需要自建 DERP（tc 地址内嵌 region，浏览器侧 DERP 只是数据路径，不是寻址方式）。

## 1. 已锁定的决策

| 项 | 决策 |
| :-- | :-- |
| 路由模型 | `(tc 地址, 端口)`，与传输无关；tc 地址区分大小写、不经 DNS、不小写化 |
| 认证归属 | env 侧自持：路由视为不可信提示，先验 env 身份，再配对，再发凭据；edge 不持有长期凭据 |
| 第一个 harness | **pi RPC**（`pi --mode rpc`），非 Claude stream-json、非 ACP |
| harness 端口 | 自定义最小端口（session / turn / event / approval / cancel / resume），第一个实现 `pi-rpc`；ACP 等作为后续实现挂在同一端口后 |
| 复用 net_world | `core/bridge.InboundGateway`（`Endpoint=nil`、`SSHMode=off`、只暴露 env 端口）、`bridge.TCPDialer`/`NewTailcatTCPDialer`、`identity.IdentityVault`、`logging.RotateWriter` |
| 代码位置 | `t3/` 独立 Go module，`replace github.com/JHinW/net_world => ../`；不加根 `go.work` |
| 客户端 | 桌面走 edge（打开系统浏览器），浏览器走 WASM 适配器；两者能力**协商**而非假定等价 |
| "直连" | 桌面是否直连必须实测（`Client.DiscoPing` 的 `Endpoint` vs `DERPRegionID`），不得假定 |

## 2. 已核实的事实

标注：`[实测]` = 本机执行验证；`[文档]` = 官方文档；`[源码]` = 仓库/模块缓存阅读。

### 2.1 pi（`@earendil-works/pi-coding-agent`，本机 1.10.0）

- `[实测]` `pi --mode rpc --no-session --offline` 在空临时目录启动成功；`get_state`、`get_commands` 按 `id` 关联返回 `success:true`；stdin 关闭后 exit=0、stderr 无输出、无会话文件、无网络请求。
- `[实测]` 本机默认模型 `qwen3.8-max`（provider `qwen-token-plan`，1M 上下文，reasoning 开启，thinking=medium）。
- `[实测]` `get_commands` 返回用户级扩展命令 `websearch`/`curator`/`google-account`/`search`（npm 包 `pi-web-access`）与内建 `llama`、`mcp`；空目录也加载，说明扩展面是全局的，不受项目信任约束。
- `[实测]` 文档的 Model 对象落后于本机：实现多出 `type`、`compat`、`thinkingLevelMap`、`inputLimits` 字段。**文档是 latest，实现以本机为准。**
- `[文档]` RPC 定位是"language-independent integrations, process isolation, IDEs, and custom user interfaces"；四类记录：stdin 命令、stdout `response`、stdout 会话事件、双向 Extension UI 记录。
- `[文档]` 分帧：严格 JSONL，只按 LF 切（可去前置 CR）；**不得**使用会把 U+2028/U+2029 当边界的行读取器（Node `readline` 不安全）；stdout 只放协议记录，日志走 stderr；必须持续读 stdout，否则会背压卡住进程。
- `[文档]` `prompt` 的响应只表示"已受理/入队/被处理"（`data.disposition` = `started`/`queued`/`handled`），**不代表完成**；`agent_end` 只结束一次底层运行，`agent_settled` 才表示不会再自动继续（重试、溢出恢复、压缩、steer、follow-up 都可能在 `agent_end` 之后）。要在发 prompt 前先订阅事件。
- `[文档]` 坏 JSON 返回无 id 的 `{"type":"response","command":"parse","success":false,...}`；受理后的失败只出现在事件/消息流里，不会再回一个同 id 的 response。
- `[文档]` 关停：关闭 stdin 请求有序关停（会等在途工作，给它时间）；SIGTERM/SIGHUP 同样有序；关停开始后再一个信号立即退出；stdin EOF 与 SIGTERM 同时发是安全的。
- `[文档]` 命令集：`prompt`（含 `images`、`streamingBehavior`）、`steer`、`follow_up`、`abort`、`clear_queue`、`new_session`（可带 `parentSession`）、`switch_session`、`fork`（按 `entryId`）、`clone`、`get_fork_messages`、`get_entries`（`since` 游标）、`get_tree`、`get_state`、`get_messages`、`get_last_assistant_text`、`set_session_name`、`set_model`/`cycle_model`/`get_available_models`、`set_thinking_level`/`cycle_thinking_level`/`get_available_thinking_levels`、`set_steering_mode`/`set_follow_up_mode`（`all`/`one-at-a-time`，默认 `one-at-a-time`）、`compact`（可带 `customInstructions`）、`set_auto_compaction`、`set_auto_retry`、`abort_retry`、`bash`/`abort_bash`、`get_session_stats`、`export_html`、`get_commands`。
- `[文档]` **断线续传**：会话是只追加的 entry 树，id 稳定；`get_entries(since=<entryId>)` 只返回其后的条目并带 `leafId`，文档明确该游标跨客户端重启有效；`get_entries` 含压缩前历史与被放弃的分支，`get_messages` 不含。
- `[文档]` 流式期间再发 `prompt` 必须给 `streamingBehavior`（`steer`/`followUp`），否则报错；扩展命令（`/name`）即使在流式中也会**立即执行**；skill 命令与 prompt 模板会被展开。
- `[文档]` `bash` 命令立即执行，输出以 `bash_execution_update`（带命令 id）流式返回，响应含 `output`/`exitCode`/`cancelled`/`truncated`/`fullOutputPath`；**输出在下一次 prompt 才进入模型上下文**（除非 `excludeFromContext`）。
- `[文档]` `get_session_stats` 给 tokens、cost 与 `contextUsage{tokens,contextWindow,percent}`（无模型时省略；压缩后 `tokens`/`percent` 为 null）。
- `[文档]` `get_commands` 的 `source` = `extension`/`prompt`/`skill`，`sourceInfo` 含 `path`/`source`/`scope(user|project|temporary)`/`origin(top-level|package)`/`baseDir`；内建 TUI 命令不在其中，且经 `prompt` 发送也不会执行。
- `[文档]` 事件集：`agent_start`/`agent_end(messages,willRetry)`/`agent_settled(aborted)`、`turn_start`/`turn_end(message,toolResults)`、`message_start`/`message_update(usage,assistantMessageEvent)`/`message_end`、`tool_execution_start|update(partialResult)|end(result,isError,durationMs)`（按 `toolCallId` 关联）、`queue_update(steering,followUp)`、`entry_appended`、`session_info_changed(name)`、`thinking_level_changed(level)`、`compaction_start(reason=manual|threshold|overflow)`/`compaction_end`、`auto_retry_start(attempt,maxAttempts,delayMs,errorMessage)`/`auto_retry_end(success,attempt,finalError)`、`summarization_retry_*`；RPC 独有 `bash_execution_update`、`extension_error(extensionPath,event,error)`。
- `[文档]` `message_update` 是**纯增量**（去掉了累积 `partial` 快照）；用 `contentIndex` 定位块，delta 用于实时显示，最终以 `text_end`/`thinking_end`/`toolcall_end`/`message_end` 的权威内容覆盖；顶层 `usage` 是该次回复的累积用量，流式期间可能一直为 0。
- `[文档]` Extension UI：对话框方法 `select`/`confirm`/`input`/`editor` 发 `extension_ui_request`（含 `id`、`method`，可带 `timeout` 由 agent 侧自动按默认值结算）并阻塞，直到 stdin 收到同 id 的 `extension_ui_response`（`value` / `confirmed` / `cancelled`）；`notify`/`setStatus`/`setWidget`/`setTitle`/`set_editor_text` 为单向。RPC 下 `ctx.mode==="rpc"`、`ctx.hasUI===true`；`custom()`、终端输入、主题切换等不可用。
- `[文档]` 安全模型：Pi **不会在每次工具调用前征求批准**；RPC 命令表里也没有任何 approve/deny 命令。控制手段是工具白名单 + 项目信任 + 扩展。文档明确"看 transcript、用项目信任、复核 diff 都不构成安全边界"，边界来自 OS 层隔离、最小权限、窄凭据、限制网络。
- `[文档]` 项目信任保护：`.pi/settings.json`、`.pi/mcp.json`、`.pi/extensions|skills|prompts|themes`、`.pi/SYSTEM.md`/`.pi/APPEND_SYSTEM.md`、项目 `.agents/skills`；裸 `.pi` 目录不需要信任；信任**不限制**工具调用可达范围；`AGENTS.override.md`/`AGENTS.md`/`CLAUDE.md` **不受信任约束**（除非 `-nc`）；项目 `sessionDir` 设置在信任判定之前就被读取。
- `[文档]` 信任判定顺序：`--approve`/`--no-approve` → 用户级/命令行扩展的 `project_trust` 事件（第一个返回 yes/no 的扩展拥有决定权）→ `~/.pi/agent/trust.json` 的保存决定（规范路径，取最近的祖先）→ 全局 `defaultProjectTrust`（默认 `"ask"`）。**print/JSON/RPC 无法弹信任提示**：无覆盖、无扩展决定、无保存决定时，`"always"` 加载受保护资源，`"ask"`/`"never"` 跳过。
- `[文档]` 工具：默认启用 `read`/`bash`/`edit`/`write`，`grep`/`find`/`ls` 默认关闭；`--tools` 纯名字是整体替换，`+name`/`-name` 是在默认集上增删，两者不能混用；MCP 工具除非条目以 `mcp__` 开头，否则不受 `--tools` 影响，需 `--exclude-tools 'mcp__*'` 或 `--no-mcp`；`-ne/--no-extensions` 关掉发现/配置/内建扩展，但显式 `-e` 仍会加载。
- `[文档]` 会话参数约束：`--fork` 不能与 `--session`/`--continue`/`--resume`/`--no-session` 同用；`--session-id` 不能与 `--session`/`--continue`/`--resume` 同用，但可与 `--fork` 同用；ID 允许字母数字与 `._-`，必须以字母或数字开头结尾。
- `[文档]` 凭据：`pi auth print-api-key` / `print-bearer-token` 把密钥写到 stdout，`auth check --credentials` 也会输出；`pi auth check --json` 只给 ready/not_ready/invalid。扩展在 Pi 进程内执行。文档提醒导出/分享会话前先审阅，会话可能含 prompt、工具参数、文件内容、凭据。
- `[文档]` `--offline` / `PI_OFFLINE=1` 关闭启动期网络动作（含模型目录刷新）。
- `[实测]` 本机状态目录（仅列名，未读内容）：`~/.pi/agent/{auth.json,trust.json,settings.json,models.json,models-store.json,sessions/,install/,npm/,bin/,web-search-cache/}`。

### 2.2 net_world / tailcat

- `[源码]` `core/bridge/inbound.go`：`InboundGateway` 按 region 起一个 `tailcat.Server`；`OnTCP` 路由为 `BridgeEndpointPort(19101)` → `Endpoint.HandleConn`、`LocalPort` → 代理到 `127.0.0.1:<port>`、`22` → 内建 SSH 或本地代理、其余按 `TAILCAT_SERVE_PORTS` 决定；`parseServedPorts` 总会加上 `LocalPort` 与 `19101`。
- `[源码]` `core/bridge/app.go`：`RunBridge` 拒绝 `localPort == BridgeEndpointPort`。
- `[源码]` `core/bridge/transport_tcp.go`：`TransportTarget{Node,Port}`（原始 tc 地址，区分大小写）；`TCPDialer` 接口；`NewTailcatTCPDialer(vault, maxPeers)` 为有界、不驱逐的池，每个候选用临时身份，**从不加载 daemon 的持久 client key**，保留 half-close。
- `[源码]` `core/bridge/transport_relay.go`：默认 64 条活动连接、拨号 10s、空闲 60s。
- `[源码]` `doc/transport_gateway_plan.md`：loopback HTTP/CONNECT 网关无本机认证（"loopback 不是用户隔离"）；HTTP 前端首版不含 WebSocket Upgrade；接收端 nodekey allowlist + 专用身份供应**未达可上线状态**；不得为可用性擅自放开接收端 allowlist。
- `[源码]` `web/transport.js` + `web/main_js.go`：浏览器侧 `netWorldDial/Read/Write/Close/ReleasePeer`；需要安全上下文（HTTPS 或 `http://localhost`）与 `crypto.randomUUID`；8 peer、32 并发流、30s 拨号、≤8 个 DERP 候选、每页临时身份；请求/事件帧 1 MiB（非事件帧 32 MiB）。
- `[源码]` tailcat：`ConnInfo` 内嵌 region 时 `Expand` 直接返回、不拉 derpmap；DERP 只做引导，magicsock 会在可能时升级为点对点直连；`Client.DiscoPing` 报告 `Endpoint`（直连）或 `DERPRegionID`（中继）；js/wasm 无 UDP，浏览器只能走 DERP-over-WebSocket。
- `[源码]` `core/identity`：`IdentityVault`、`ParseCandidateAddrs`、`DialWithFailover`、`LoadAllowedClientKeys`、`TrimDERPRegion`；`core/framing` 提供 JSONL 边界/上限/版本/统计（可复用，使用前先核 API）；`core/logging.RotateWriter`。

### 2.3 T3 参考（只取形态，不取云能力）

- 客户端↔environment 走 HTTP + WebSocket；direct / Tailscale / SSH / T3 Connect 只是"到达方式"；认证由 environment 拥有（配对、作用域会话、WS ticket、每 RPC 作用域）。
- 路由是不可信提示：发凭据前先确认该路由确实是预期的 environment；不得把 HTTPS 配对的令牌降级到明文 HTTP；不得回退到 loopback。
- 连接监督者是唯一重试拥有者；更好的路由可在活动会话旁并行建立。
- T3 Connect 的可信中继能力（bootstrap、environment link、guest link、webhook 转发、云身份）在 net_world 上没有对应物，属范围外。

## 3. 架构

```text
[浏览器 UI] --origin(HTTP/WS)--> [t3 edge 127.0.0.1:<port>] --TailcatTCPDialer--> [mesh] --> [t3 env :<envPort>]
[浏览器 UI] --meshWasm(tailcat TCP)--------------------------------------------------------> [t3 env :<envPort>]
                                                                                                |
                                                                                    pi --mode rpc (stdio)
                                                                                                |
                                                                                      工作区 / 仓库 / 凭据
```

- **env**：复用 `InboundGateway`（`Endpoint=nil`、`SSHMode=off`、`ServePortsSpec` 只含 env 端口，端口不得为 19101/19100）；其上跑我们的 HTTP+WS API；每个会话对应一个 `pi --mode rpc` 子进程。
- **edge**：本机 loopback origin，静态托管内嵌 UI，并把 `/api`、`/ws` 经 `NewTailcatTCPDialer` 反向代理到 env。edge 是"哑代理"：不落盘凭据，不解释业务语义。**不使用** transport gateway 的 HTTP 前端（无本机认证、且首版不含 WS Upgrade）。
- **UI**：一份代码两个传输适配器；能力协商（是否中继、帧上限、是否支持某交互），不假定等价。
- **认证（env 侧）**：
  1. 未认证 `GET /identity` 返回 env id 与长期密钥指纹；
  2. 客户端核对指纹与配对时记录的一致，才继续（路由不可信）；
  3. 一次性配对码（env 控制台打印）换取会话；
  4. 会话作用域化；WS 用短时效 ticket；每类 RPC 有作用域；
  5. 断线重连只重连，不降级、不回退 loopback、不重放已受理的写操作。
- **续传**：客户端重连携带最后看到的 pi entry id；env 用 `get_entries(since)` 补齐并用 `get_state` 告知是否仍在流式/`pendingMessageCount`。**不引入第二套会话生命周期**：会话身份以 pi 的 `sessionId`/`sessionFile` 为准。

## 4. harness：pi RPC 适配（`internal/agent/pirpc`）

### 4.1 进程与分帧

- 启动（严格档示例）：`pi --mode rpc --no-session?/--session-id <id> --name <name> --tools <allowlist> -ne -e <t3 审批扩展> --no-mcp --offline`；档位不同参数不同（见 4.4）。
- 读 stdout 用只按 LF 切的字节流解码器；单帧上限要显式调大（图片是 base64），CRLF 容忍，**不得**把 U+2028/U+2029 当边界；必须持续读（否则背压卡住 pi）；stderr 只进日志，不当协议解析。
- 命令带唯一 `id`，按 id 关联，不依赖返回顺序；坏 JSON 会得到无 id 的 `parse` 响应，客户端要能识别。
- 关停：先关 stdin，等有序退出，超时再信号；SIGTERM/SIGHUP 也走有序关停；二次信号立即退出。子进程意外退出、启动失败、stderr 诊断、自身 deadline 都要处理。
- 防御式解析：忽略未知事件类型与未知字段；命令按探测结果启用（未知命令返回 `success:false`）；`t3 doctor` 记录实测 pi 版本与能力探测结果，钉住测过的版本区间。

### 4.2 事件归一化与 turn 边界

- 我们的对外事件 = 薄封装（`seq` + `sessionId` + pi 原样载荷），尽量不重命名、不丢字段。
- `message_update` 按 `contentIndex` 累积 delta 用于实时显示，收到 `text_end`/`thinking_end`/`toolcall_end`/`message_end` 时用权威内容覆盖；压缩、重试、队列事件原样透出。
- **turn 结束以 `agent_settled` 为准**（带 `aborted`），`agent_end` 不算结束；UI 的"忙/闲"以 `get_state.isStreaming` + `agent_settled` 判定。
- 订阅先于 `prompt`，避免漏掉快速完成的事件。

### 4.3 控制语义

- 流式中再发消息必须显式选 `steer` 或 `followUp`（否则 pi 报错）——API 层就要建模，不让客户端踩坑；扩展命令不允许走 `steer`/`follow_up`。
- 取消：`clear_queue`（取回被清掉的文本）+ `abort`（等 idle 后才响应）；重试中另有 `abort_retry`；`bash` 有 `abort_bash`。
- 分叉/检查点：`fork(entryId)`、`clone`、`get_tree`、`get_fork_messages`。
- 重放只渲染**活动分支**：`get_entries` 含被放弃分支与压缩前历史，必须沿 `parentId` 链取到 `leafId` 的路径，否则会把废弃分支画出来。

### 4.4 审批闸门（我们必须自建）

pi 内置没有逐次审批，所以：

- 随 env 发一个 pi 扩展，拦截工具调用，用 `ctx.ui.confirm`/`select` 提问；RPC 下它变成 `extension_ui_request`，env 转给远端，答案写回 `extension_ui_response`。
- **fail-closed**：超时、客户端断线、env 重启一律回 `cancelled:true`（`confirm` 得到 false = 拒绝），绝不自动放行；不依赖 agent 侧 `timeout` 的默认值。
- 远程默认**不暴露** RPC 的 `bash` 命令；若暴露，必须走同一闸门。
- 远程 prompt 若以 `/` 开头，按 `get_commands` 的 `source`/`scope`/`origin` 过白名单；默认拒绝内建 `mcp` 以及会改配置或触碰账号的扩展命令（本机已实测存在 `/mcp`、`/google-account`）。
- **前置未验证项**：扩展的 `tool_call` 钩子能否拦截并**拒绝**一次工具调用（`extension_error` 示例里事件名为 `tool_call`，仅是线索）。P0 必须先验证，否则闸门方案要换。

### 4.5 档位（profile），不是一个全局默认

| 档位 | 扩展 | 工具 | MCP | 用途 |
| :-- | :-- | :-- | :-- | :-- |
| `strict` | `-ne` + 仅 t3 审批扩展 | 只读集（`read,grep,find,ls`） | `--no-mcp` | 远程默认档 |
| `user` | 用户扩展 + t3 审批扩展 | 按用户配置，写/bash 需闸门 | 按用户配置 | 明确开启后使用 |

### 4.6 信任、凭据、隔离

- **复用 pi 的信任拥有者**（`~/.pi/agent/trust.json` + `defaultProjectTrust`）：t3 扩展**不接管** `project_trust` 事件，不另建信任库；远端发起的会话**绝不代传** `--approve`；无保存决定时保持默认（RPC 下等于跳过受保护资源）。
- 注意 `AGENTS.md`/`CLAUDE.md` 不受信任约束（必要时 `-nc`），且项目 `sessionDir` 在信任判定前被读取——因此工作区路径必须由 env 侧白名单决定，不能由远端任意指定。
- 凭据：`pi auth print-*` / `auth check --credentials` 永不暴露给远端；env 不把非协议子进程的 stdout 透给远端；`export_html` 默认对远端关闭；事件流与会话内容按"可能含凭据"对待。
- 隔离：文档明确边界来自 OS 隔离。远程可驱动会话的隔离姿态（专用 OS 用户 / 容器 / 当前用户）是 P1 必须先定的设计项，不是脚注。
- 网络：`--offline` 只关启动期动作；模型调用与扩展自身联网不受它管，若要"只允许模型 provider 出网"，得靠 OS 层网络策略。

## 5. 目录结构（`t3/`，独立 module）

```text
t3/
├── PLAN.md                     # 本文
├── go.mod                      # module github.com/JHinW/net_world/t3；replace ../ 
├── cmd/t3/main.go              # env | edge | pair | doctor | version
├── internal/
│   ├── domain/                 # session / turn / event / approval / cursor（纯类型与规则）
│   ├── agent/
│   │   ├── port.go             # harness 端口：session/turn/event/approval/cancel/resume
│   │   └── pirpc/              # 进程、分帧、id 关联、事件归一化、档位与策略
│   ├── approval/               # 闸门策略、超时与 fail-closed 结算
│   ├── env/                    # env 编排：工作区白名单、进程生命周期、并发
│   ├── auth/                   # identity、配对、会话、WS ticket、作用域
│   ├── store/                  # 会话注册表（以 pi sessionId/sessionFile 为键）
│   ├── api/                    # env 侧 HTTP + WS
│   ├── meshin/                 # 复用 core/bridge InboundGateway（Endpoint=nil、SSH off）
│   ├── edge/                   # loopback origin + 经 TailcatTCPDialer 的反向代理
│   ├── config/
│   └── logging/                # 复用 core/logging RotateWriter
├── extensions/
│   └── t3-approval-gate.ts     # pi 扩展：工具调用 → ctx.ui.confirm
├── ui/                         # Vite + React；src/transport/{origin.ts,meshWasm.ts}
├── scripts/                    # P0 探测、构建、e2e
└── docs/verification/          # 探测与验收证据（命令 + 输出，隐去 tc 地址与令牌）
```

## 6. 分阶段实施

### P0 — 只读探测与证据（不写产品代码）

- **pi RPC 探测**（不发 prompt，不产生模型费用）：在 1.10.0 上逐条发 `get_entries`、`get_tree`、`get_fork_messages`、`get_session_stats`、`get_messages`、`get_available_models`、`get_available_thinking_levels`、`set_session_name`，再加一条未知命令与一行坏 JSON，记录存在性与错误形状。
- **审批可行性**：`-e` 挂最小扩展发 `ctx.ui.confirm`，确认 RPC 下收到 `extension_ui_request`；验证 `tool_call` 钩子能否拦截并拒绝一次调用。
- **分帧与关停**：>64KiB 帧、含 U+2028 的字符串、stdout 背压；stdin EOF / SIGTERM 的退出时延、是否等待在途工作、二次信号行为。
- **续传**：同一 session 记 `leafId`，重连后 `get_entries(since)` 是否严格增量。
- **传输探测**：桌面直连 vs 中继（`DiscoPing` 的 `Endpoint`）；30 分钟长流；断网/DERP 候选变化后的重连；未配对访问返回 401；第二台 LAN 机器的浏览器连接（**注意安全上下文约束**：非 localhost 的普通局域网 HTTP 不满足 WASM 传输要求）；接收端 allowlist + 专用身份可行性。
- 产出：`scripts/` 探测脚本 + `docs/verification/*.md`（实测数字与结论）。

### P1 — env 核心（loopback-only，`pi-rpc`，严格档）

- `domain` / `agent.port` / `agent.pirpc` / `approval` / `env` / `auth` / `store` / `api` / `meshin`。
- 单工作区、严格档、只读工具集、审批闸门 fail-closed、配对与作用域、事件流 + entry 游标续传。
- 验收用 CLI/curl，不做 UI。并发、超时、进程崩溃后按 `--session` 恢复。

### P2 — edge + UI（origin 传输）

- edge loopback origin：内嵌 UI + `/api`、`/ws` 反向代理；打开系统浏览器。
- UI：会话列表、transcript（含活动分支过滤）、流式增量、审批弹窗、取消/steer/follow-up、用量与上下文占用、压缩/重试提示。

### P3 — WASM 传输（需先定 HTTPS 来源托管）

- `meshWasm` 适配器；能力协商；实测中继延迟；遵守 8 peer / 32 流 / 30s 拨号 / 帧上限。

### P4 — 检查点、第二 harness、多环境

- 分叉/clone/树的可视化；ACP 或 Claude 适配器挂同一端口；多 env；统一指标。

## 7. 验收与证据规则

- 旧 forward 的 health 200、旧 Mesh pong、本机单测**都不能**冒充跨节点验收。
- 桌面"直连"必须实测，不得推断；两节点都要各自出结论。
- 生产 bridge 不得被工作树开发二进制覆盖；发布/回退走既有流程；不在未授权时提交、推送、发布、部署、重启或改生产配置。
- tc 地址、节点令牌、凭据只放受保护配置，不进代码示例、日志、文档、证据文件。
- 不为可用性擅自放开接收端 nodekey allowlist。

## 8. 风险与未验证项

| 项 | 状态 | 影响 |
| :-- | :-- | :-- |
| 扩展 `tool_call` 能否拦截/拒绝调用 | 未验证 | 审批闸门方案成立与否 |
| pi 协议无版本字段、文档落后于实现 | 已观察到 | 客户端必须防御式解析 + 钉版本 |
| 浏览器 WASM 需安全上下文 | 已知 | 第二台 LAN 机器需 HTTPS 来源托管决策（P3） |
| 接收端 allowlist + 专用身份 | 未达可上线 | 真实双节点验收前必须解决 |
| 浏览器只能走 DERP 中继 | 已知 | 延迟与帧上限需实测，UI 需按中继档位退化 |
| 扩展命令可被远端 prompt 立即触发 | 已实测 | 必须有命令白名单 |
| 项目 `sessionDir` 在信任前被读 | 已知 | 工作区路径必须 env 侧白名单 |
| pi 子进程崩溃/重启后的会话恢复 | 未验证 | 依赖会话文件 + `--session` 恢复 |
| 单 env 多会话并发与资源上限 | 未验证 | P1 定并发与配额 |

## 9. 待确认

1. **隔离姿态**（P1 前必须定）：远程可驱动会话用专用 OS 用户/容器，还是当前用户？默认建议：至少专用用户或容器。
2. **审批强度**：默认建议 fail-closed，且默认拒绝远端调用 `/…` 扩展命令与 RPC `bash`。
3. **是否先核查 Pi Roam / Pi Durable** 能否跑在自己的 mesh/LAN 上；若能，可能少造一半生命周期；若必须走 Radius/公网，则 t3 的差异点正是 net_world 传输 + 不经云。默认建议：P1 开工前先核查一次。
4. 历史遗留待确认：独立 module + `replace`（默认建议）；edge 打开系统浏览器、不做 Electron/Wails（默认建议）。
5. 仓库规则 5 要求设计前读 `doc/business_skeleton.md`，但该文件当前不存在；本规划引入了新的领域角色，建议由你决定是否用 `business-skeleton` 技能补齐，本文不擅自创建或修改它。

## 10. 来源

- pi：[RPC Mode](https://docs.earendil.com/pi/latest/rpc)、[RPC Commands](https://docs.earendil.com/pi/latest/rpc-commands)、[JSON Event Stream](https://docs.earendil.com/pi/latest/json)、[RPC Extension UI](https://docs.earendil.com/pi/latest/rpc-extension-ui)、[Command Line](https://docs.earendil.com/pi/latest/cli)、[Security](https://docs.earendil.com/pi/latest/security)、[SDK](https://docs.earendil.com/pi/latest/sdk)、[pi.dev](https://pi.dev)、[earendil-works/pi](https://github.com/earendil-works/pi)
- Claude Code（对照用）：[CLI reference](https://code.claude.com/docs/en/cli-reference)、[Headless](https://code.claude.com/docs/en/headless.md)
- ACP：[agentclientprotocol.com](https://agentclientprotocol.com)、[claude-agent-acp](https://github.com/agentclientprotocol/claude-agent-acp)
- 本仓库：`README.md`、`doc/transport_gateway_plan.md`、`core/bridge/{app,inbound,endpoint,transport_tcp,transport_relay}.go`、`core/identity/identity.go`、`web/transport.js`、`web/main_js.go`
