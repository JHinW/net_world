# Tailcat 通用 TCP / HTTP / CONNECT 网关执行计划

更新日期：2026-12-19。工作分支：`feature/transport-http-connect`。
基线：`v0.0.4`，commit `4a7c7d0f0fab3ae1aa5743b2a1d33be0213914c7`。

## 目标与边界

在正式 net_world 仓库增加一个可选的本机 HTTP 代理入口，让调用方使用节点标识与目标端口，而不是为每个节点配置 `local:remote` 转发。HTTP 绝对 URL 与 CONNECT 共用协议无关 TCP 拨号接口，底层调用 Tailcat `DialTCPPort`。

本阶段只修改本地源码、测试与本文档；不提交、推送、发布 release，不替换生产 bridge、不重启任一生产服务，不改 lark_bot 应用代码或生产配置，不发送真实业务任务/通知。此前授权过的 Mac 19110 暴露变更不构成本次部署授权。

## 已确定的结构

```text
Python / 其他客户端
  -> 固定 loopback HTTP 网关（如 127.0.0.1:19103，示例，不是既有生产入口）
     -> HTTP absolute-form: http://<tc地址或已注册别名>:19110/path
     -> CONNECT: <tc地址或已注册别名>:port
        -> TCPDialer.DialTCP(context, TransportTarget{Node, Port})
           -> 独立 Tailcat 客户端池 -> DialTCPPort -> 对端已允许的本机 TCP 服务
```

- 网关不是普通 DNS 代理：tc 地址区分大小写，不经 DNS，不转为小写；别名只查私有静态注册表。直接 tc 地址也必须存在于注册表。
- 接收节点仍需允许目标端口（`TAILCAT_SERVE_PORTS`）；取消的是每个 peer 的本地端口映射，不是接收端暴露控制。
- 原 stdin/stdout JSONL、独立 control socket、AppLink、任务快路径、SSH 与 `forward` / `connect` 保持原协议。HTTP 会话不复用 JSONL TCP 流。
- HTTP 保留方法、正文、路径、查询、业务 Authorization 与 Last-Event-ID；传输流式响应并及时 flush SSE。上游 Host 改写为目标端口上的 `127.0.0.1:<port>`，不将 tc capability 或私有别名当作业务虚拟主机名，以兼容节点本地应用的 Host/Origin 校验。
- HTTP 前端只接受 `http` 绝对 URL；HTTPS、SSH、数据库及其他 TCP 协议通过 CONNECT 传输。WebSocket Upgrade 不在 HTTP 前端首版范围，可在 CONNECT 隧道内实现。
- CONNECT 成功返回 200 后只转发双向字节，保留与请求头同时到达的缓冲字节，支持 TCP half-close。没有 HTTP 业务重试或旧协议回退。
- UDP、QUIC、SOCKS5、可远程访问的网关、动态节点注册不在首版范围。

## 本地实现与验收

1. **TCP 核心**：`transport_tcp.go` 与测试。独立、复用、数量有界的 Tailcat 客户端池；候选 DERP 按顺序尝试；遵守整体 context deadline；并发拨号/退出/活动连接清理不关闭仍在使用的会话。
2. **HTTP / CONNECT**：`transport_gateway.go` 与测试。必需独立代理凭据、节点与端口白名单；流式 HTTP/SSE；双向 CONNECT；禁止 DNS/环境代理/自动重定向；剥离 hop-by-hop、Proxy-*、Forwarded/X-Forwarded-*；有限并发、拨号/响应头/空闲超时、排空关闭。
3. **运行时**：`transport_gateway_runtime.go`、运行时测试与 `main.go`。默认关闭；开启时仅绑定 literal loopback IP。配置错误或端口冲突明确失败；网关运行中故障让 bridge 返回错误，而不是静默丢失入口。关闭普通 HTTP 与 hijacked CONNECT 后关闭独立 TCP 客户端池。
4. **验收结果（本地源码阶段）**：基于 v0.0.4 的未修改基线测试通过；新增测试及全量 `go test -count=5 ./...` 通过；`go vet ./...` 通过；`CGO_ENABLED=0` 交叉编译 Windows/amd64 与 macOS/arm64 通过；`gofmt` 与 `git diff --check` 通过。Windows 本机无可用 C 编译器且 `CGO_ENABLED=0`，`go test -race` 无法执行，未声称 race 通过。测试中的 HTTP/TCP 使用真实本机 socket 与可注入 fake dialer，不是生产 Tailcat 跨机验证。为稳定 Windows 重复测试，仅调整现有测试同步（`endpoint_test.go`），不改变 Mesh 协议行为。

## 配置契约（未应用到生产）

| 配置 | 意义 |
| --- | --- |
| `TAILCAT_GATEWAY_LISTEN` / `--gateway-listen` | 留空关闭；开启例 `127.0.0.1:19103`。禁止 `0.0.0.0` 或普通主机名监听。 |
| `TAILCAT_GATEWAY_PEERS` / `--gateway-peers` | `mac=<实际tc地址>,win=<实际tc地址>`；地址仅存于受保护配置，不输出、不进代码示例。 |
| `TAILCAT_GATEWAY_PORTS` / `--gateway-ports` | 必填具体端口列表，例 `19110,22`；不支持 `all` 或隐含全开放。 |
| `TAILCAT_GATEWAY_TOKEN` | 必填至少32字符独立随机 token，仅通过私有环境/配置加载；客户端用 `Proxy-Authorization: Bearer ...`，绝不能复用或转发节点/浏览器/Mesh token。 |

首版客户端池使用每个独立 Tailcat 客户端的临时身份，避免与已运行 daemon 的持久 client key 争抢 DERP/WireGuard 身份。若接收端启用了节点公钥 allowlist，必须另行设计并验证专用身份供应与注册，再部署；不能为了可用性擅自放开接收端 allowlist。当前首版不承诺该场景可直接上线。

默认：64 个活动请求/隧道，32 个 peer 池条目，拨号10秒，响应头15秒，I/O空闲60秒，HTTP请求头64KiB。SSE 应在空闲期限内发送 heartbeat；超时/断流后的事件恢复仍由业务客户端按序列游标处理。

## 后续一：Python lark_bot 对接（单独实施）

保持节点 HTTP 应用协议与 SQLite/SSE 生命周期，不把它塞进 bridge。不要全局移除现有 NodeHTTPClient 的回环/HTTPS与禁用代理安全规则；增加明确、默认关闭的 gateway transport 模式。

首选 `http.client.HTTPConnection` 直接连接固定本机 gateway，把原始 tc 绝对 URL 作为 request target。避免普通 HTTP 库把 tc 主机小写、走 DNS、读取环境代理或在异常中输出 capability。下例只是接口示意，不使用生产凭据，也未改应用：

```python
import http.client
import json

# gateway_token、node_token、tc_address 均来自独立可信配置。
conn = http.client.HTTPConnection("127.0.0.1", 19103, timeout=20)
conn.request("POST", f"http://{tc_address}:19110/node/v1/tasks",
             body=json.dumps(payload).encode("utf-8"),
             headers={"Proxy-Authorization": f"Bearer {gateway_token}",
                      "Authorization": f"Bearer {node_token}",
                      "Content-Type": "application/json"})
response = conn.getresponse()
# 小型普通响应可读取正文；SSE 不使用完整 read()。
conn.close()
```

SSE 独立连接：GET 原事件 URL，增加 Accept: text/event-stream 与 Last-Event-ID，按 `response.readline()` 增量解析完整空行分隔事件，复用现有 `{seq,kind,payload}` 解析与裁剪 snapshot 逻辑。中断只断开连接；取消任务必须调用节点 cancel API。POST 失去响应后查询或重提原稳定 task_id，不能创建新任务或由代理自动重放。

CONNECT 的其他客户端直接连接同一本机 gateway，发送带独立 Proxy-Authorization 的 CONNECT；200 后使用同一个 socket 的二进制协议。TLS 应校验实际服务证书与明确 server name，不能为适配 tc 而禁用证书验证。

Python 集成验收需专门覆盖：tc 原始大小写/长地址；两套 Authorization 分离；SSE 首事件延迟、断流游标恢复；已受理 POST 响应丢失；超时/取消/关闭；网关关闭时停止新提交但保留已受理任务恢复语义。

## 后续二：真实双节点 staging 验收（另行授权）

1. 先核实 Windows 与 Mac 服务监听、接收端端口暴露、身份 allowlist、客户端 SDK 并发行为与专用凭据。不假定存在 19103 或永久端口映射。
2. 在批准环境构建并核验两端新 bridge 的 tag+commit、二进制 SHA256 与 `bridge_release` provenance；先备份二进制、私有配置与启动定义。
3. 无在途任务时逐节点切换；先开接收端应用 API，outbound peer 开关保持空。新增网关端口仅供本机使用，不对 Tailcat/公网额外暴露。
4. 真实 Windows→Mac、Mac→Windows 分别通过 **新通用网关** 测 HTTP 健康、Agent任务、SSE增量、重连、取消、接收端重启恢复与幂等。不得把旧 forward 健康200、旧 Mesh pong 或本机测试代替这些结果。
5. 另测真实 CONNECT 二进制/SSH及TLS证书策略；确认旧 control/AppLink 与九个系统快路径无回归，测并发、资源与超时收敛。
6. 全部相关验收通过后按方向开启 Python gateway transport 和节点 outbound peer；真实通知需单独明确授权。

已知现网证据：此前 Mac 新增19110暴露后，临时旧 forward 的 Win→Mac HTTP health 为200；节点API为404；临时forward已删除，Mac→Win与真实节点Agent/SSE未验收。这是既有网络基线，不是本功能通过。

## 发布、回退与后续扩展

- release tag、提交/推送、安装/重启均另行授权。正式版本构建通过现有 bridge-build 流程，不能只用工作树的开发二进制覆盖生产。
- 回退先关闭 Python 新提交方向开关，保留已受理任务查询/取消到收尾；再关闭 gateway 并恢复备份二进制与配置。不要破坏原 Mesh 通道，也不要为回退撤销此前独立授权的 Mac19110暴露。
- 后续可复用 TCPDialer 增加其他客户端前端；SOCKS5 使用别名绕开长 tc 地址域名长度限制，UDP需独立 datagram 接口与生命周期设计，不能通过 TCP CONNECT 伪装支持。
- 长期再考虑共享 Mesh/Tailcat 身份基础设施、客户端池驱逐/重连、专用稳定客户端公钥、统一指标与证据化压测。首版不通过复用旧 JSONL连接实现这些功能。
