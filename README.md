# net_world (MeshBridge)

基于 [tailcat](https://github.com/tailscale/tailcat) 构建的轻量级点对点 Mesh 网关与命令行工具，提供单进程入站/出站多路复用、端口转发、SSH 接入与自定义 `.env` 配置文件启动能力。

## 环境要求

- **Go >= 1.27.4**。当前依赖 Tailcat `v0.8.0`，详见 [go.mod](go.mod)。

## 快速开始

### 1. 编译与测试

```bash
# 编译二进制
go build -o net_world .

# 运行单元测试
go test -v ./...
```

### 2. 从自定义配置文件启动

```bash
# 复制环境变量模板并按需修改
cp .env.example .env.custom

# 使用自定义环境文件启动网关（默认端口 19100，内置 SSH 需配置授权公钥）
./net_world --env-file=.env.custom

# 也可通过环境变量指定配置文件
TAILCAT_ENV_FILE=.env.custom ./net_world
```

> 内置 SSH 默认在缺少授权公钥时关闭。需要 SSH 时请配置 `.mesh/authorized_keys` 或 `TAILCAT_SSH_AUTHORIZED_KEYS`。

> 命令行参数优先级高于环境变量与 `.env` 文件中的配置，可用于临时覆盖（例如 `./net_world --env-file=.env.custom --verbose bridge 29100`）。

### 3. 直接启动（无配置文件）

```bash
# 默认等价于 `bridge 19100`
./net_world

# 查看帮助
./net_world --help
```

## 子命令说明

| 子命令 | 用法 | 说明 |
| :--- | :--- | :--- |
| `bridge`（默认） | `net_world [flags] [bridge [port]]` | 启动统一单进程网关：后台启动入站服务（默认 `19100`，启用 SSH 时另开放 `22`），并在 `stdin/stdout` 运行出站多路复用器 |
| `ssh` | `net_world [flags] ssh [-p <port>] [user@]<tc-addr> [command [args...]]` | 通过 Tailcat 连接目标节点 SSH（默认端口 `22`） |
| `ssh-config` | `net_world [flags] ssh-config [--write] [<alias>] [user@]<tc-addr>` | 生成 VS Code Remote - SSH / OpenSSH 所需的 `Host` 配置块，支持 `--write` 幂等写入 `~/.ssh/config` |
| `vscode` | `net_world [flags] vscode [<alias>] [user@]<tc-addr> [remote-path]` | 自动配置 `~/.ssh/config` 并直接拉起本地 VS Code 连接远端主机与目录 |
| `connect` | `net_world [flags] connect <tc-addr> [port\|ip:port]` | 将 `stdin/stdout` 透传到目标节点指定端口（默认 `22`）；支持简写 `net_world <tc-addr> [port]` |
| `forward` | `net_world [flags] forward [--bind=127.0.0.1] <tc-addr> <[local:]remote-port> [...]` | 将远端节点端口转发到本地 TCP 端口 |
| `genkey` | `net_world [flags] genkey [--client] [--fixed-region] [--force]` | 生成服务端密钥（输出 `tc...` 地址）或客户端密钥（`--client`，输出 `nodekey:...`） |
| `parse` | `net_world [flags] parse <tc-addr>` | 解析 `tc` 地址并输出 JSON 元信息 |
| `version` | `net_world version` / `--version` | 输出构建版本，默认 `v0.0.0-dev`，可通过 `-ldflags "-X main.buildVersion=..."` 注入 |

## 命令行参数（Flags）

| 参数 | 说明 |
| :--- | :--- |
| `--env-file=<path>` | 从自定义 `.env` 文件加载环境变量 |
| `--key=<path\|name>` | 服务端密钥路径或名称（未指定 `--client-key` 时也作为客户端密钥回退） |
| `--client-key=<path\|name>` | 客户端身份密钥路径或名称 |
| `--addr-file=<path\|tcp:host:port>` | 将活跃服务端 `tc` 地址写入本地文件或发送到指定 TCP 端点 |
| `--serve-ports=<ports\|range\|all>` | 额外暴露的本地 TCP 端口（支持逗号分隔、端口范围如 `8000-8010` 或 `all`） |
| `--control-port=<port>` | 供外部进程连接的本机 JSONL 控制端口，默认关闭 |
| `--gateway-listen=<loopback:port>` | 本机 HTTP/CONNECT 代理，默认关闭。启用时需指定节点和允许访问的端口，本机代理无独立认证 |
| `--gateway-ports=<ports>` | HTTP/CONNECT 允许访问的远端端口，逗号分隔 |
| `--log-file=<path>` | 追加写入日志文件并自动轮转 |
| `--log-max-bytes=<n>` | 日志轮转阈值，默认 5242880 字节 |
| `--log-backups=<n>` | 保留的轮转日志数，默认 3 |
| `--gateway-peers=<alias=tc,...>` | 节点别名注册表（或 `TAILCAT_GATEWAY_PEERS`），HTTP/CONNECT 网关与端口转发共用；地址区分大小写，不经 DNS |
| `--relay-map=<listen=peer:port,...>` | 协议无关的 TCP 端口转发（或 `TAILCAT_RELAY_MAP`），默认关闭；仅绑定 literal loopback IP，例如 `127.0.0.1:15432=win:5432` |
| `--ssh-mode=<builtin\|local\|off>` | 入站 22 端口的 SSH 服务模式（默认：`builtin`） |
| `--ssh-authorized-keys=<sources>` | 允许的 SSH 公钥来源（逗号分隔的 `authorized_keys` 路径、公钥字符串或 `user@github`） |
| `--allow=<nodekeys>` | 未配置时不限制节点公钥。配置后仅允许白名单内的客户端（逗号分隔的 `nodekey:...`） |
| `--derpmap-url=<url>` | 自定义 DERP Map URL |
| `--bind=<ip>` | `forward` 子命令的本地绑定 IP（默认：`127.0.0.1`） |
| `-p, --port=<port\|ip:port>` | `ssh` / `ssh-config` / `vscode` 子命令的目标端口（默认：`22`） |
| `-i, --identity=<ssh-private-key>` | `ssh` / `ssh-config` / `vscode` 子命令使用的私钥路径（默认自动探测 `.mesh/ssh_id_ed25519`） |
| `-w, --write` | `ssh-config` 子命令：将生成的 `Host` 配置块幂等写入 `~/.ssh/config` |
| `--ssh-config=<path>` | `ssh-config` / `vscode` 子命令：自定义 SSH 配置文件路径（默认：`~/.ssh/config`） |
| `-v, --verbose` | 输出详细运行日志 |
| `--client` / `--fixed-region` / `-f, --force` | `genkey` 子命令选项 |

## 端口转发（relay）

`--relay-map` 让 bridge 常驻监听本机 loopback 端口，把原始 TCP 字节流转发到远端节点的指定端口。转发与协议无关：远端端口上运行 HTTP、数据库、SSH 或其他服务都可以，本机客户端无需任何代理协议。

```bash
# 接收端（win）需先暴露目标端口
TAILCAT_SERVE_PORTS=5432 ./net_world bridge

# 发起端（mac）：本机 15432 -> win 的 5432
./net_world --gateway-peers="win=${WIN_TC:?请先设置 Windows 节点的 tc 地址}" \
  --relay-map=127.0.0.1:15432=win:5432 bridge

# 之后本机任意客户端直接连 127.0.0.1:15432
psql -h 127.0.0.1 -p 15432
```

约束：监听地址必须是 literal loopback IP（`127.0.0.1` 或 `[::1]`），仅本机进程可用，无独立 token；目标别名必须存在于 `--gateway-peers` 注册表；接收端必须已暴露目标端口。默认最多 64 条活动连接、拨号 10 秒、空闲 60 秒。

HTTP/CONNECT 网关和 relay 各自管理 TCP 客户端。某个候选地址连续拨号失败至少 3 次且没有活动流时，后续拨号会在进行中的调用结束后重建客户端。节点重启可能中断已有连接，应用需自行重连。

## 双节点滚动升级

[`scripts/online_upgrade.sh`](scripts/online_upgrade.sh) 用于已有的 macOS arm64 和 Windows amd64 双节点部署。默认只解析本地 Git 提交并打印计划，不构建、不连接远端。`--apply` 从指定提交的快照构建两端程序，不包含工作区改动。

```bash
scripts/online_upgrade.sh --ref HEAD
# 核对下方部署配置后，使用预演输出的提交 SHA 执行
scripts/online_upgrade.sh --apply --ref "${COMMIT_SHA:?请指定已核对的提交}"
```

- Mac 端需要 zsh、Go、launchd 服务、SSH 与 Tailcat 密钥。核对 `LARK`、`MAC_BIN`、`MAC_LABEL` 和 `REMOTE_PS`。Windows 地址默认取自 `$LARK/.env` 的 `TAILCAT_GATEWAY_PEERS` 中的 `win`，可用 `WIN_HOST=user@tc...` 覆盖 SFTP 目标。
- Windows 端需要已登录的任务用户、计划任务 `WIN_TASK`、持久化节点密钥和控制端口（探测默认使用 19102）。`WIN_DIR` 应位于 SFTP 起始目录 `.mesh` 下。两端使用的 `remote_ps.py`、`bridge_build.py` 和 Python 维护模块由外部 lark_bot 部署提供。
- Windows 独立任务先备份程序，再安装并从控制端口核对运行版本。安装或启动失败会在本机恢复备份。Mac 收到就绪状态后才重启，并通过 `PROBE_ADDR`（默认 `127.0.0.1:29110`）访问 Windows HTTP 服务的根路径。需在 60 秒内连续 5 次收到完整的 2xx 或 3xx 响应。
- 探测失败时 Mac 恢复 `.prev` 并请求 Windows 回滚。Windows 就绪后 300 秒内未收到确认也会自行回滚。若最终确认状态不明，请先核对 `WIN_DIR\upgrade.log` 和两端版本再重试。

本地模拟测试可运行 `zsh scripts/test_online_upgrade.zsh` 和 `pwsh -NoProfile -File scripts/test_online_upgrade.ps1`（Unix，PowerShell 7.4+）。

## 环境变量

常用配置示例见 [`.env.example`](.env.example)：

| 变量名 | 对应参数 / 说明 |
| :--- | :--- |
| `TAILCAT_ENV_FILE` | 同 `--env-file` |
| `TAILCAT_BRIDGE_PORT` | `bridge` 默认监听端口（默认 `19100`） |
| `TAILCAT_KEY` | 同 `--key` |
| `TAILCAT_CLIENT_KEY` | 同 `--client-key` |
| `TAILCAT_VERBOSE` | 设为 `1` 或 `true` 等价于 `-v/--verbose` |
| `TAILCAT_DERPMAP_URL` | 同 `--derpmap-url` |
| `TAILCAT_ADDR_FILE` | 同 `--addr-file` |
| `TAILCAT_SERVE_PORTS` | 同 `--serve-ports` |
| `TAILCAT_CONTROL_PORT` | 同 `--control-port` |
| `TAILCAT_GATEWAY_LISTEN` | 同 `--gateway-listen` |
| `TAILCAT_GATEWAY_PORTS` | 同 `--gateway-ports` |
| `TAILCAT_LOG_FILE` | 同 `--log-file` |
| `TAILCAT_GATEWAY_PEERS` | 同 `--gateway-peers` |
| `TAILCAT_RELAY_MAP` | 同 `--relay-map` |
| `TAILCAT_ALLOW_CLIENTS` | 同 `--allow` |
| `TAILCAT_SSH_MODE` | 同 `--ssh-mode`（默认 `builtin`） |
| `TAILCAT_SSH_AUTHORIZED_KEYS` | 同 `--ssh-authorized-keys` |
| `TAILCAT_SSH_ALLOW_UNAUTHENTICATED` | 仅 `builtin` SSH 模式有效：未配置公钥时设为 `1` 允许无认证接入 |
| `TAILCAT_SSH_IDENTITY_FILE` | 同 `-i, --identity` |

## 项目结构

根目录只承担命令行入口；`core/` 按能力划分 Go 包，模块测试随实现放置。`web/`、`scripts/`、`demo/` 保留各自的浏览器、构建和示例入口，不依赖根 `package main`。原有 `go build .`、`go run .` 与 `-ldflags "-X main.buildVersion=..."` 版本注入方式保持兼容。

```text
.
├── main.go             # CLI 入口、参数解析、版本注入与子命令分发
├── core/               # 可复用的原生核心能力，测试与模块放在一起
│   ├── bridge/         # BridgeApp 编排、入站/出站、AppLink、Endpoint、TCP 与 HTTP/CONNECT 网关、TCP 端口转发
│   ├── client/         # StandaloneClient：ssh / ssh-config / vscode / connect / forward
│   ├── config/         # 环境文件加载与配置读取
│   ├── framing/        # JSONL 帧边界、大小限制、协议版本与统计
│   ├── identity/       # 密钥、DERP 缓存、tc 地址解析与连接候选
│   ├── logging/        # 日志文件写入与轮转
│   └── sshserver/      # 内置 SSH、SFTP 和 Unix/Windows 平台会话实现
├── web/                # 独立浏览器入口、WASM 传输与静态网页；dist 为构建产物
├── scripts/            # 网页构建、滚动升级、回归测试与隔离联调入口
├── demo/               # Python HTTP 网关客户端示例及说明
├── doc/                # 专题文档（含 VS Code Remote - SSH 支持指南）
├── .env.example        # 环境变量配置模板
├── go.mod / go.sum     # Go 模块依赖定义
└── .gitignore
```
