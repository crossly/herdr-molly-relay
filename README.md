<div align="center">

# herdr-molly-relay

**面向 Molly Herdr 移动端的极速、零依赖 Go WebSocket 守护中继服务**

*Lightweight, single-binary Go WebSocket & HTTP blob relay daemon that bridges a local `herdr` workstation (macOS / Linux) to **Molly Herdr** clients over Tailscale or LAN — bringing round-trip latency from ~200ms SSH down to `<15ms`.*

[![CalVer](https://img.shields.io/badge/CalVer-YYYY.0M.0D.MICRO-10B981?style=flat-square)](https://calver.org/)
[![Go](https://img.shields.io/badge/Go-1.22%2B-00ADD8?style=flat-square&logo=go&logoColor=white)](go.mod)
[![Protocol](https://img.shields.io/badge/Relay%20Protocol-v1%20%2B%20Herdr%2022-0F766E?style=flat-square)](#protocol-summary--协议概览-v1)
[![Platform](https://img.shields.io/badge/Platform-macOS%20%7C%20Linux%20(arm64%20%2F%20amd64)-334155?style=flat-square)](#installation--安装)

</div>

---

## 为什么需要 `herdr-molly-relay`？

传统的移动端 SSH 直连需要为每次快照、SFTP 增量读、Git Diff 和 PTY 终端维护多路 SSH 通道，在蜂窝网/高 RTT 下握手与并发延迟偏高。`herdr-molly-relay` 将所有原本跑在 SSH 上的 **L1 完整能力**收口到一个常驻单二进制 Go 服务中，经由 **单条长连接全双工 WebSocket + 独立 HTTP Blob 通道** 服务移动端：

- **极速低延迟（`<15ms`）**：常驻直连本机 `herdr.sock`，消除反复 SSH 握手与子进程开销。
- **零轮询实时推送**：原生订阅 `herdr` Protocol 22 事件流 + `fsnotify` / `kqueue` 会话文件监听器（防抖推送 `transcript.delta`），配合 512 帧环形缓冲区实现断线 `relay.resume` 无损补帧。
- **多路复用交互终端（PTY）**：与 RPC 共享同一 WebSocket 连接，`ctrlCh` / `streamCh` 双优先级队列与按连接隔离的 `connID:sid` 命名空间确保重连/多端不互杀，慢客户端背压下自动丢旧帧不阻塞控制指令。
- **开箱即用的安全沙箱**：彻底零 `/bin/sh -c`、Fail-Closed 路径沙箱、256-bit Bearer Token 认证、日志自动脱敏、跨站 Origin 防护与幂等单飞去重。
- **配合 Tailscale / 局域网直连**：无需公网暴露、无需 Cloudflare Tunnel、无需 Docker，单一静态二进制（约 7 MB）随开随用。

---

## 架构概览

```text
Molly Herdr App (HarmonyOS / Mobile)
  │
  ├── WS   /v1/ws              (Authorization: Bearer <256-bit token>)
  │        ├── req / res        herdr.rpc · fs.* · workspace.* · sqlite.query · relay.resume
  │        ├── evt  (ctrlCh)    herdr.event (Protocol 22) · transcript.delta (fsnotify)
  │        └── pty.*(streamCh)  multiplexed interactive terminal (connID:sid isolated)
  │
  ├── HTTP /v1/blobs/upload    (multipart/raw attachment upload -> 0600 safe upload_root)
  ├── HTTP /v1/blobs/read      (binary/image preview with ETag / 304 Not Modified)
  └── HTTP /health             (LAN/Tailscale discovery + authenticated health & version)
  │
  ▼
herdr-molly-relay (Go 1.22+, single binary, ~/.config/herdr-molly-relay/config.json [0600])
  ├── internal/herdr           UNIX socket JSON-RPC + auto-reconnecting Protocol 22 event hub
  ├── internal/hostsvc         Zero-shell sandboxed FS / Git / SQLite / Icon / Project index
  ├── internal/transcript      Canonicalized fsnotify/kqueue file watcher (debounced deltas)
  ├── internal/pty             Process-group managed `herdr terminal session` PTY multiplexer
  ├── internal/blob            Deadline-bounded streaming upload/read with symlink guards
  └── internal/ws              Dual-queue gateway, 512-event ring buffer, singleflight idem cache
  │
  ▼
Local herdr daemon (~/.config/herdr/herdr.sock) & Agent transcripts (Claude/Codex/agy/OpenCode/pi/omp)
```

---

## Installation / 安装

### 方式 1：在 Molly Herdr App 内通过 SSH 一键安装（推荐）

如果你的主机已在 **Molly Herdr** 中配置了 SSH 连接，连上主机后 App 会自动检测并提示 **「升级为极速 WS 通道（Molly Relay）？」**，点击 **「一键安装并配置」** 即可自动完成：
1. 下载匹配架构的预编译 Release 二进制到 `~/.local/bin/herdr-molly-relay`（无需安装 Go）；
2. 生成 `0600` 配置文件与 256-bit Token，并注册激活后台常驻服务；
3. 自动将加密 Token 写入鸿蒙 HUKS 安全仓并无缝切换至极速 WS，同时保留原 SSH 作为自动回退路由。

### 方式 2：一行脚本安装预编译二进制（macOS / Linux · arm64 / amd64）

```sh
curl -fsSL https://raw.githubusercontent.com/crossly/herdr-molly-relay/main/scripts/install.sh | sh
```

脚本会自动识别系统与架构，从 [GitHub Releases](https://github.com/crossly/herdr-molly-relay/releases/latest) 下载对应压缩包、校验 `SHA256SUMS.txt`，并安装到 `~/.local/bin/herdr-molly-relay`。

### 方式 3：通过 Go 安装或源码构建（Go 1.22+）

```bash
# 直接安装最新版本
go install github.com/crossly/herdr-molly-relay/cmd/herdr-molly-relay@latest

# 或克隆源码本地构建
git clone https://github.com/crossly/herdr-molly-relay.git
cd herdr-molly-relay
go build -trimpath -ldflags="-s -w" -o ~/.local/bin/herdr-molly-relay ./cmd/herdr-molly-relay
```

---

## Quickstart & CLI / 快速开始与命令参考

### 1. 注册并启动后台常驻服务（推荐）

```bash
herdr-molly-relay install-service
```

- **macOS**：生成 `~/Library/LaunchAgents/dev.mollystudio.herdr-relay.plist`（日志预建 `0600`），并自动执行 `launchctl bootstrap` + `kickstart` 立即启动。
- **Linux**：生成 `~/.config/systemd/user/herdr-molly-relay.service`，并自动执行 `systemctl --user daemon-reload && systemctl --user enable --now`。
- 可选参数：`--no-start`（仅写单元文件不启动）、`--json`（输出结构化 JSON）。

### 2. 获取配对链接并导入 App (`pair`)

```bash
herdr-molly-relay pair
# 机器可读 JSON（用于自动化脚本）
herdr-molly-relay pair --json
```

输出 Tailscale (`100.64.0.0/10`) 与局域网的 `molly-herdr://relay?host=<ip>:<port>&token=<token>&label=<host>` 配对链接；在 **Molly Herdr → 主机与多路由 → 粘贴** 即可一键导入。

### 3. 前台运行 (`serve`，默认子命令)

```bash
herdr-molly-relay serve
```

> 启动日志默认对 Token 脱敏（如 `18ed…db5a`），绝不向系统日志写入明文密钥；查看完整配对链接请执行 `herdr-molly-relay pair`。

常用参数：
- `--config <path>`：配置文件路径（默认 `~/.config/herdr-molly-relay/config.json`，自动收紧为 `0600`）
- `--bind <addr>`：监听地址（默认 `0.0.0.0`；若仅通过 Tailscale 访问，可指定本机 Tailscale IP 如 `--bind 100.x.y.z`）
- `--port <port>`：监听端口（默认 `18735`）
- `--sock <path>`：`herdr` UNIX Socket 路径（默认 `~/.config/herdr/herdr.sock`）
- `--herdr-bin <path>`：`herdr` 可执行文件路径（默认自动探测 `PATH` 与 `~/.local/bin/herdr`）
- `--token <hex>`：覆盖本次运行的 Bearer Token
- `--allow-query-token`：允许 `?token=` 查询参数鉴权（默认关闭，仅推荐调试时开启）

### 4. 检查守护进程健康与认证状态 (`status`)

```bash
herdr-molly-relay status
herdr-molly-relay status --json
```

携带本地配置 Token 访问 `/health`，严格校验 `authenticated == true` 并展示 Relay 版本、Herdr 版本/协议号、OS 与主目录。

---

## Tailscale 推荐用法

1. 在工作站与鸿蒙手机上均安装并登录 Tailscale（形成加密 WireGuard 私网）。
2. 在工作站运行 `herdr-molly-relay install-service`（或在公共 Wi-Fi 下以 `--bind <Tailscale-IP>` 仅绑定 Tailscale 网卡）。
3. 运行 `herdr-molly-relay pair`，复制 `Tailscale` 配对链接到 **Molly Herdr** 粘贴即连。
4. 全链路叠加 **Tailscale WireGuard 传输加密 + 256-bit Bearer Token 鉴权**，无需任何第三方中转服务器。

---

## Security Model / 安全模型

- **零 Shell 注入面**：`host.exec_ro` 已彻底移除 `/bin/sh -c`，所有读操作均在 Go 内严格解析并路由至原生结构化实现或无 Shell `exec.CommandContext`（配 `Setpgid` 进程组超时回收）。
- **Fail-Closed 路径沙箱**：所有文件、目录、SQLite、Blob 与 `fs.watch` 操作均强制经 `ResolveAllowedPath` 校验（符号链接规范化，仅允许 `$HOME` 与配置的 `upload_root`；`$HOME` 不可解析时直接 Fail-Closed，永不退回 `/`）。
- **连接级资源隔离与防滥用**：PTY 会话按 `connID:sid` 隔离；`fs.watch` 单连接上限 128 / 全局上限 512 并在断连或 `pane.closed` 时自动回收；`IdempotencyCache` 上限 512 + 单飞并发去重；HTTP 具备 `IdleTimeout` / 上传读写截止时间与跨站 `Origin` 校验。
- **凭据最小暴露**：`config.json` 原子写入并强制 `0600`；Token 比较先做 SHA-256 摘要再常量时间比对；`serve` 日志自动打码脱敏。

---

## Protocol Summary / 协议概览 (v1)

### HTTP Endpoints

| Endpoint | Auth | 说明 |
| --- | --- | --- |
| `GET /health` | 可选 Bearer | 无认证返回 `{ok, service, protocol}`；携带有效 Bearer 时返回 `authenticated, relay_version, herdr_version, herdr_protocol, os, home` |
| `GET /v1/ws` | Bearer Header（`--allow-query-token` 可选） | 全双工 JSON 信封 WebSocket（8 MiB 帧上限、15s 心跳、跨站 Origin 防护） |
| `POST /v1/blobs/upload` | Bearer | 上传附件至受控 `upload_root`（`0600`），返回 `{ok, remote_path, size, sha256}` |
| `GET /v1/blobs/read` | Bearer | 读取沙箱内文件/图片二进制，支持 `ETag` 与 `304 Not Modified` |

### WebSocket Envelope (`internal/protocol.Envelope`)

- **RPC 请求 / 响应 (`t: "req"` / `t: "res"`)**：
  - `relay.hello`、`relay.resume`（`{ last_seq }` 内联返回 `events` 补帧数组 + `replayed` / `gap` / `latest_seq`）
  - `herdr.rpc`（`{ method, params, session }`，完整透传 `herdr` 错误码如 `-32601` / `method_unsupported`）、`herdr.sessions`
  - `fs.stat`、`fs.list`、`fs.read_chunk`、`fs.read_binary`、`fs.mkdir`、`fs.watch`、`fs.unwatch`
  - `workspace.files`、`workspace.read_file`、`workspace.git_status`、`workspace.git_diff`、`workspace.index_projects`、`workspace.probe_icons`
  - `sqlite.query`、`host.exec_ro`
  - 带 `idem` 的变更请求享 60s 幂等缓存与在途单飞去重。
- **服务端事件 (`t: "evt"`)**：
  - 单调递增 `seq`，经高优先级 `ctrlCh` 非阻塞广播；
  - 包括未剥离外层标签的完整 `herdr.event`（Protocol 22）与防抖 `transcript.delta`。
- **多路复用交互终端 (`t: "pty.*"`)**：
  - Client → Relay：`pty.open`（支持 `session`）、`pty.in`、`pty.keys`、`pty.resize`、`pty.scroll`、`pty.close`；
  - Relay → Client：`pty.status`（`live=true` 走 `ctrlCh`，`live=false` 严格排在 `streamCh` 尾帧之后送达）、`pty.frame`（`streamCh` 背压丢旧保新）。

---

## Versioning & Release / 版本规范与发布

与 **Molly Herdr** 客户端保持完全一致的 [CalVer](https://calver.org/) 版本规范：
- **格式**：`YYYY.0M.0D.MICRO`（例如 `2026.12.29.1` → `2026.12.29.2` → `2026.12.30.1`），Git Tag 为 `vYYYY.0M.0D.MICRO`。
- **发版门禁**：

```bash
# 1. 自动递增今日 CalVer 版本号（同步更新 internal/protocol/protocol.go）
node scripts/bump_calver.mjs

# 2. 静态检查与全量竞态测试
go vet ./...
go test -race -count=1 ./...

# 3. 交叉编译 macOS (arm64/amd64) 与 Linux (amd64/arm64) 发布包及 SHA256SUMS.txt
bash scripts/release.sh
```
