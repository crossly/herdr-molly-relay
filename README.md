# herdr-molly-relay

Lightweight Go relay daemon that bridges a local [herdr](https://github.com/mollystudio/herdr) session host (macOS / Linux) to **Molly Herdr** mobile clients over a single authenticated WebSocket + HTTP blob channel (Tailscale or LAN).

轻量级 Go 中继守护进程，将本机 `herdr` 会话主机通过单一已认证 WebSocket + HTTP 文件通道桥接到 **Molly Herdr** 移动端（支持 Tailscale 与局域网直连）。

## Build / 构建

```bash
go build -o herdr-molly-relay ./cmd/herdr-molly-relay
```

## Quickstart / 快速开始

### 1. Start the relay (`serve`, default)

```bash
./herdr-molly-relay serve
```

On first run, the relay creates `~/.config/herdr-molly-relay/config.json` (`0600`) with an auto-generated 32-byte hex Bearer token, ensures the local `herdr` daemon is running, starts the `herdr` event stream & transcript file watcher, and prints ready-to-use **Tailscale** and **LAN** endpoints plus pairing URIs.

Flags:
- `--config <path>`: override config file path (default `~/.config/herdr-molly-relay/config.json`)
- `--bind <addr>`: listen interface (default `0.0.0.0`)
- `--port <port>`: listen port (default `18735`)
- `--sock <path>`: herdr UNIX socket path (default `~/.config/herdr/herdr.sock`)
- `--herdr-bin <path>`: path to `herdr` binary (auto-resolved from `PATH` or `~/.local/bin/herdr`)
- `--token <hex>`: override Bearer token for this run
- `--allow-query-token`: allow `?token=` query parameter in addition to `Authorization: Bearer <token>` (disabled by default)

### 2. Print pairing URIs (`pair`)

```bash
./herdr-molly-relay pair
```

Prints Tailscale (`100.64.0.0/10`) and LAN `molly-herdr://relay?host=<ip>:<port>&token=<token>&label=<host>` URIs ready to paste or scan into Molly Herdr.

### 3. Check live daemon health (`status`)

```bash
./herdr-molly-relay status
```

Queries `http://127.0.0.1:<port>/health` with the configured Bearer token and displays relay version, `herdr` version/protocol, OS, and home directory.

### 4. Install as a background service (`install-service`)

```bash
./herdr-molly-relay install-service
```

- **macOS**: writes `~/Library/LaunchAgents/dev.mollystudio.herdr-relay.plist` pointing to the current binary and prints the exact `launchctl load -w ...` command.
- **Linux**: writes `~/.config/systemd/user/herdr-molly-relay.service` and prints the exact `systemctl --user enable --now herdr-molly-relay.service` command.

## Tailscale Usage / Tailscale 推荐用法

1. Install and sign in to Tailscale on both your workstation and mobile device.
2. Run `herdr-molly-relay serve` (binds `0.0.0.0:18735` by default).
3. Copy the `Tailscale` pairing URI (`100.64.0.0/10`) printed by `serve` or `pair` into Molly Herdr.
4. All traffic is end-to-end encrypted by Tailscale's WireGuard tunnel and additionally authenticated by the relay's 256-bit Bearer token.

## Protocol Summary / 协议概览 (v1)

### HTTP Endpoints
| Endpoint | Auth | Purpose |
| --- | --- | --- |
| `GET /health` | Optional Bearer | Unauthenticated returns `{ok, service, protocol}`; with valid Bearer token also includes `authenticated, relay_version, herdr_version, herdr_protocol, os, home`. |
| `GET /v1/ws` | Bearer header (`?token=` only with `--allow-query-token`) | Full-duplex JSON envelope WebSocket (8 MiB read limit, 15s ping heartbeat). |
| `POST /v1/blobs/upload` | Bearer | Upload attachments to `upload_root` (`remote_path`, `size`, `sha256`). |
| `GET /v1/blobs/read` | Bearer | Read authorized host files/images with `ETag` / `304 Not Modified`. |

### WebSocket Frame Types (`internal/protocol.Envelope`)
- **RPC Request / Response (`t: "req"` / `t: "res"`)**:
  - `relay.hello`, `relay.resume` (`{ last_seq }` replays buffered events from the 512-event ring)
  - `herdr.rpc` (`{ method, params, session }`), `herdr.sessions`
  - `fs.stat`, `fs.list`, `fs.read_chunk`, `fs.read_binary`, `fs.mkdir`, `fs.watch`, `fs.unwatch`
  - `workspace.files`, `workspace.read_file`, `workspace.git_status`, `workspace.git_diff`, `workspace.index_projects`, `workspace.probe_icons`
  - `sqlite.query`, `host.exec_ro`
  - Mutating calls with `idem` are deduplicated for 60s across reconnects.
- **Server Events (`t: "evt"`)**:
  - Monotonically sequenced (`seq`), fanned out non-blockingly over the high-priority control queue (`ctrlCh`).
  - Covers `herdr` daemon events and debounced `transcript.delta` file updates.
- **Interactive PTY Streams (`t: "pty.*"`)**:
  - Client -> Relay: `pty.open`, `pty.in`, `pty.keys`, `pty.resize`, `pty.scroll`, `pty.close`.
  - Relay -> Client: `pty.status` (high-priority `ctrlCh`), `pty.frame` (low-priority `streamCh`, drop-oldest under backpressure so slow clients never stall RPCs or heartbeats).
