<div align="center">

# relay-rs

**A self-hostable relay server for Plezy's Watch Together feature — written in Rust with a ~scratch Docker image.**

![Rust](https://img.shields.io/badge/Rust-000000?logo=rust&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)
![Tests](https://img.shields.io/badge/tests-55-brightgreen)

[Self-hosted](#quickstart) · [Protocol spec](relay_protocol.json) · [Configuration](#configuration) · [Endpoints](#http-endpoints) · [Deploying](#deploying)

</div>

---

## Overview

relay-rs is a drop-in replacement for Plezy's official Go relay server. Plezy clients connect via WebSocket and use it to create shared playback rooms where peers watch videos in sync.

- **Wire-protocol v2 only.** Implements the full Plezy Watch Together protocol (create/join/resume rooms, broadcast, directed messages, host transfer, reconnect tokens).
- **Persistent rooms.** Room state is snapshotted to disk with debounced atomic writes and restored on startup — guests can resume playback after a redeploy.
- **Rate limiting.** Per-IP and global connection limits, connect-rate limiting, and per-connection message rate limiting (via the `governor` crate).
- **Correct behind proxies.** Optional trusted-CIDR allowlist for proper client-IP resolution behind reverse proxies so per-IP limits work as intended.
- **Minimal footprint.** Single static binary, ~scratch multi-stage Docker image — no shell, no CA certs, no outbound TLS needed.

## Architecture

```mermaid
flowchart LR
    subgraph clients["Plezy clients"]
        C1[Peer 1]
        C2[Peer 2]
        C3[Peer N]
    end
    subgraph relay["relay-rs"]
        WS[WebSocket handler]
        R[Room registry]
        S[(snapshot.json)]
        Q[Quotas / rate limiter]
    end
    C1 -->|wss| WS
    C2 -->|wss| WS
    C3 -->|wss| WS
    WS --> R
    WS --> Q
    R -.->|persist| S
    S -.->|restore| R
```

## Quickstart

### Docker (recommended)

```bash
docker build -t relay-rs .
docker run --rm -p 8080:8080 \
  -e RUST_LOG=info \
  -v "$(pwd)/data:/data" \
  relay-rs
```

Mount a volume at `/data` to persist room state across restarts. Without it, state is lost when the container stops.

The image is a two-stage `rust:alpine` → `scratch` build: one static binary, no shell, no CA certs.

### From source

Requires the Rust toolchain pinned in `rust-toolchain.toml` (currently **1.98.1**).

```bash
cargo build --release
STATE_FILE=./data/rooms.json RUST_LOG=info ./target/release/relay-rs
```

The defaults write state to `/data/rooms.json`, which usually doesn't exist on a dev machine — override `STATE_FILE` (and `LOG_DIR`) for local runs.

### Pointing Plezy at your relay

In Plezy, go to **Settings → Custom relay URL** and enter the base URL of your server, e.g. `https://relay.example.com`.

- Enter the **base URL only** — Plezy appends `/relay` and switches `http`→`ws` / `https`→`wss` on its own.
- Use TLS (your platform's edge, Caddy, nginx, Cloudflare, etc.) so clients connect over `wss://`.
- Only current Plezy clients speaking protocol v2 are supported; older clients are rejected with `protocol_mismatch`.

## Configuration

Every option is available as both a CLI flag and an environment variable.

| Flag                        | Env var                | Default              | Description                                                                                     |
| --------------------------- | ---------------------- | -------------------- | ----------------------------------------------------------------------------------------------- |
| `--port`                    | `PORT`                 | `8080`               | Port to bind on `0.0.0.0`. Platforms like Railway/Heroku/Fly set this for you.                  |
| `--addr`                    | `ADDR`                 | unset                | Full `host:port` to bind. Overrides `--port`/`PORT` when set.                                   |
| `--state-file`              | `STATE_FILE`           | `/data/rooms.json`   | Where the room snapshot is persisted.                                                           |
| `--log-dir`                 | `LOG_DIR`              | `/data/logs`         | Reserved for on-disk crash logs. Currently unused.                                              |
| `--trusted-proxy-cidrs`     | `TRUSTED_PROXY_CIDRS`  | empty                | Comma-separated CIDRs of reverse proxies whose `X-Forwarded-For` header should be trusted.       |
| —                           | `RUST_LOG`             | unset (silent)       | Log filter, e.g. `info` or `relay_rs=debug`. Set this or you'll see no output.                  |

### Behind a reverse proxy

Per-IP rate limits only work if the relay knows the real client address. Behind a proxy the raw TCP peer is the proxy itself, so **all users would share one quota**.

Set `TRUSTED_PROXY_CIDRS` to the address range(s) your proxy connects from, e.g. `10.0.0.0/8,172.16.0.0/12`. Only requests from those ranges have `X-Forwarded-For` honored; direct connections can't spoof it. Leaving it empty is safe (the relay logs a startup warning) but coarse.

To discover the right value on a new platform, deploy with it unset, make one real external request, check the logged peer address, and set the CIDR to match.

## HTTP endpoints

| Endpoint            | Purpose                                                         |
| ------------------- | --------------------------------------------------------------- |
| `GET /relay`        | WebSocket upgrade; the Watch Together protocol.                 |
| `GET /health`       | Liveness check. Use as your platform health check.              |
| `POST /logs`        | Crash-log upload from clients (max 1 MiB, 1/minute per IP). Returns a short ID. |
| `GET /logs/:id`     | Fetch an uploaded log by ID. Failed lookups are rate limited.   |

Uploaded logs are held in memory (max 500 entries) and expire after 3 days.

## Limits

| Limit                             | Value                        |
| --------------------------------- | ---------------------------- |
| Peers per room                    | 8                            |
| Max WebSocket message size        | 64 KiB                       |
| Concurrent connections (global)   | 100                          |
| Concurrent connections per IP     | 5                            |
| New connection attempts per IP    | burst 5, then 1/sec          |
| Messages per connection           | burst 30, then 10/sec        |
| Guest resume window               | 5 minutes                    |

These are compile-time constants (`src/quotas.rs`, `src/protocol.rs`). Protocol-level ones must match `relay_protocol.json` — a conformance test enforces that. Change them in source and rebuild.

## Persistence

Room state is written to `STATE_FILE` shortly after changes (debounced, atomic write-and-rename) and flushed on graceful shutdown. On startup the snapshot is loaded, sanity-checked, expired entries dropped, and rooms restored. A background sweep cleans up stale rooms every 5 minutes.

Put `STATE_FILE` on a persistent volume if you want rooms to survive redeploys. If the file is missing or unreadable the server starts empty.

## Deploying

### Railway

1. Create a service from this repo; Railway builds the `Dockerfile`.
2. **Attach a Volume mounted at `/data`** in the Railway dashboard.
3. Set the health-check path to `/health`.
4. Generate a public domain and use it as your custom relay URL in Plezy.
5. Optionally set `RUST_LOG=info` and `TRUSTED_PROXY_CIDRS`.

### Docker Compose

```yaml
services:
  relay:
    build: .
    restart: unless-stopped
    ports: ["8080:8080"]
    environment:
      RUST_LOG: info
      # TRUSTED_PROXY_CIDRS: "172.18.0.0/16"
    volumes:
      - relay-data:/data
volumes:
  relay-data:
```

### Other hosts

Fly.io, a VPS, Kubernetes, … — run the container or binary, persist `/data` (or point `STATE_FILE` at a persistent path), terminate TLS in front of it, and set `TRUSTED_PROXY_CIDRS` to your proxy's range.

## Project structure

```
.
├── src/
│   ├── main.rs               Entry point, CLI parsing
│   ├── config.rs             Configuration types
│   ├── ws.rs                 WebSocket upgrade and routing
│   ├── connection.rs         Connection lifecycle
│   ├── protocol.rs           Wire types and serialization
│   ├── protocol_conformance.rs  Protocol spec assertions
│   ├── room.rs               Room state machine
│   ├── room_state_machine.rs Room, reservation, host-transfer logic
│   ├── host_transfer.rs      Host transfer protocol
│   ├── registry.rs           Room registry (in-memory, snapshot-backed)
│   ├── snapshot.rs           State persistence (debounced, atomic writes)
│   ├── quotas.rs             Connection/message rate limits
│   ├── client_ip.rs          Client-IP resolution behind proxies
│   ├── cleanup.rs            Stale-room sweep
│   ├── logs.rs               Crash-log in-memory store
│   ├── error.rs              Error types
│   └── ids.rs                ID generation utilities
├── tests/
│   ├── protocol_conformance.rs  Constants match relay_protocol.json
│   ├── room_state_machine.rs    Room, reservation, host-transfer logic
│   └── ws_integration.rs        Real server and WebSocket clients over TCP
├── relay_protocol.json     Plezy Watch Together protocol v2 spec
├── Cargo.toml
├── Dockerfile              Multi-stage: rust:alpine → scratch
└── rust-toolchain.toml     Rust 1.98.1
```

## Tech stack

- **Runtime:** Tokio (multi-threaded, `--features rt,macros,signal,time,fs,net,sync,io-util`)
- **HTTP + WebSocket:** Axum 0.7 + tower/http
- **Rate limiting:** governor 0.6 (token bucket)
- **Serialization:** serde, serde_json, serde_with
- **Logging:** tracing + tracing-subscriber (JSON)
- **CLI:** clap (derive, env)
- **Error handling:** thiserror, anyhow
- **Build:** musl static link, scratch final image

## Troubleshooting

- **No log output** — set `RUST_LOG=info`.
- **Plezy shows `protocol_mismatch`** — the client is too old (protocol v0). Update Plezy on that device.
- **Plezy can't connect at all** — verify the URL is the base URL (no `/relay` suffix), that TLS is in place for `https`, and that your proxy forwards WebSocket upgrades.
- **Everyone hits `rate_limited`** — likely behind a proxy without `TRUSTED_PROXY_CIDRS` set, so all clients share one IP.
- **Rooms vanish after redeploy** — `/data` isn't on a persistent volume.

## Development

```bash
cargo test
```

Runs 55 test functions across three suites:

| Suite                    | What it covers                                          |
| ------------------------ | ------------------------------------------------------- |
| `protocol_conformance`   | Constants in source match `relay_protocol.json` exactly |
| `room_state_machine`     | Room, reservation, and host-transfer logic              |
| `ws_integration`         | Real server and WebSocket clients over TCP              |

If behavior is ever in question, the reference implementation is the Go server and Dart client in the upstream [Plezy repo](https://github.com/edde746/plezy).
