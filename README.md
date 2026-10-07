# relay-rs

A self-hostable relay server for [Plezy](https://github.com/edde746/plezy)'s
**Watch Together** feature, written in Rust. It's a single static binary
(or a ~scratch Docker image) that lets Plezy clients create and join shared
playback rooms and keeps them in sync.

It is a rewrite of the official Go relay and speaks **wire protocol
version 2 only**. The protocol definition is vendored in
[`relay_protocol.json`](relay_protocol.json).

## Features

- Create/join/resume rooms, broadcast and directed messages, host transfer,
  end-session — the full v2 protocol, including reconnect tokens.
- Rooms survive restarts: state is snapshotted to disk (debounced, atomic
  writes) and restored on boot, so guests can resume after a redeploy.
- Per-IP and global connection limits, connect-rate limiting, and
  per-connection message rate limiting.
- Correct client-IP resolution behind reverse proxies (opt-in, via a
  trusted-CIDR allowlist).
- Optional crash-log upload endpoint that Plezy clients can use.
- Graceful shutdown on `SIGTERM`/`Ctrl-C`: flushes the snapshot before exit.

## Quick start

### Docker (recommended)

```sh
docker build -t relay-rs .
docker run --rm -p 8080:8080 \
  -e RUST_LOG=info \
  -v "$(pwd)/data:/data" \
  relay-rs

curl http://127.0.0.1:8080/health
```

Mount a volume at `/data` if you want rooms to survive container restarts.
Without it, state is lost when the container stops.

The image is a multi-stage `rust:alpine` → `scratch` build: one static
binary, no shell, no CA certs. The relay makes no outbound TLS connections,
so none are needed.

### From source

Requires the Rust toolchain pinned in `rust-toolchain.toml`.

```sh
STATE_FILE=./data/rooms.json RUST_LOG=info cargo run --release
```

The defaults write to `/data/...`, which usually doesn't exist on a dev
machine, so override `STATE_FILE` (and `LOG_DIR`) for local runs.

## Pointing Plezy at your relay

In Plezy, go to **Settings → custom relay URL** and enter the base URL of
your server, e.g. `https://relay.example.com`.

- Enter the **base URL only**. Plezy appends `/relay` itself and switches
  `http`→`ws` / `https`→`wss` on its own.
- For anything reachable from the internet, put the server behind TLS
  (your platform's edge, Caddy, nginx, Cloudflare, etc.) so clients connect
  over `wss://`.
- Only current Plezy clients that speak protocol v2 are supported. An older
  client (legacy `protocolVersion` 0) will be rejected with a
  `protocol_mismatch` error — update the app on that device.

## Configuration

Every option is available as both a CLI flag and an environment variable.

| Flag | Env var | Default | Description |
| --- | --- | --- | --- |
| `--port` | `PORT` | `8080` | Port to bind on `0.0.0.0`. Platforms like Railway/Heroku/Fly set this for you. |
| `--addr` | `ADDR` | unset | Full `host:port` to bind. Overrides `--port`/`PORT` when set. |
| `--state-file` | `STATE_FILE` | `/data/rooms.json` | Where the room snapshot is persisted. |
| `--log-dir` | `LOG_DIR` | `/data/logs` | Reserved for on-disk crash logs. Currently unused — crash logs are kept in memory. |
| `--trusted-proxy-cidrs` | `TRUSTED_PROXY_CIDRS` | empty | Comma-separated CIDRs of reverse proxies whose `X-Forwarded-For` header should be trusted. Empty means trust nobody. |
| — | `RUST_LOG` | unset (silent) | Log filter, e.g. `info` or `relay_rs=debug`. Set this, or you'll see no output. |

### Running behind a reverse proxy

Per-IP limits only work if the relay knows the real client address. By
default it uses the raw TCP peer, which behind a proxy is the proxy itself,
so **all users would share one quota**.

To fix that, set `TRUSTED_PROXY_CIDRS` to the address range(s) your proxy
connects from, e.g. `10.0.0.0/8,172.16.0.0/12`. Only requests whose peer is
inside those ranges have their `X-Forwarded-For` honored; anyone else
connecting directly can't spoof it. Leaving it empty is safe, just coarse —
the relay logs a warning at startup.

To discover the right value on a new platform, deploy with it unset, make
one real external request, check the logged peer address, and set the CIDR
to match your platform's internal network.

## HTTP endpoints

| Endpoint | Purpose |
| --- | --- |
| `GET /relay` | WebSocket upgrade; the Watch Together protocol. |
| `GET /health` | Liveness check. Use this as your platform health check. |
| `POST /logs` | Crash-log upload from clients (max 1 MiB body, one upload per minute per IP). Returns a short ID. |
| `GET /logs/:id` | Fetch an uploaded log by ID. Failed lookups are rate limited. |

Uploaded logs are held in memory (max 500 entries) and expire after 3 days.

## Limits

| Limit | Value |
| --- | --- |
| Peers per room | 8 |
| Max WebSocket message size | 64 KiB |
| Concurrent connections (global) | 100 |
| Concurrent connections per IP | 5 |
| New connection attempts per IP | burst 5, then 1/sec |
| Messages per connection | burst 30, then 10/sec |
| Guest resume window after disconnect | 5 minutes |

These are compile-time constants (`src/quotas.rs`, `src/protocol.rs`). The
protocol-level ones must match `relay_protocol.json` — a test enforces it —
so change them in source and rebuild if you need different values.

## Persistence

Room state is written to `STATE_FILE` shortly after changes (debounced,
via atomic write-and-rename) and flushed on graceful shutdown. On startup
the snapshot is loaded and sanity-checked, expired entries dropped, and
rooms restored. A background sweep runs every 5 minutes to clean up stale
rooms and reservations.

Put `STATE_FILE` on a persistent volume if you want rooms to survive
redeploys. If the file is missing or unreadable the server just starts
empty.

## Deploying

### Railway

1. Create a service from this repo; Railway builds the `Dockerfile`.
2. **Attach a Volume mounted at `/data`** in the Railway dashboard.
   Railway ignores the Dockerfile `VOLUME` instruction, so without this,
   rooms are wiped on every deploy.
3. Set the health-check path to `/health`.
4. Generate a public domain and use it as your custom relay URL in Plezy.
5. Optionally set `RUST_LOG=info`, and `TRUSTED_PROXY_CIDRS` once you've
   confirmed Railway's proxy addresses (see above).

### Any other host (Fly.io, a VPS, Kubernetes, ...)

Run the container or binary, persist `/data` (or point `STATE_FILE` at a
persistent path), terminate TLS in front of it, and set
`TRUSTED_PROXY_CIDRS` to your proxy's range. A minimal Compose example:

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

## Troubleshooting

- **No log output** — set `RUST_LOG=info`.
- **Plezy shows `protocol_mismatch`** — the client is too old (protocol
  v0). Update Plezy on that device.
- **Plezy can't connect at all** — check that the URL is the base URL (no
  `/relay` suffix), that TLS is in place for `https`, and that your proxy
  forwards WebSocket upgrades.
- **Everyone hits `rate_limited` / connection limits** — you're likely
  behind a proxy without `TRUSTED_PROXY_CIDRS` set, so all clients share
  one IP.
- **Rooms vanish after redeploy** — `/data` isn't on a persistent volume.

## Development

```sh
cargo test
```

Runs unit tests plus integration suites in `tests/`:

- `protocol_conformance.rs` — asserts constants match `relay_protocol.json`.
- `room_state_machine.rs` — room, reservation, and host-transfer logic.
- `ws_integration.rs` — real server and WebSocket clients over TCP.

Source layout: `protocol.rs` (wire types), `room.rs` / `host_transfer.rs`
(room state machine), `registry.rs` (room registry), `quotas.rs` (limits),
`client_ip.rs`, `snapshot.rs` (persistence), `cleanup.rs`, `logs.rs`,
`connection.rs` / `ws.rs` (WebSocket handling), `config.rs`, `main.rs`.

If behavior is ever in question, the reference implementation is the
Go server and Dart client in the upstream Plezy repo.
