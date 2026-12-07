# HAQQ Partner Relayer (Agave)

TPU QUIC proxy and validator gRPC relayer (`--relayer-url`) for Agave / Jito-Solana validators connecting to `partner-txn-router`.

- Receives TPU QUIC packets (legacy, v0, and 4096-byte v1 / SIMD-0385), deduplicates, and verifies signatures.
- Streams non-vote, non-OFAC transactions immediately to `partner-txn-router` (`0` ms delay, optional `REVSHARE_ADDRESS` metadata).
- Holds transactions for `PACKET_DELAY_MS` (default `30` ms) before releasing them to your connected validator.

## Prerequisites

- **Linux x86_64** with NTP time sync (`chrony` or `systemd-timesyncd`).
- **jito-solana v4.2.2+** on your validator (older versions truncate packets above 1232 bytes and break v1 transactions).
- A **low-latency Solana RPC + WebSocket** endpoint (your local validator RPC or a private RPC in the same region — avoid public rate-limited RPCs).
- `solana-keygen` and `openssl` installed for initial key generation.

## Quick Start

### 1. Generate keys and config

```shell
./scripts/init-partner-router-config.sh
```

This creates:
- `config/partner-router.env` — runtime config
- `config/solana/id.json` — Ed25519 identity used to authenticate with `partner-txn-router`
- `config/keys/signing-private.pem` & `signing-public.pem` — local RSA keys used by your validator to authenticate to this relayer

Send the printed `relayer_pubkey` to HAQQ to get allowlisted and receive your assigned `PARTNER_ROUTER_URL`.

### 2. Edit `config/partner-router.env`

Fill in your values:

```shell
PARTNER_ROUTER_URL=https://<assigned-router-host>:443
PARTNER_ROUTER_PROTOCOL=block-engine
PARTNER_ROUTER_FORWARD_ALL=true
PUBLIC_IP=<your-relayer-public-ipv4>
RPC_SERVERS=http://127.0.0.1:8899
WEBSOCKET_SERVERS=ws://127.0.0.1:8900
# Optional: Solana wallet for daily SOL revshare payouts
REVSHARE_ADDRESS=<your-solana-wallet-pubkey>
# Optional: restrict validator gRPC access to your validator identity pubkey
ALLOWED_VALIDATORS=<your-validator-identity-pubkey>
```

> If you pass multiple RPC/WebSocket endpoints, quote the space-separated list in matching order, e.g. `RPC_SERVERS="https://rpc1.example.com https://rpc2.example.com"`.

### 3. Open firewall ports

| Port | Protocol | Exposure |
| --- | --- | --- |
| `11228` (`TPU_QUIC_PORT`) | UDP | Public (or range `.. + NUM_TPU_QUIC_SERVERS - 1`) |
| `11229` (`TPU_QUIC_FWD_PORT`) | UDP | Public (or range `.. + NUM_TPU_FWD_QUIC_SERVERS - 1`) |
| `11226` (`GRPC_BIND_PORT`) | TCP | Loopback (`127.0.0.1`) if co-hosted; validator IP only if separate host |
| `11227` (`WEBSERVER_BIND_ADDR`) | TCP | Loopback (`127.0.0.1`) only |

The relayer opens outbound connections to `PARTNER_ROUTER_URL` and `RPC_SERVERS`/`WEBSOCKET_SERVERS`; HAQQ never connects inbound to your host.

### 4. Start the relayer

**Option A — systemd (recommended)**

Building needs Rust via [rustup](https://rustup.rs) (the pinned `1.98.1` toolchain installs automatically) and `sudo apt install -y protobuf-compiler clang cmake make pkg-config libssl-dev libudev-dev`. Make sure the service user exists (the unit defaults to `User=solana` / `Group=solana`; edit the unit file if your host uses a different user):

```shell
make build
sudo install -d -m 0750 /etc/haqq-partner-relayer/keys /etc/haqq-partner-relayer/solana
sudo install -m 0600 config/partner-router.env /etc/haqq-partner-relayer/partner-router.env
sudo install -m 0600 config/solana/id.json /etc/haqq-partner-relayer/solana/id.json
sudo install -m 0600 config/keys/signing-private.pem /etc/haqq-partner-relayer/keys/signing-private.pem
sudo install -m 0644 config/keys/signing-public.pem /etc/haqq-partner-relayer/keys/signing-public.pem
sudo chown -R solana:solana /etc/haqq-partner-relayer
sudo install -m 0755 target/release/haqq-partner-relayer-agave /usr/local/bin/
sudo install -m 0644 packaging/systemd/haqq-partner-relayer-agave.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now haqq-partner-relayer-agave
```

**Option B — Docker Compose (Linux)**

```shell
docker compose up -d --build
```

**Option C — Foreground, for a quick test** (same build requirements as Option A)

```shell
make build
set -a && . ./config/partner-router.env && set +a
./target/release/haqq-partner-relayer-agave
```

### 5. Connect your validator

**Co-hosted (relayer and validator on the same machine — recommended):**

Keep `GRPC_BIND_IP=127.0.0.1` in `config/partner-router.env` and add to your validator start flags:

```shell
--relayer-url http://127.0.0.1:11226
```

**Separate host:**

Set `GRPC_BIND_IP=0.0.0.0` in `config/partner-router.env`, firewall TCP `11226` to your validator IP only, and add:

```shell
--relayer-url http://<relayer-private-ip>:11226
```

If you also run a private RPC sending transactions to this relayer, point it at `--rpc-send-transaction-tpu-peer <relayer-ip>:11228`.

## Verify It's Working

```shell
curl -fsS http://127.0.0.1:11227/health
curl -fsS http://127.0.0.1:11227/status
```

- `/health` returns `200 ok` once RPC slots are healthy and `partner-txn-router` is connected (`503 unhealthy` otherwise).
- `/status` returns JSON with `slots_healthy: true`, `is_connected_to_block_engine: true`, and your validator pubkey in `validators_connected`.
- Check logs via `journalctl -u haqq-partner-relayer-agave -f` (systemd) or `docker compose logs -f` (Docker).

## Key Environment Variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `PARTNER_ROUTER_URL` | — | Assigned partner-router gRPC URL (`https://` for TLS). |
| `PARTNER_ROUTER_AUTH_SERVICE_URL` | `PARTNER_ROUTER_URL` | Optional separate auth endpoint. |
| `PARTNER_ROUTER_PROTOCOL` | `block-engine` | `block-engine` (recommended) or `haqq`. |
| `PARTNER_ROUTER_FORWARD_ALL` | `true` | Stream all non-vote, non-OFAC transactions to the router. |
| `REVSHARE_ADDRESS` | unset | Optional Solana wallet pubkey for daily SOL payouts. |
| `PUBLIC_IP` | auto-detected | Public IPv4 advertised to the network for incoming TPU QUIC. |
| `RPC_SERVERS` / `WEBSOCKET_SERVERS` | `127.0.0.1:8899` / `8900` | Matching Solana RPC and WebSocket URLs. |
| `PACKET_DELAY_MS` | `30` | Hold delay (ms) before forwarding packets to your validator. |
| `FORWARD_ALL` | `false` | Validator-side: forward to all connected validators regardless of leader schedule (set `true` for SWQoS). |
| `ALLOWED_VALIDATORS` | unset | Optional comma-separated validator identity allowlist (if unset, uses leader schedule). |
| `OFAC_ADDRESSES` | unset | Optional space-separated OFAC blocklist (auto-enables ALT refresh). |
| `TPU_QUIC_PORT` / `TPU_QUIC_FWD_PORT` | `11228` / `11229` | First incoming UDP QUIC ports. Shift `TPU_QUIC_FWD_PORT` if `NUM_TPU_QUIC_SERVERS > 1`. |
| `GRPC_BIND_IP` / `GRPC_BIND_PORT` | `127.0.0.1` / `11226` | Validator-facing relayer gRPC address. |
| `WEBSERVER_BIND_ADDR` | `127.0.0.1:11227` | Local diagnostics HTTP address. |

## Build & Release Commands

```shell
make build         # build target/release/haqq-partner-relayer-agave
make test          # run workspace tests
make package       # build dist/haqq-partner-relayer-agave-v<ver>-linux-<arch>.tar.gz + SHA256SUMS
make check-public  # verify no runtime keys or secrets are present
make docker        # build local Docker image
```

## Troubleshooting

- **`permission denied` during partner-router auth:** Your `relayer_pubkey` is not allowlisted yet, or `KEYPAIR_PATH` points to a different keypair.
- **`/health` returns `503`:** Check `/status` to see whether `slots_healthy` (check `RPC_SERVERS`/`WEBSOCKET_SERVERS`) or `is_connected_to_block_engine` (check `PARTNER_ROUTER_URL` scheme and allowlist) is `false`.
- **Validator not showing in `validators_connected`:** Confirm `--relayer-url` reaches `GRPC_BIND_IP:GRPC_BIND_PORT` and, if `ALLOWED_VALIDATORS` is set, that it includes your validator's identity pubkey.
- **No packets reaching the partner router:** Verify UDP `11228`/`11229` are open in your firewall and `PUBLIC_IP` matches your host's reachable IPv4.

## Security & Attribution

Keep `config/partner-router.env`, `config/solana/id.json`, and `config/keys/*.pem` private (see [security.md](security.md)). Based on [Jito Relayer](https://github.com/jito-foundation/jito-relayer) (Apache-2.0); see [NOTICE](NOTICE).
