# Validator Partner Connection Guide

Use this guide if you run a Solana validator or private RPC and want your
transaction traffic to enter through the HAQQ Partner Relayer.

This setup is derived from Jito Foundation's relayer operating guide:
https://jito-foundation.gitbook.io/mev/jito-relayer/running-a-relayer

## Traffic Flow

```text
Your Solana clients / private RPC
        |
        | TPU QUIC
        v
Your HAQQ Partner Relayer
        |
        | validator gRPC subscription
        v
Your validator

Your HAQQ Partner Relayer
        |
        | outbound gRPC: HAQQ packet stream + interest filters
        v
HAQQ partner-txn-router
```

The validator connects to the relayer's local validator-facing gRPC service.
The relayer receives TPU QUIC packets, forwards packets to the connected
validator, filters packets by HAQQ's account/program interest sets, and streams
matching packets to HAQQ.

## Choose a Deployment Mode

### Co-Hosted Validator And Relayer

Use this when your relayer and validator run on the same host. This is the
lowest-latency and simplest setup for validator partners.

Set the relayer gRPC bind address to loopback:

```shell
GRPC_BIND_IP=127.0.0.1
GRPC_BIND_PORT=11226
```

Add the relayer URL to your validator:

```shell
--relayer-url http://127.0.0.1:11226
```

If your validator also serves private RPC traffic that should route through the
relayer, point your RPC sender at the relayer TPU QUIC socket:

```shell
--rpc-send-transaction-tpu-peer 127.0.0.1:11228
```

### Separate Relayer Host

Use this when your relayer runs on a different machine than your validator.

Your validator must be able to reach the relayer gRPC port:

```shell
--relayer-url http://<relayer-private-ip>:11226
```

Your relayer must advertise the public IPv4 address where TPU QUIC traffic can
arrive:

```shell
PUBLIC_IP=<relayer-public-ipv4>
GRPC_BIND_IP=0.0.0.0
GRPC_BIND_PORT=11226
```

Use firewall rules so `GRPC_BIND_PORT` is reachable only by your validator.
Do not expose the validator-facing gRPC port broadly.

## Relayer Runtime Config

Generate runtime files:

```shell
./scripts/init-partner-router-config.sh
```

Then edit `config/partner-router.env` with the endpoint and values assigned to
you during HAQQ onboarding:

```shell
PARTNER_ROUTER_URL=https://<assigned-router-host>:443
PARTNER_ROUTER_PROTOCOL=haqq
PUBLIC_IP=<relayer-public-ipv4>
RPC_SERVERS=<validator-or-private-rpc-url>
WEBSOCKET_SERVERS=<matching-websocket-url>
GRPC_BIND_IP=127.0.0.1
GRPC_BIND_PORT=11226
```

For a separate relayer host, set `GRPC_BIND_IP=0.0.0.0` and restrict access at
the firewall.

Optional validator allowlist for your validator identity:

```shell
ALLOWED_VALIDATORS=<validator-identity-pubkey>
```

If unset, the relayer follows the upstream leader-schedule-based validator
authorization behavior. Setting this is clearer for partner-operated relayers
with a known validator identity.

## Required Ports

Open these on your relayer host:

| Port | Protocol | Purpose |
| --- | --- | --- |
| `TPU_QUIC_PORT` | UDP | TPU packets entering the relayer. Default: `11228`. |
| `TPU_QUIC_FWD_PORT` | UDP | Forwarded TPU packets. Default: `11229`. |
| `GRPC_BIND_PORT` | TCP | Validator subscribes to relayer packets. Default: `11226`. |
| `WEBSERVER_BIND_ADDR` | TCP | Local diagnostics. Default: `11227`. |

For co-hosted deployments, keep `GRPC_BIND_PORT` on loopback. For separate-host
deployments, allow it only from your validator host.

Your relayer also needs outbound access to:

- `PARTNER_ROUTER_URL`
- `PARTNER_ROUTER_AUTH_SERVICE_URL`, if configured separately
- `RPC_SERVERS`
- `WEBSOCKET_SERVERS`

## RPC Requirements

Use low-latency RPC/WebSocket endpoints that stay near the network tip. A stale
RPC can make your relayer forward at the wrong time or miss lookup-table state.

Preferred options:

- your co-hosted validator RPC/WebSocket
- private RPC in the same region
- multiple RPC/WebSocket endpoints listed in matching order

## Systemd Example

Install the binary and config on your relayer host:

```shell
sudo mkdir -p /etc/haqq-partner-relayer
sudo cp config/partner-router.env /etc/haqq-partner-relayer/partner-router.env
sudo cp -r config/keys /etc/haqq-partner-relayer/
sudo cp -r config/solana /etc/haqq-partner-relayer/
sudo cp target/release/haqq-partner-relayer /usr/local/bin/haqq-partner-relayer
```

Example unit:

```ini
[Unit]
Description=HAQQ Partner Relayer
Requires=network-online.target
After=network-online.target

[Service]
Type=exec
User=solana
Restart=on-failure
Environment=RUST_LOG=info
EnvironmentFile=/etc/haqq-partner-relayer/partner-router.env
ExecStart=/usr/local/bin/haqq-partner-relayer \
  --keypair-path=/etc/haqq-partner-relayer/solana/id.json \
  --signing-key-pem-path=/etc/haqq-partner-relayer/keys/signing-private.pem \
  --verifying-key-pem-path=/etc/haqq-partner-relayer/keys/signing-public.pem

[Install]
WantedBy=multi-user.target
```

## Operational Checks

Check relayer health from your relayer host:

```shell
curl -fsS http://127.0.0.1:11227/status
curl -fsS http://127.0.0.1:11227/health
```

Expected behavior:

- your validator is connected to the relayer
- your relayer slot is healthy
- your relayer is connected to HAQQ
- packet counters increase when transactions hit your relayer TPU sockets

## Time Sync

Run chrony or another NTP client on your validator and relayer hosts. Tight time
sync helps packet timing and operational debugging.

## Notes

- This relayer is useful when it is connected to your block-producing validator,
  a private RPC path sending transactions to its TPU socket, or both.
- HAQQ does not need inbound access to your relayer. Your relayer opens outbound
  gRPC streams to HAQQ's `partner-txn-router`.
- Run jito-solana v4.2.2 or later on the validator. Earlier versions truncate
  packets from the relayer to 1232 bytes, which breaks v1 transactions larger
  than that.
- Keep your runtime keys and `.env` files private.
