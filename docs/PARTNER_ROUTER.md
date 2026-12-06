# Partner Router Connection Guide

This relayer can forward its TPU QUIC packet stream to a partner-txn-router
that implements HAQQ packet streaming plus the Jito-compatible auth and interest
filter APIs.

## How the connection works

1. The relayer starts TPU QUIC listeners and receives Solana packets.
2. The relayer authenticates to the partner router with the Solana keypair in
   `config/solana/id.json`.
3. The partner router returns account/program interest filters over the
   Jito-compatible `BlockEngineRelayer` service.
4. The relayer filters packets locally and streams matching packets through
   `haqq.HaqqRelayer.CreateStream`.
5. The relayer refreshes auth tokens while the stream remains open.

## Onboarding Checklist

1. Clone the repository:

   ```shell
   git clone https://github.com/HAQQ-Studios/haqq-partner-relayer.git
   cd haqq-partner-relayer
   ```

2. Generate local runtime files:

   ```shell
   ./scripts/init-partner-router-config.sh
   ```

3. Send the printed `relayer_pubkey` to the partner-router operator for
   allowlisting.

4. Edit `config/partner-router.env`:

   ```shell
   PARTNER_ROUTER_URL=https://<assigned-router-host>:443
   PARTNER_ROUTER_PROTOCOL=haqq
   PUBLIC_IP=<your-public-ipv4>
   RPC_SERVERS=<your-solana-rpc-url>
   WEBSOCKET_SERVERS=<matching-solana-websocket-url>
   ```

   `REVSHARE_ADDRESS=<your-solana-wallet-pubkey>` is optional. Partner payouts
   are handled through the monthly remittance process.

5. Open firewall ports:

   - UDP `TPU_QUIC_PORT..TPU_QUIC_PORT + NUM_TPU_QUIC_SERVERS - 1`
   - UDP `TPU_QUIC_FWD_PORT..TPU_QUIC_FWD_PORT + NUM_TPU_FWD_QUIC_SERVERS - 1`
   - TCP `GRPC_BIND_PORT` only when a validator will subscribe to this relayer
   - TCP diagnostics only on a private network or behind access control

6. Run with Docker on Linux. The compose file uses host networking so UDP TPU
   port ranges do not need to be duplicated in Docker port mappings:

   ```shell
   docker compose up --build
   ```

   Or run from source:

   ```shell
   set -a
   . ./config/partner-router.env
   set +a
   cargo run --release -p haqq-partner-relayer
   ```

7. Check health:

   ```shell
   curl -fsS http://127.0.0.1:11227/status
   ```

## Required Partner-Router Settings

The partner router must allowlist the relayer identity pubkey and expose:

- `auth.AuthService.GenerateAuthChallenge`
- `auth.AuthService.GenerateAuthTokens`
- `auth.AuthService.RefreshAccessToken`
- `block_engine.BlockEngineRelayer.SubscribeAccountsOfInterest`
- `block_engine.BlockEngineRelayer.SubscribeProgramsOfInterest`
- `haqq.HaqqRelayer.CreateStream`

For compatibility or private deployments, the relayer can still use
`PARTNER_ROUTER_PROTOCOL=block-engine`, but revshare metadata is only guaranteed
on the HAQQ path when `REVSHARE_ADDRESS` is set.

The public HAQQ proto is vendored at `protos/haqq.proto` for direct integrators.
Normal relayer users do not need to generate code from it; they only set
the assigned endpoint and runtime config.

For internet-facing deployments, serve gRPC over TLS or place the router behind
a TLS-capable load balancer that supports HTTP/2 gRPC.

Packets are forwarded unchanged and can be up to 4096 bytes: the relayer accepts
v1 transactions (SIMD-0385) as well as legacy and v0. The router must accept
packets of that size and parse the v1 format.

## Relayer Identity

The public key printed by `scripts/init-partner-router-config.sh` is the identity
the partner router must allowlist. Rotate it by replacing `config/solana/id.json`
and asking the operator to update the allowlist.

The PEM files under `config/keys` are used only by the relayer's local
validator-facing auth service. They are still secret and must not be committed.

For validator wiring, co-hosted/separate-host topology, and firewall details,
see [Validator partner connection guide](VALIDATOR_CONNECTION.md).

## Configuration Reference

| Variable | Purpose |
| --- | --- |
| `PARTNER_ROUTER_URL` | Partner router gRPC endpoint. |
| `PARTNER_ROUTER_AUTH_SERVICE_URL` | Optional separate auth endpoint. |
| `PARTNER_ROUTER_PROTOCOL` | `haqq` for public revshare packet streaming; `block-engine` for legacy compatibility. |
| `REVSHARE_ADDRESS` | Optional Solana pubkey attached to HAQQ packets as metadata. |
| `PUBLIC_IP` | IPv4 address advertised for incoming TPU QUIC traffic. |
| `RPC_SERVERS` | Space-separated Solana RPC URLs. |
| `WEBSOCKET_SERVERS` | Space-separated WebSocket URLs matching `RPC_SERVERS`. |
| `TPU_QUIC_PORT` | First incoming TPU QUIC UDP port. |
| `NUM_TPU_QUIC_SERVERS` | Number of sequential TPU QUIC ports. |
| `TPU_QUIC_FWD_PORT` | First incoming TPU forward QUIC UDP port. |
| `NUM_TPU_FWD_QUIC_SERVERS` | Number of sequential TPU forward QUIC ports. |
| `GRPC_BIND_PORT` | Local validator-facing relayer gRPC port. |
| `WEBSERVER_BIND_ADDR` | Local diagnostics bind address. |
| `DISABLE_MEMPOOL` | Must be `false` to forward to the partner router. |

## Troubleshooting

- `permission denied` during auth: the relayer pubkey is not allowlisted or the
  wrong keypair is mounted at `KEYPAIR_PATH`.
- `block engine is unhealthy`: the partner router has accepted gRPC but its
  ingress path is not ready.
- `transport error`: verify the endpoint scheme. Use `https://` for TLS and
  `http://` for plaintext h2c.
- `/health` stays `unhealthy`: verify RPC/WebSocket endpoints and that the
  partner-router connection is established.
- No packets arrive at the partner router: verify UDP firewall rules, `PUBLIC_IP`,
  and that clients or validators are actually sending traffic to the relayer TPU
  ports.
