# HAQQ Partner Relayer

This repository packages the Jito transaction relayer as a public connector for
`partner-txn-router`. It receives Solana TPU QUIC traffic, authenticates to the
partner router with a Solana identity keypair, subscribes to the router's
account/program interest filters, and streams matching packets over the HAQQ
gRPC API. `REVSHARE_ADDRESS` can be attached as optional packet metadata.

The upstream Jito relayer behavior is preserved. Existing `BLOCK_ENGINE_URL`
configuration still works. Public partner-router onboarding should use
`PARTNER_ROUTER_URL` and `PARTNER_ROUTER_PROTOCOL=haqq`.

## Quick Start

```shell
git clone https://github.com/HAQQ-Studios/haqq-partner-relayer.git
cd haqq-partner-relayer
./scripts/init-partner-router-config.sh
```

Send the printed `relayer_pubkey` to the partner-router operator for
allowlisting, then edit `config/partner-router.env` with the assigned endpoint,
your public IPv4 address, and your Solana RPC/WebSocket URLs.

Run with Docker on Linux:

```shell
docker compose up --build
```

Run from source:

```shell
set -a
. ./config/partner-router.env
set +a
cargo run --release -p haqq-partner-relayer
```

Diagnostics are exposed at:

```shell
curl -fsS http://127.0.0.1:11227/status
```

## Required Runtime Files

Generate these with `./scripts/init-partner-router-config.sh`:

- `config/partner-router.env`
- `config/solana/id.json`
- `config/keys/signing-private.pem`
- `config/keys/signing-public.pem`

These files are ignored by git and must not be committed.

## Environment Configuration

The public template is committed at:

- `config/partner-router.env.example`

The runtime env file is generated locally at:

- `config/partner-router.env`

Run `./scripts/init-partner-router-config.sh` to create the runtime env file and
local keys, then edit `config/partner-router.env` with the endpoint and Solana
RPC values assigned during onboarding. At minimum, operators should review:

- `PARTNER_ROUTER_URL`
- `PARTNER_ROUTER_PROTOCOL=haqq`
- `PUBLIC_IP`
- `RPC_SERVERS`
- `WEBSOCKET_SERVERS`
- `REVSHARE_ADDRESS`, optional

See [Partner router connection guide](docs/PARTNER_ROUTER.md) for the full
configuration reference.

## Documentation

- [Partner router connection guide](docs/PARTNER_ROUTER.md)
- [Validator partner connection guide](docs/VALIDATOR_CONNECTION.md)
- [Operator launch checklist](docs/OPERATOR_LAUNCH_CHECKLIST.md)
- [Security notes](security.md)

## Transaction v1 Support

Solana's v1 transaction format ([SIMD-0385](https://github.com/solana-foundation/solana-improvement-documents/blob/main/proposals/0385-transaction-v1.md):
up to 4096 bytes, version byte `0x81`, no address lookup tables) has been live
on mainnet since epoch 1035. The relayer handles legacy, v0 and v1 transactions:

- TPU QUIC listeners accept transactions up to 4096 bytes. The previous limit
  was 1232 bytes, and larger streams were rejected.
- Dedup and signature verification use Agave 4.4.2's `solana-perf`, which
  parses all three formats.
- Account/program interest filters, `FORWARD_ALL` and `OFAC_ADDRESSES` decode
  v1 transactions. v1 has no lookup tables, so only its static keys are checked.
- Packets are forwarded to validators and to the partner router unchanged.

Requirements on the other side of the relayer:

- Connected validators must run jito-solana v4.2.2 or later. Earlier versions
  truncate relayer packets to 1232 bytes, which breaks larger v1 transactions.
- The partner router must accept packets up to 4096 bytes in the v1 format.

## Building

The Rust toolchain is pinned in `rust-toolchain.toml` (1.98.1). The Solana
crates match Agave 4.4.2.

```shell
cargo build --release
cargo test
```

The Jito-compatible protobuf definitions used by `partner-txn-router` are
vendored under `jito-protos/protos`. The public HAQQ ingestion proto is
vendored at `protos/haqq.proto`.

## Public Launch Checklist

Before publishing a public repository:

1. Run `./scripts/check-public-ready.sh`.
2. Verify no runtime keys, API keys, RPC tokens, or private endpoints are
   committed.
3. Confirm the partner-router endpoint is served over TLS for internet-facing
   traffic.
4. Confirm the partner router validates and allowlists relayer identities.
5. Confirm the assigned listener exposes HAQQ plus block-engine-compatible
   interest-filter RPCs.
6. Publish onboarding instructions for receiving an assigned endpoint and
   allowlist approval.

## Attribution

This repository is based on the upstream
[Jito Relayer](https://github.com/jito-foundation/jito-relayer) from Jito
Foundation. HAQQ has heavily modified it to connect external operators to
`partner-txn-router` with HAQQ packet streaming and partner-router onboarding.

The original Jito Relayer acts as a transaction processing unit proxy for
Solana validators. Original setup material is available from Jito's
documentation:
https://jito-foundation.gitbook.io/mev/jito-relayer/running-a-relayer
