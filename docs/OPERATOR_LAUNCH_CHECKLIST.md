# Operator Launch Checklist

Use this checklist before advertising a partner-router endpoint to external
relayer operators.

## Relayer Repository

- Runtime secrets are ignored by git:
  - `config/partner-router.env`
  - `config/keys/*.pem`
  - `config/solana/*.json`
- `README.md` points users at `scripts/init-partner-router-config.sh`.
- `config/partner-router.env.example` contains placeholders only.
- CI uses public GitHub-hosted runners or documented self-hosted runners.
- Releases publish a Linux binary and, optionally, a container image.

## Partner Router Service

- gRPC is served over TLS for internet-facing traffic.
- Relayer identities are allowlisted by Solana pubkey.
- Auth tokens are signed or otherwise validated server-side on every protected
  RPC. Do not accept unsigned or client-forged bearer tokens.
- Auth challenge TTLs and per-IP challenge limits are configured.
- Listener ports are assigned per partner or through the partner directory.
- Account/program interest filters are published before accepting packet streams.
- Packet streams accept packets up to 4096 bytes and the v1 transaction format
  (SIMD-0385).
- Public relayer listeners expose `haqq.HaqqRelayer.CreateStream` and the
  block-engine-compatible interest filter RPCs on the assigned endpoint.
- Optional revshare address metadata is accepted when provided; partner payouts
  are handled through monthly remittance.
- Ingress readiness returns `unavailable` until simulator/backrun intake is
  ready to receive packets.

## Onboarding Flow

1. Partner runs `./scripts/init-partner-router-config.sh`.
2. Partner sends the printed relayer pubkey.
3. Operator allowlists the pubkey and assigns endpoint/port details.
4. Partner sets `PARTNER_ROUTER_URL`, `PARTNER_ROUTER_PROTOCOL=haqq`,
   `PUBLIC_IP`, `RPC_SERVERS`, and `WEBSOCKET_SERVERS`.
5. Partner starts the relayer and checks `/status`.
6. Operator confirms auth success, filter subscription, packet stream open, and
   nonzero accepted packet counters.

## Operations

- Publish supported endpoint schemes: `https://` for TLS, `http://` only for
  private plaintext h2c.
- Document firewall requirements for TPU QUIC UDP ranges.
- Monitor auth failures, stream opens/closes, duplicate rates, queue failures,
  and ingress readiness.
- Provide a rotation process for compromised or decommissioned relayer pubkeys.
