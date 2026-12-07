# Security

Runtime keys, partner-router endpoints, API keys, and local `.env` files must
never be committed. Before publishing or opening a PR, run:

```shell
./scripts/check-public-ready.sh
```

Operational security guidelines:

- Serve internet-facing gRPC endpoints over TLS (`https://`).
- Allowlist relayer identity pubkeys server-side; rotate by replacing
  `config/solana/id.json`.
- Keep `GRPC_BIND_IP=127.0.0.1` when co-hosted, or firewall `GRPC_BIND_PORT` to
  your validator IP only.
- Keep `WEBSERVER_BIND_ADDR` on loopback or behind private access control.

To report security issues in HAQQ's changes, contact the HAQQ engineering team
directly. Upstream Jito Relayer security reports are handled via Jito's Immunefi
program: https://immunefi.com/bug-bounty/jito/information/
