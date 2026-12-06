# Security

This repository is intended to be safe to publish and clone. Runtime keys,
partner-router endpoints, API keys, and local `.env` files must not be
committed.

Before publishing a fork, run:

```shell
./scripts/check-public-ready.sh
```

For public partner-router deployments:

- Use TLS for internet-facing gRPC endpoints.
- Allowlist relayer pubkeys server-side.
- Rotate relayer identities by replacing `config/solana/id.json`.
- Never reuse example or development keys in production.
- Keep diagnostics ports private or behind access control.

The upstream Jito Relayer bug bounty program is managed by Immunefi:
https://immunefi.com/bug-bounty/jito/information/

## Attribution

This repository is derived from the upstream Jito Foundation relayer:
https://github.com/jito-foundation/jito-relayer
