# Runtime signing keys

This directory is intentionally empty in git. Generate local runtime keys with:

```shell
./scripts/init-partner-router-config.sh
```

The generated PEM files sign validator-facing relayer auth tokens. They are not
the partner-router onboarding identity; that identity is `config/solana/id.json`.
