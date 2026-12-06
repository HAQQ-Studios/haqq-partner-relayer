# Relayer identity

This directory is intentionally empty in git. Generate a relayer keypair with:

```shell
./scripts/init-partner-router-config.sh
```

Send the resulting public key to the partner-router operator for allowlisting:

```shell
solana-keygen pubkey config/solana/id.json
```
