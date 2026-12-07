#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

mkdir -p config/keys config/solana
umask 077

if [[ ! -f config/partner-router.env ]]; then
  cp config/partner-router.env.example config/partner-router.env
  chmod 600 config/partner-router.env
  echo "created config/partner-router.env"
fi

if [[ ! -f config/keys/signing-private.pem ]]; then
  openssl genrsa -out config/keys/signing-private.pem 2048
  chmod 600 config/keys/signing-private.pem
  echo "created config/keys/signing-private.pem"
fi

if [[ ! -f config/keys/signing-public.pem ]]; then
  openssl rsa \
    -in config/keys/signing-private.pem \
    -pubout \
    -out config/keys/signing-public.pem
  echo "created config/keys/signing-public.pem"
fi

if [[ ! -f config/solana/id.json ]]; then
  if ! command -v solana-keygen >/dev/null 2>&1; then
    echo "solana-keygen is required to create config/solana/id.json" >&2
    exit 1
  fi
  solana-keygen new --no-bip39-passphrase --silent --outfile config/solana/id.json
  chmod 600 config/solana/id.json
  echo "created config/solana/id.json"
fi

if command -v solana-keygen >/dev/null 2>&1; then
  pubkey="$(solana-keygen pubkey config/solana/id.json)"
  echo "relayer_pubkey=${pubkey}"
  echo "send this pubkey to the partner-router operator for allowlisting"
fi
