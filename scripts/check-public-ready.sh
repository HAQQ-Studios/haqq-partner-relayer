#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

failed=0

fail() {
  echo "$1"
  failed=1
}

check_ignored_or_absent() {
  local path="$1"
  if [[ ! -e "$path" ]]; then
    return
  fi
  if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    if ! git check-ignore -q "$path"; then
      fail "runtime file is not ignored: $path"
    fi
  else
    echo "runtime file exists locally: $path"
  fi
}

check_ignored_or_absent config/partner-router.env
check_ignored_or_absent config/keys/signing-private.pem
check_ignored_or_absent config/keys/signing-public.pem
check_ignored_or_absent config/solana/id.json

if [[ ! -f protos/haqq.proto ]]; then
  echo "missing: protos/haqq.proto"
  failed=1
fi

for proto in auth block block_engine bundle packet relayer searcher shared; do
  if [[ ! -f "jito-protos/protos/${proto}.proto" ]]; then
    fail "missing: jito-protos/protos/${proto}.proto"
  fi
done

if rg -n --hidden --glob '!target/**' --glob '!Cargo.lock' \
  --glob '!config/partner-router.env' \
  --glob '!config/partner-router.env.example' \
  --glob '!config/keys/*.pem' \
  --glob '!config/solana/*.json' \
  'BEGIN (RSA )?PRIVATE KEY|api[_-]?key[[:space:]]*=[[:space:]]*["'\''][^"'\'']+["'\'']|PARTNER_ROUTER_URL=https?://[^<[:space:]]+' .; then
  echo "potential secret material matched above; review before publishing"
  failed=1
fi

if [[ "$failed" -ne 0 ]]; then
  exit 1
fi

echo "public readiness checks passed"
