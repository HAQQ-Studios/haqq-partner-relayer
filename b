#!/usr/bin/env bash
set -euo pipefail

TAG="${TAG:-local}"
ORG="${ORG:-haqq}"

if [[ ! $(uname) =~ ^(Linux|Darwin)$ ]]; then
    echo "unsupported os found"
    exit 1
fi

if [[ ! -f config/partner-router.env ]]; then
  echo "missing config/partner-router.env"
  echo "run ./scripts/init-partner-router-config.sh and fill in the partner-router values"
  exit 1
fi

# Build and run. The compose file uses host networking on Linux.
DOCKER_BUILDKIT=1 \
  BUILDKIT_PROGRESS=plain \
  TAG="${TAG}" \
  ORG="${ORG}" \
  docker compose up --build --remove-orphans
