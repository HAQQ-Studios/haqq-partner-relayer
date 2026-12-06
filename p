#!/usr/bin/env sh
set -e

TAG="${TAG:-${USER}-dev}"
ORG="${ORG:-haqq}"


COMPOSE_DOCKER_CLI_BUILD=1 \
  DOCKER_BUILDKIT=1 \
  TAG="${TAG}" \
  ORG="${ORG}" \
  docker compose build --progress=plain

docker push ${ORG}/haqq-partner-relayer:${TAG}
