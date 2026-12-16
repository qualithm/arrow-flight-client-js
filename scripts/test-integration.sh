#!/usr/bin/env sh
# Start the pinned Flight server, run the integration suite against it, and stop it again.
# Arguments are passed on to vitest.
set -eu

root="$(cd "$(dirname "$0")/.." && pwd)"
compose="docker compose -f $root/docker-compose.test.yaml"

finish() {
  code=$?
  [ "$code" -eq 0 ] || $compose logs --tail 100 >&2 || true
  $compose down --timeout 0 --volumes --remove-orphans || true
  exit "$code"
}
trap finish EXIT

$compose up -d --wait --quiet-pull

cd "$root"
# The image has no shell for a health check, so the suite waits for the server itself.
FLIGHT_REQUIRED=1 bun run test:integration "$@"
