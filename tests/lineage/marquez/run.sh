#!/usr/bin/env bash
# The Marquez lineage test: start Marquez with Docker, wait for it, run tests/lineage/marquez, then stop it.
# Needs Airflow 3 and the OpenLineage provider installed (see CONTRIBUTING.md). KEEP_MARQUEZ=1 leaves
# Marquez running, with its API on http://localhost:5000. Extra arguments go to pytest.
set -euo pipefail
cd "$(dirname "$0")/../../.."
compose=(docker compose -f tests/lineage/marquez/docker-compose.yml)

"${compose[@]}" up -d
trap '[ "${KEEP_MARQUEZ:-}" = 1 ] || "${compose[@]}" down -v' EXIT
for _ in $(seq 1 90); do
  curl -sf http://localhost:5001/healthcheck >/dev/null && break
  sleep 2
done
if ! curl -sf http://localhost:5001/healthcheck >/dev/null; then
  echo "Marquez didn't become healthy" >&2
  "${compose[@]}" logs --tail 100 marquez >&2
  exit 1
fi

python -m pytest -m lineage tests/lineage/marquez "$@" || {
  status=$?
  "${compose[@]}" logs --tail 100 marquez >&2
  exit "$status"
}
