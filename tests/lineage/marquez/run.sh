#!/usr/bin/env bash
# The Marquez lineage test: start Marquez with Docker, wait for it, run tests/lineage/marquez, then stop it.
# Needs Airflow 3 and the OpenLineage provider installed (see CONTRIBUTING.md). KEEP_MARQUEZ=1 leaves
# Marquez running, with its API on http://localhost:5000. Extra arguments go to pytest.
set -euo pipefail
cd "$(dirname "$0")/../../.."
source tests/lineage/lib.sh
compose=(docker compose -f tests/lineage/marquez/docker-compose.yml)

stop() {
  [ "${KEEP_MARQUEZ:-}" = 1 ] && return
  group "Stop Marquez"
  "${compose[@]}" down -v
  endgroup
}

group "Start Marquez"
# --quiet-pull: no per-layer progress; a failed pull still prints its error.
"${compose[@]}" up -d --quiet-pull
trap stop EXIT
for _ in $(seq 1 90); do
  curl -sf http://localhost:5001/healthcheck >/dev/null && break
  sleep 2
done
endgroup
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
