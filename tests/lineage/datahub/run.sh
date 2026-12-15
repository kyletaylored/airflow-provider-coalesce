#!/usr/bin/env bash
# The DataHub lineage test: start DataHub's backend with Docker (GMS with MySQL, OpenSearch and Kafka, from
# the quickstart compose file of a pinned release), wait for GMS, run tests/lineage/datahub, then stop it.
# DataHub needs about 8 GB of memory for Docker. KEEP_DATAHUB=1 leaves it running, with GMS on
# http://localhost:8080. Extra arguments go to pytest.
set -euo pipefail
cd "$(dirname "$0")/../../.."

export DATAHUB_VERSION="${DATAHUB_VERSION:-v1.9.1}"
cache="${XDG_CACHE_HOME:-$HOME/.cache}/airflow-provider-coalesce/datahub-$DATAHUB_VERSION"
compose_file="$cache/docker-compose.yml"
if [ ! -f "$compose_file" ]; then
  mkdir -p "$cache/home"
  curl -fsSL "https://raw.githubusercontent.com/datahub-project/datahub/$DATAHUB_VERSION/docker/quickstart/docker-compose.quickstart-profile.yml" \
    | sed "s#\${HOME}#$cache/home#g" >"$compose_file"
fi
# Only used to sign tokens, and the quickstart runs without auth.
export DATAHUB_TOKEN_SERVICE_SALT="${DATAHUB_TOKEN_SERVICE_SALT:-$(openssl rand -hex 16)}"
export DATAHUB_TOKEN_SERVICE_SIGNING_KEY="${DATAHUB_TOKEN_SERVICE_SIGNING_KEY:-$(openssl rand -hex 32)}"
compose=(docker compose -p airflow-provider-coalesce-datahub -f "$compose_file" --profile quickstart-backend)

# GMS, and through depends_on MySQL, OpenSearch, Kafka and the system-update job; not the actions service.
"${compose[@]}" up -d datahub-gms-quickstart
trap '[ "${KEEP_DATAHUB:-}" = 1 ] || "${compose[@]}" down -v' EXIT
for _ in $(seq 1 180); do
  curl -sf http://localhost:8080/health >/dev/null && break
  sleep 5
done
if ! curl -sf http://localhost:8080/health >/dev/null; then
  echo "DataHub GMS didn't become healthy" >&2
  "${compose[@]}" ps >&2
  "${compose[@]}" logs --tail 100 datahub-gms-quickstart system-update-quickstart >&2
  exit 1
fi

python -m pytest -m lineage tests/lineage/datahub "$@" || {
  status=$?
  "${compose[@]}" logs --tail 200 datahub-gms-quickstart >&2
  exit "$status"
}
