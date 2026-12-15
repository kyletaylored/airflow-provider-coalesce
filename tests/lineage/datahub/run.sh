#!/usr/bin/env bash
# The DataHub lineage test: start what DataHub's GMS needs from the quickstart-postgres profile of a pinned
# release (Postgres, OpenSearch, the system-update job and GMS, which uses Postgres as its queue instead of
# Kafka), wait for GMS, run tests/lineage/datahub, then stop it. KEEP_DATAHUB=1 leaves it running, with GMS on
# http://localhost:8080. Extra arguments go to pytest. `run.sh pull` only pulls the images, so CI can do that
# while it installs Airflow.
set -euo pipefail
cd "$(dirname "$0")/../../.."
source tests/lineage/lib.sh

DATAHUB_VERSION="${DATAHUB_VERSION:-v1.9.1}"
cache="${XDG_CACHE_HOME:-$HOME/.cache}/airflow-provider-coalesce/datahub-$DATAHUB_VERSION"
compose_file="$cache/docker-compose.yml"
if [ ! -f "$compose_file" ]; then
  group "Render DataHub's quickstart-postgres profile"
  # The profile is split across docker/profiles and the env files beside it, so render it into one file:
  # DataHub's mounts go under the cache instead of $HOME, and GMS runs without auth, as in the quickstart.
  # The token-service values only sign tokens, which nothing uses without auth.
  rm -rf "$cache/src"
  mkdir -p "$cache/home"
  git clone -q --depth 1 --branch "$DATAHUB_VERSION" --filter=blob:none --sparse \
    https://github.com/datahub-project/datahub.git "$cache/src"
  git -C "$cache/src" sparse-checkout set docker
  (
    cd "$cache/src/docker/profiles"
    DATAHUB_VERSION="$DATAHUB_VERSION" \
      DATAHUB_TOKEN_SERVICE_SALT="$(openssl rand -hex 16)" DATAHUB_TOKEN_SERVICE_SIGNING_KEY="$(openssl rand -hex 32)" \
      docker compose --profile quickstart-postgres config
  ) | sed -e "s#$HOME/#$cache/home/#g" \
    -e 's/METADATA_SERVICE_AUTH_ENABLED: "true"/METADATA_SERVICE_AUTH_ENABLED: "false"/' >"$compose_file.tmp"
  mv "$compose_file.tmp" "$compose_file"
  endgroup
fi
compose=(docker compose -p airflow-provider-coalesce-datahub -f "$compose_file" --profile quickstart-postgres)
services=(postgres opensearch system-update-quickstart-postgres datahub-gms-quickstart-postgres)

if [ "${1:-}" = pull ]; then
  # One line per image, not per layer; a failed pull still prints its error.
  "${compose[@]}" pull --quiet "${services[@]}"
  exit
fi

stop() {
  [ "${KEEP_DATAHUB:-}" = 1 ] && return
  group "Stop DataHub"
  "${compose[@]}" down -v
  endgroup
}

# GMS, and through depends_on Postgres, OpenSearch and the system-update job; not the frontend or actions.
group "Start DataHub"
"${compose[@]}" up -d --quiet-pull datahub-gms-quickstart-postgres
trap stop EXIT
for _ in $(seq 1 180); do
  curl -sf http://localhost:8080/health >/dev/null && break
  sleep 5
done
endgroup
if ! curl -sf http://localhost:8080/health >/dev/null; then
  echo "DataHub GMS didn't become healthy" >&2
  "${compose[@]}" ps -a >&2
  "${compose[@]}" logs --tail 100 datahub-gms-quickstart-postgres system-update-quickstart-postgres >&2
  exit 1
fi

python -m pytest -m lineage tests/lineage/datahub "$@" || {
  status=$?
  "${compose[@]}" logs --tail 200 datahub-gms-quickstart-postgres >&2
  exit "$status"
}
