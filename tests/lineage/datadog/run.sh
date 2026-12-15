#!/usr/bin/env bash
# The Datadog lineage test: send the DAG's OpenLineage events to Datadog with the datadog transport, then read
# the Data Jobs Monitoring spans back. Needs DD_API_KEY, DD_APP_KEY (with the apm_read scope) and DD_SITE in
# the environment; nothing to start locally. Extra arguments go to pytest.
set -euo pipefail
cd "$(dirname "$0")/../../.."

missing=()
for var in DD_API_KEY DD_APP_KEY DD_SITE; do
  [ -n "${!var:-}" ] || missing+=("$var")
done
if [ "${#missing[@]}" -gt 0 ]; then
  echo "Set ${missing[*]} to run the Datadog lineage test." >&2
  exit 1
fi

python -m pytest -m lineage tests/lineage/datadog "$@"
