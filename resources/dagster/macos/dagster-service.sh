#!/bin/bash
# Invoked by an owner-installed launch agent; no credentials appear in the plist.
set -euo pipefail
: "${ECOMEDALLION_ROOT:?Set ECOMEDALLION_ROOT}"
: "${DAGSTER_HOME:?Set DAGSTER_HOME}"
cd "$ECOMEDALLION_ROOT"
if [[ -f worker.env ]]; then
  set -a
  # shellcheck disable=SC1091
  source ./worker.env
  set +a
fi
if [[ -n "${DAGSTER_CODE_FILE:-}" ]]; then
  code_args=(-f "$DAGSTER_CODE_FILE" -a defs)
else
  code_args=(-m fred_pipeline.orchestration.definitions -a defs)
fi
case "${1:-}" in
  daemon)
    exec "$ECOMEDALLION_ROOT/.venv/bin/dagster-daemon" run "${code_args[@]}"
    ;;
  webserver)
    exec "$ECOMEDALLION_ROOT/.venv/bin/dagster-webserver" "${code_args[@]}" --host 127.0.0.1 --port "${DAGSTER_WEB_PORT:-3000}"
    ;;
  *) printf 'Expected daemon or webserver\n' >&2; exit 2 ;;
esac
