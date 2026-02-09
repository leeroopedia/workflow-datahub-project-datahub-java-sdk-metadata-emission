#!/usr/bin/env bash
# Run the REST emitter example against a DataHub GMS instance.
#
# Usage:
#   ./scripts/run-rest-example.sh
#   ./scripts/run-rest-example.sh http://my-datahub:8080
#   ./scripts/run-rest-example.sh http://my-datahub:8080 my-auth-token

set -euo pipefail

SERVER="${1:-http://localhost:8080}"
TOKEN="${2:-}"

ARGS="-Ddatahub.server=${SERVER}"
if [ -n "$TOKEN" ]; then
    ARGS="${ARGS} -Ddatahub.token=${TOKEN}"
fi

echo "Running REST emitter example against ${SERVER}"
./gradlew runRestExample ${ARGS}
