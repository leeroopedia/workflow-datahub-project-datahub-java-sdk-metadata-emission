#!/usr/bin/env bash
# Run the File emitter example and optionally ingest the output into DataHub.
#
# Usage:
#   ./scripts/run-file-example.sh
#   ./scripts/run-file-example.sh --ingest    # Also run datahub ingest after

set -euo pipefail

OUTPUT_FILE="output/metadata_output.json"

echo "Running File emitter example..."
./gradlew runFileExample -Doutput.file="${OUTPUT_FILE}"

echo ""
echo "Output written to: ${OUTPUT_FILE}"

if [ "${1:-}" = "--ingest" ]; then
    echo ""
    echo "Ingesting output into DataHub..."
    datahub ingest -c config/file-ingest-recipe.yml
else
    echo ""
    echo "To ingest this file into DataHub, run:"
    echo "  datahub ingest -c config/file-ingest-recipe.yml"
fi
