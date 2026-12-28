#!/usr/bin/env bash
# Snapshot a live Nodus OpenAPI spec into docs/openapi/<version>.json so it
# becomes permanently browsable in /api/docs under "Archive — <version>".
#
# Usage:
#   ./scripts/snapshot-openapi.sh v0.2.0 [https://nodus.luxuride.eu/api/openapi.json]
set -euo pipefail

VERSION="${1:?usage: $0 <version> [openapi_url]}"
URL="${2:-http://127.0.0.1:3001/api/openapi.json}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="${ROOT}/docs/openapi/${VERSION}.json"

mkdir -p "$(dirname "$OUT")"
curl -fsSL "$URL" | python3 -m json.tool > "$OUT"
echo "Saved OpenAPI snapshot to $OUT"
