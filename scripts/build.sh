#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT/frontend"
npm install
npm run build
cd "$ROOT"
echo "Frontend build completed. Deploy the repository root as a Databricks App."
