#!/usr/bin/env bash
# Runs the whole pipeline against the mock Impala source and prints the report.
set -euo pipefail
cd "$(dirname "$0")/.."

export PYTHONPATH=src
export ANALYZER_DATA_DIR="${ANALYZER_DATA_DIR:-data}"
PORT="${MOCK_PORT:-25000}"
export ANALYZER_SOURCE_URL="http://127.0.0.1:${PORT}"

rm -rf "$ANALYZER_DATA_DIR"

python3 -m analyzer mock-source --port "$PORT" &
MOCK_PID=$!
trap 'kill "$MOCK_PID" 2>/dev/null || true' EXIT

for _ in $(seq 1 50); do
  if python3 -c "import urllib.request; urllib.request.urlopen('${ANALYZER_SOURCE_URL}/queries?json', timeout=1)" 2>/dev/null; then
    break
  fi
  sleep 0.1
done

echo "--- first run"
python3 -m analyzer run-all
echo "--- second run (nothing new, so nothing collected)"
python3 -m analyzer run-all
echo
python3 -m analyzer report
