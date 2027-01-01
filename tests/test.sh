#!/usr/bin/env bash
set -euo pipefail

# Standard Harbor verifier entrypoint for PulseStream-Social (#18580 / #09567).
# Runs pytest on test_outputs.py against APP_PARENT (default /app) and writes reward (1 or 0) to REWARD_FILE.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REWARD_FILE="${REWARD_FILE:-/logs/verifier/reward.txt}"
APP_PARENT="${APP_PARENT:-/app}"
PYTHON_BIN="${PYTHON_BIN:-$(command -v python3 || command -v python)}"

mkdir -p "$(dirname "$REWARD_FILE")"

set +e
PYTHONPATH="$APP_PARENT:${PYTHONPATH:-}" "$PYTHON_BIN" -m pytest "$SCRIPT_DIR/test_outputs.py" -v --tb=short
STATUS=$?
set -e

if [ "$STATUS" -eq 0 ]; then
  echo "1" > "$REWARD_FILE"
  echo "[test.sh] ALL CHECKS PASSED (APP_PARENT=$APP_PARENT) -> reward=1"
  exit 0
else
  echo "0" > "$REWARD_FILE"
  echo "[test.sh] VERIFICATION FAILED (APP_PARENT=$APP_PARENT, exit=$STATUS) -> reward=0"
  exit "$STATUS"
fi
