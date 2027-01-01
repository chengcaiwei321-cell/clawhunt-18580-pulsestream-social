#!/usr/bin/env bash
set -euo pipefail

# Standard Harbor reference solution installer for PulseStream-Social (#18580 / #09567).
# Works inside Harbor container (/app/app) and locally via TARGET_APP_DIR.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGET_DIR="${TARGET_APP_DIR:-/app/app}"

mkdir -p "$TARGET_DIR"
cp -f "$SCRIPT_DIR"/reference_app/*.py "$TARGET_DIR"/

echo "[solve.sh] Reference implementation installed into $TARGET_DIR"
