#!/usr/bin/env bash
# End-to-end DR recovery acceptance walkthrough.
# The executable scenario driver lives next to this script:
#   python3 examples/dr_recovery_demo.py
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT"
exec python3 "$SCRIPT_DIR/dr_recovery_demo.py" "$@"
