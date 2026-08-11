#!/bin/bash
# Reference (Oracle) solution: repair the two defects in /app/src and rebuild
# /app/bin/kv_engine. The diagnosis and the edits live in solve.py.
set -euo pipefail

python3 /solution/solve.py
