#!/usr/bin/env bash
# WORLDINTEL dashboard WITHOUT Docker: direct-GDELT fallback mode.
set -e
cd "$(dirname "$0")"
if [ ! -x .venv/bin/streamlit ]; then
  [ -d .venv ] || python3 -m venv .venv
  .venv/bin/python -m pip install -r requirements.txt
fi
echo "Opening http://localhost:8501  (Ctrl+C to stop)"
WORLDINTEL_FORCE_FALLBACK=1 .venv/bin/streamlit run app/dashboard.py
