#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

if [ ! -x .venv/bin/python ]; then
  python3 -m venv .venv
fi
.venv/bin/python -m pip install -q -r requirements.txt
.venv/bin/python download_data.py
PYTHONPATH=. .venv/bin/python -m spark_jobs.prepare
PYTHONPATH=. .venv/bin/python -m spark_jobs.analyze
.venv/bin/python scripts/build_report.py
.venv/bin/python scripts/build_preview.py
PYTHONPATH=. .venv/bin/python -m pytest -q
