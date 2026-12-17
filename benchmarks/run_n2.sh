#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
PYTHON_BIN="${BENCH_PYTHON:-python3}"
UP_BIN="${UP_BIN:-up}"

echo "[run_n2] Building up.data native benchmark binary (-O3)..."
UP_PATH=src "$UP_BIN" build -O3 --no-cache -o /tmp/bench_updata_bin benchmarks/bench_updata.up

echo "[run_n2] Executing DataFrame peer benchmark harness (up.data vs Pandas, Polars, DuckDB, Dask)..."
"$PYTHON_BIN" benchmarks/bench_n2.py

if command -v node >/dev/null 2>&1 && [ -f "benchmarks/gen_charts.mjs" ]; then
  echo "[run_n2] Regenerating Light/Dark SVG charts, benchmarks/README.md, and website data..."
  node benchmarks/gen_charts.mjs
fi
