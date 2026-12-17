# up.data Benchmarks

Reproducible tabular DataFrame benchmark suite comparing native `up.data` (`-O3`, LLVM 18) head-to-head against equivalent-tier peers: **Pandas**, **Polars**, **DuckDB**, and **Dask** (never Python stdlib).

<p align="center">
  <img src="../docs/assets/bench_dark.svg#gh-dark-mode-only" alt="up.data GCP n2-standard-8 benchmark chart (dark)" />
  <img src="../docs/assets/bench_light.svg#gh-light-mode-only" alt="up.data GCP n2-standard-8 benchmark chart (light)" />
</p>

## Hardware and Provenance

- **Machine**: n2-standard-8 (Intel Ice Lake, 8 vCPU, 31.3 GB RAM)
- **CPU**: Intel(R) Xeon(R) CPU @ 2.60GHz
- **OS / Kernel**: Ubuntu 24.04.5 LTS (x86_64) (kernel 7.0.0-1021-gcp)
- **Dataset**: 500,000 fact rows x 6 columns (15.56 MiB CSV, 3.04 MiB Parquet, 2.19 MiB `.updf`) + 5,000 row store dimension table
- **Versions**: `up 0.3.0`, `up.data 0.2.0`, Python 3.12.3, Pandas 3.1.2, Polars 2.2.0, DuckDB 2.0.1, Dask 2026.11.0, PyArrow 26.0.1
- **Methodology**: Isolated ephemeral GCP n2-standard-8 (Intel Ice Lake) VM, OS page caches dropped before timing, auto-deleted upon completion.
- **Measured At**: 2026-12-17T15:49:20Z
- **CI Run**: [50092514955](https://github.com/KennethanCeyer/up/actions/runs/50092514955)

## Verified Median Results (500,000 Rows, 5 Isolated Runs)

| Workload | up.data (-O3) | Pandas | Polars | DuckDB | Dask |
| --- | ---: | ---: | ---: | ---: | ---: |
| CSV Parse + Type Inference | 23.0 ms | 23.6 ms | 26.1 ms | 94.2 ms | 77.1 ms |
| Binary / Columnar Read | 9.00 ms | 34.3 ms | 12.6 ms | 32.9 ms | 54.2 ms |
| Filter + GroupBy (6 Aggs) | 4.00 ms | 24.6 ms | 11.7 ms | 6.36 ms | 110 ms |
| Multi-key Sort (2 Cols) | 13.0 ms | 67.0 ms | 43.5 ms | 54.6 ms | 139 ms |
| Hash Inner Join | 2.00 ms | 21.7 ms | 14.4 ms | 31.3 ms | 85.4 ms |
| Rolling Window (20-step) | 2.00 ms | 13.2 ms | 12.9 ms | 55.9 ms | 120 ms |
| Cold End-to-End Wall Time | 64.6 ms | 556 ms | 311 ms | 440 ms | 1,304 ms |
| Peak Process RSS | 78.3 MiB | 357.3 MiB | 258.4 MiB | 244.0 MiB | 423.4 MiB |

Notes:
- **Columnar Binary Read**: `up.data` reads its native xxhash64-verified striped LZ4 columnar `.updf` container (with backward-compatible v1 zlib decode); Pandas, Polars, DuckDB, and Dask read Snappy-compressed Apache Parquet.
- **Output Parity**: Every run verifies identical row counts, filtered group counts, filtered revenue totals, multi-key sort leading row, join row counts and dimension totals, and 20-step rolling window sums across all 5 engines.

## Reproduce on Isolated GCP `n2-standard-8`

```bash
gh workflow run bench-n2-gcp.yml -R KennethanCeyer/up --ref main \
  -f ref=main -f suite=repo -f target_repo=up.data -f target_ref=main \
  -f bench_profile=data-plot
```

Or run locally:

```bash
bash benchmarks/run_n2.sh
```
