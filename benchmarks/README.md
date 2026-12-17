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
- **Dataset**: 500,000 fact rows x 6 columns (15.56 MiB CSV, 3.04 MiB Parquet, 5.32 MiB `.updf`) + 5,000 row store dimension table
- **Versions**: `up 0.2.0`, `up.data 0.2.0`, Python 3.12.3, Pandas 3.1.2, Polars 2.2.0, DuckDB 2.0.1, Dask 2026.11.0, PyArrow 26.0.1
- **Methodology**: Isolated ephemeral GCP n2-standard-8 (Intel Ice Lake) VM, OS page caches dropped before timing, auto-deleted upon completion.
- **Measured At**: 2026-12-17T02:27:09Z
- **CI Run**: [49958891501](https://github.com/KennethanCeyer/up/actions/runs/49958891501)

## Verified Median Results (500,000 Rows, 5 Isolated Runs)

| Workload | up.data (-O3) | Pandas | Polars | DuckDB | Dask |
| --- | ---: | ---: | ---: | ---: | ---: |
| CSV Parse + Type Inference | 3,774 ms | 24.8 ms | 27.9 ms | 97.0 ms | 82.9 ms |
| Binary / Columnar Read | 4,331 ms | 36.8 ms | 13.4 ms | 31.4 ms | 57.7 ms |
| Filter + GroupBy (6 Aggs) | 501 ms | 26.8 ms | 11.9 ms | 6.53 ms | 119 ms |
| Multi-key Sort (2 Cols) | 1,343 ms | 72.7 ms | 46.9 ms | 66.6 ms | 147 ms |
| Hash Inner Join | 1,249 ms | 22.8 ms | 14.7 ms | 32.5 ms | 96.2 ms |
| Rolling Window (20-step) | 76.0 ms | 14.4 ms | 13.4 ms | 56.8 ms | 139 ms |
| Cold End-to-End Wall Time | 11,752 ms | 616 ms | 329 ms | 459 ms | 1,448 ms |
| Peak Process RSS | 651.5 MiB | 363.7 MiB | 254.4 MiB | 245.3 MiB | 429.3 MiB |

Notes:
- **Columnar Binary Read**: `up.data` reads its native CRC32-verified zlib `.updf` container; Pandas, Polars, DuckDB, and Dask read Snappy-compressed Apache Parquet.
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
