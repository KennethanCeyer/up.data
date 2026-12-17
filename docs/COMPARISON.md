# Library Comparison and Benchmarks

This page compares `up.data` against Pandas, Polars, DuckDB, and Dask across API coverage, execution architecture, and reproducible benchmark methodology.

## Feature Comparison Matrix

| Capability | `up.data` | Pandas | Polars | DuckDB | Dask |
| --- | --- | --- | --- | --- | --- |
| Runtime | Native LLVM 18 binary | Python + C/Cython | Rust + Python binding | C++ SQL engine | Python scheduler |
| Null handling | Explicit boolean validity bitmap | NaN / nullable extension arrays | Arrow validity bitmap | SQL NULL | Pandas partition masks |
| Filtering and multi-key sort | `filterGt`, `filterBetween`, `filterIsIn`, `sortByMulti` | Boolean indexing, `sort_values` | `filter`, `sort` | `WHERE`, `ORDER BY` | Partitioned `sort_values` |
| Missing value fills | `dropna`, `fillnaFloat`, `ffill`, `bfill`, `interpolate` | `dropna`, `fillna`, `ffill`, `bfill`, `interpolate` | `drop_nulls`, `fill_null`, `interpolate` | `COALESCE` | `dropna`, `fillna` |
| Rolling and EWMA windows | Parallel O(n) `rollingMean`/`rollingSum`, O(n) monotonic-deque `rollingMin`/`rollingMax`, O(n) `rollingStd`, `expandingMean`, `expandingSum`, `ewmMean`, `ewmStd` | `rolling`, `ewm`, `expanding` | `rolling_*`, `ewm_*` | SQL window frames | `rolling` |
| Ranking and binning | `rank` (dense/competition), `pctRank`, `zscore`, `minMaxScale`, `cut`, `qcut` | `rank`, `cut`, `qcut` | `rank`, `qcut` | `RANK`, `DENSE_RANK`, `NTILE` | `categorize` |
| GroupBy aggregations | Single and multi-key `agg`, `count`, `sum`, `mean`, `min`, `max`, `median`, `std`, `first`, `last`, `nunique`, `quantile`, `summary` | `groupby().agg()` | `group_by().agg()` | `GROUP BY` | `groupby().agg()` |
| Relational joins | Parallel flat-table `inner`, `left`, `right`, `outer`, `semi`, `anti`, `cross`, `dfJoinAsof` | `merge`, `merge_asof` | `join`, `join_asof` | `JOIN`, `ASOF JOIN` | `merge` |
| Reshaping | `dfMelt`, `dfPivot`, `dfPivotAgg`, `dfCrosstab`, `explode`, `dfConcatRows`, `dfConcatCols` | `melt`, `pivot_table`, `crosstab`, `explode`, `concat` | `unpivot`, `pivot`, `explode`, `concat` | `UNPIVOT`, `PIVOT` | `concat`, `melt` |
| Lazy query planning | `LazyFrame` (`scanFrame`, `scanCsv`, `filterBetween`, `sortByMulti`, `groupByAgg`, predicate & projection pushdown, `explain`, `collect`) | Eager only | `LazyFrame` | Logical + physical optimizer | Task graph |
| Parallel partitions | `PartitionedFrame` (`dfPartition`, `sumPar`, `meanPar`, `filterGtPar`, `groupBySumPar`) | Single process | Multi-threaded engine | Multi-threaded engine | Distributed / threaded shards |
| Binary storage | Striped LZ4 xxhash64 `.updf` (v3, backward-compatible v1/v2), parallel SWAR CSV/TSV, JSON, JSONL | Parquet, Feather, CSV, JSON | Parquet, IPC, CSV, JSON | Parquet, DuckDB, CSV, JSON | Parquet, CSV, JSON |

## Migration Cheat Sheet

| Task | Pandas | Dask | `up.data` |
| --- | --- | --- | --- |
| Read CSV | `pd.read_csv(p)` | `dd.read_csv(p)` | `readCsv(p)` |
| Filter rows | `df[df["x"] > 10]` | `ddf[ddf["x"] > 10]` | `df.filterGt("x", 10.0)` |
| Multi-column sort | `df.sort_values(["a", "b"])` | `ddf.sort_values("a")` | `df.sortByMulti(["a", "b"], [true, true])` |
| Group summary | `df.groupby("k")["v"].agg(...)` | `ddf.groupby("k")["v"].agg(...)` | `dfGroupBy(df, "k").summary("v")` |
| As-of join | `pd.merge_asof(l, r, on="ts")` | Partitioned custom merge | `dfJoinAsof(l, r, "ts", "backward")` |
| Rolling mean | `s.rolling(20).mean()` | `s.rolling(20).mean()` | `s.rollingMean(20)` |
| Parallel sum | Single-threaded NumPy | `ddf["v"].sum().compute()` | `dfPartition(df, 4).sumPar("v")` |
| Deferred plan | Not built in | `ddf.visualize()` | `scanFrame(df).filterGt(...).explain()` |

## Verified GCP `n2-standard-8` Benchmark Suite

To eliminate local laptop drift and noisy shared CI runners, published latency and peak RSS numbers are measured on an isolated ephemeral Google Cloud Compute Engine `n2-standard-8` instance (Intel Ice Lake, 8 vCPU, 31.3 GB RAM, Ubuntu 24.04.5 LTS, kernel `7.0.0-1021-gcp`) with OS page caches dropped prior to timing, using median of 5 isolated child-process runs and strict numerical output parity verification across `up.data` (`-O3`), Pandas 3.1.2, Polars 2.2.0, DuckDB 2.0.1, and Dask 2026.11.0.

<p align="center">
  <img src="./assets/bench_dark.svg#gh-dark-mode-only" alt="up.data GCP n2-standard-8 benchmark chart (dark)" />
  <img src="./assets/bench_light.svg#gh-light-mode-only" alt="up.data GCP n2-standard-8 benchmark chart (light)" />
</p>

Workloads evaluated on the same deterministic 500,000 row transaction dataset (15.56 MiB CSV, 3.04 MiB Snappy Parquet, 2.19 MiB striped LZ4 xxhash64 `.updf`) and 5,000 row store dimension table ([CI Run 50092514955](https://github.com/KennethanCeyer/up/actions/runs/50092514955), measured 2026-12-17T15:50:19Z):

| Workload (500,000 rows) | `up.data` (`-O3`) | Pandas 3.1.2 | Polars 2.2.0 | DuckDB 2.0.1 | Dask 2026.11.0 |
| --- | ---: | ---: | ---: | ---: | ---: |
| CSV Parse + Type Inference | **23.0 ms** | 23.6 ms | 26.1 ms | 94.2 ms | 77.1 ms |
| Binary / Columnar Read (`.updf` / Parquet) | **9.00 ms** | 34.3 ms | 12.6 ms | 32.9 ms | 54.2 ms |
| Filter (`revenue > 250`) + GroupBy (6 Aggs) | **4.00 ms** | 24.6 ms | 11.7 ms | 6.36 ms | 110 ms |
| Multi-key Sort (`region` ASC, `revenue` DESC) | **13.0 ms** | 67.0 ms | 43.6 ms | 54.7 ms | 139 ms |
| Hash Inner Join (500K x 5K on `store_id`) | **2.00 ms** | 21.7 ms | 14.4 ms | 31.3 ms | 85.4 ms |
| Rolling Window (20-step mean + sum) | **2.00 ms** | 13.2 ms | 12.9 ms | 55.9 ms | 120 ms |
| Cold End-to-End Wall Time | **64.6 ms** | 556 ms | 311 ms | 440 ms | 1,304 ms |
| Peak Process RSS | **78.3 MiB** | 357.3 MiB | 258.4 MiB | 244.0 MiB | 423.4 MiB |

Run the suite on an ephemeral GCP `n2-standard-8` runner:

```bash
gh workflow run bench-n2-gcp.yml -R KennethanCeyer/up --ref main \
  -f ref=main -f suite=repo -f target_repo=up.data -f target_ref=main \
  -f bench_profile=data-plot
```

The benchmark entrypoint lives at [benchmarks/run_n2.sh](../benchmarks/run_n2.sh) with native source [benchmarks/bench_updata.up](../benchmarks/bench_updata.up), peer driver [benchmarks/bench_n2.py](../benchmarks/bench_n2.py), chart generator [benchmarks/gen_charts.mjs](../benchmarks/gen_charts.mjs), and raw verified JSON [benchmarks/results.json](../benchmarks/results.json).
