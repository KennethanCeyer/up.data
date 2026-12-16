# Library Comparison and Benchmarks

This page compares `up.data` against Pandas, Polars, DuckDB, and Dask across API coverage, execution architecture, and reproducible benchmark methodology.

## Feature Comparison Matrix

| Capability | `up.data` | Pandas | Polars | DuckDB | Dask |
| --- | --- | --- | --- | --- | --- |
| Runtime | Native LLVM 18 binary | Python + C/Cython | Rust + Python binding | C++ SQL engine | Python scheduler |
| Null handling | Explicit boolean validity bitmap | NaN / nullable extension arrays | Arrow validity bitmap | SQL NULL | Pandas partition masks |
| Filtering and multi-key sort | `filterGt`, `filterBetween`, `filterIsIn`, `sortByMulti` | Boolean indexing, `sort_values` | `filter`, `sort` | `WHERE`, `ORDER BY` | Partitioned `sort_values` |
| Missing value fills | `dropna`, `fillnaFloat`, `ffill`, `bfill`, `interpolate` | `dropna`, `fillna`, `ffill`, `bfill`, `interpolate` | `drop_nulls`, `fill_null`, `interpolate` | `COALESCE` | `dropna`, `fillna` |
| Rolling and EWMA windows | `rollingMean`, `rollingSum`, `rollingMin`, `rollingMax`, `rollingStd`, `ewmMean`, `ewmStd` | `rolling`, `ewm` | `rolling_*`, `ewm_*` | SQL window frames | `rolling` |
| Ranking and binning | `rank` (dense/competition), `zscore`, `minMaxScale`, `cut`, `qcut` | `rank`, `cut`, `qcut` | `rank`, `qcut` | `RANK`, `DENSE_RANK`, `NTILE` | `categorize` |
| GroupBy aggregations | Single and multi-key `count`, `sum`, `mean`, `min`, `max`, `median`, `std`, `first`, `last`, `nunique`, `quantile`, `summary` | `groupby().agg()` | `group_by().agg()` | `GROUP BY` | `groupby().agg()` |
| Relational joins | `inner`, `left`, `right`, `outer`, `semi`, `anti`, `cross`, `dfJoinAsof` | `merge`, `merge_asof` | `join`, `join_asof` | `JOIN`, `ASOF JOIN` | `merge` |
| Reshaping | `dfMelt`, `dfPivot`, `dfPivotAgg`, `dfCrosstab`, `explode`, `dfConcatRows`, `dfConcatCols` | `melt`, `pivot_table`, `crosstab`, `explode`, `concat` | `unpivot`, `pivot`, `explode`, `concat` | `UNPIVOT`, `PIVOT` | `concat`, `melt` |
| Lazy query planning | `LazyFrame` (`scanFrame`, `scanCsv`, `explain`, `collect`) | Eager only | `LazyFrame` | Logical + physical optimizer | Task graph |
| Parallel partitions | `PartitionedFrame` (`dfPartition`, `sumPar`, `meanPar`, `filterGtPar`, `groupBySumPar`) | Single process | Multi-threaded engine | Multi-threaded engine | Distributed / threaded shards |
| Binary storage | CRC32 zlib `.updf`, CSV, TSV, JSON, JSONL | Parquet, Feather, CSV, JSON | Parquet, IPC, CSV, JSON | Parquet, DuckDB, CSV, JSON | Parquet, CSV, JSON |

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

## Reproducible GCP `n2-standard-8` Benchmark Suite

To prevent local laptop drift or noisy shared CI runners, published latency and peak RSS numbers are measured exclusively on an isolated ephemeral Google Cloud Compute Engine `n2-standard-8` instance (8 vCPU, 32 GB RAM) using median of 5 isolated process runs with output parity verification across `up.data`, Pandas, Polars, DuckDB, and Dask.

Workloads evaluated on the same generated 50,000 row transaction CSV and 500 row dimension table:

1. CSV parsing with automatic type inference
2. Numeric filter (`revenue > 250.0`) followed by descending sort
3. 7 metric GroupBy summary (`count`, `sum`, `mean`, `min`, `median`, `max`, `std`)
4. Integer-key hash inner join against the dimension table
5. 20 step rolling mean plus 4 thread parallel sum reduction
6. Isolated cold start wall time and peak process RSS memory

Run the suite on an ephemeral GCP `n2-standard-8` runner:

```bash
gh workflow run bench-n2-gcp.yml -R KennethanCeyer/up --ref main \
  -f suite=repo \
  -f target_repo=up.data \
  -f bench_profile=data-plot \
  -f bench_script=benchmarks/run_n2.sh
```

The benchmark entrypoint lives at [benchmarks/run_n2.sh](../benchmarks/run_n2.sh) with native source [benchmarks/bench_updata.up](../benchmarks/bench_updata.up) and peer driver [benchmarks/bench_n2.py](../benchmarks/bench_n2.py).
