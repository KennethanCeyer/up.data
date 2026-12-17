<p align="center">
  <img src="./docs/assets/logo_dark.svg#gh-dark-mode-only" width="440" alt="up.data logo" />
  <img src="./docs/assets/logo_light.svg#gh-light-mode-only" width="440" alt="up.data logo" />
</p>

<p align="center">
  Native columnar DataFrames, typed Series, lazy query plans, parallel partitioned reductions, and relational joins for <a href="https://uplang.dev">up</a>.
</p>

<p align="center">
  <a href="https://github.com/KennethanCeyer/up.data/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/KennethanCeyer/up.data/ci.yml?branch=main&style=flat&label=CI&labelColor=222222" alt="CI" /></a>
  <a href="https://github.com/KennethanCeyer/up.data/releases"><img src="https://img.shields.io/github/v/release/KennethanCeyer/up.data?style=flat&label=release&labelColor=222222&color=555555" alt="Release" /></a>
  <a href="./LICENSE"><img src="https://img.shields.io/github/license/KennethanCeyer/up.data?style=flat&label=license&labelColor=222222&color=555555" alt="License" /></a>
  <a href="https://data.uplang.dev"><img src="https://img.shields.io/badge/docs-live-555555?style=flat&labelColor=222222" alt="Live Docs" /></a>
</p>

![up.data demo](./docs/assets/demo_dark.svg#gh-dark-mode-only)
![up.data demo](./docs/assets/demo_light.svg#gh-light-mode-only)

`up.data` compiles tabular analytics directly to native LLVM 18 machine code without Python, NumPy, or C extensions. It provides nullable columnar `Series`, immutable `DataFrame` pipelines, a `LazyFrame` query planner, Dask-style `PartitionedFrame` parallel reductions over `upflow`, and direct display integration with [up.plot](https://github.com/KennethanCeyer/up.plot) and [upnote](https://github.com/KennethanCeyer/upnote).

## Install

Requires the [up v0.3.0](https://github.com/KennethanCeyer/up/releases/tag/v0.3.0) toolchain. Install `up.data` using [upkg](https://upkg.uplang.dev):

```bash
up pkg add up.data
```

Or declare it in `upkg.toml` and run `up pkg install`:

```toml
[toolchain]
up = "0.3.0"

[dependencies]
"up.data" = "0.2.0"
```

## Quick Start

Parse a CSV dataset with automatic type inference, compute a regional summary, run a 4 thread parallel sum, and print a box-drawn terminal table:

```up
import { dataFormatFloat, dfGroupBy, parseCsv, renderTerminalTable } from up.data

func main() {
    csv = """region,quarter,revenue,units
west,Q1,120.5,12
east,Q1,98.0,10
west,Q2,164.0,16
east,Q2,142.5,14
north,Q1,84.0,9
north,Q2,115.0,11
"""
    df = parseCsv(csv)
    summary = dfGroupBy(df, "region").summary("revenue").sortBy("sum", false)
    print(renderTerminalTable(summary, 10, false))
    print("4 thread total:", dataFormatFloat(df.sumPar("revenue", 4), 2))
}
```

Run it natively with:

```bash
up run -O3 examples/quickstart.up
```

## Capabilities

- **Typed `Series` with null bitmaps**: `f64`, `i64`, `str`, and `bool` vectors with `dropna`, `fillnaFloat`, `ffill`, `bfill`, `interpolate`, `clip`, `shift`, `diff`, `pctChange`, `cumsum`, `cummax`, `cummin`, `cumprod`, O(n) `rollingMean` and `rollingSum`, `rollingMin`, `rollingMax`, `rollingStd`, `ewmMean`, `ewmStd`, `rank`, `zscore`, `minMaxScale`, `skew`, `kurtosis`, `cut`, `qcut`, and string transforms.
- **Columnar `DataFrame`**: `select`, `dropCols`, `rename`, `withCol`, `filterGt`, `filterBetween`, `filterIsIn`, `sortByMulti`, `sample`, `dropDuplicates`, `valueCounts`, `explode`, `dfMelt`, `dfPivot`, `dfPivotAgg`, `dfCrosstab`, `dfConcatRows`, `dfConcatCols`, `describe`, and `corrMatrix`.
- **GroupBy and Joins**: Single and multi-key `dfGroupBy` / `dfGroupByMulti` (`count`, `sum`, `mean`, `min`, `max`, `median`, `std`, `first`, `last`, `nunique`, `quantile`, `summary`) plus relational joins (`inner`, `left`, `right`, `outer`, `semi`, `anti`, `cross`) and ordered `dfJoinAsof` (`backward`, `forward`, `nearest`).
- **Lazy Plans and Parallel Partitions**: Deferred `LazyFrame` (`scanFrame`, `scanCsv`, `explain`, `collect`) with predicate pushdown, plus `PartitionedFrame` (`dfPartition`, `sumPar`, `meanPar`, `filterGtPar`, `groupBySumPar`) backed by `upflow`.
- **Native I/O and Display**: RFC 4180 CSV and TSV with custom delimiter options, JSON and JSONL codecs, zlib-compressed CRC32 `.updf` binary containers, terminal tables, Markdown, HTML, and `upnote` MIME tables.

## Peer Comparison and GCP `n2-standard-8` Benchmarks

<p align="center">
  <img src="./docs/assets/bench_dark.svg#gh-dark-mode-only" alt="up.data GCP n2-standard-8 benchmark chart (dark)" />
  <img src="./docs/assets/bench_light.svg#gh-light-mode-only" alt="up.data GCP n2-standard-8 benchmark chart (light)" />
</p>

Measured on an isolated ephemeral Google Cloud `n2-standard-8` VM (Intel Ice Lake, 8 vCPU, 31.3 GB RAM, Ubuntu 24.04.5 LTS, kernel `7.0.0-1021-gcp`, [CI Run 49958891501](https://github.com/KennethanCeyer/up/actions/runs/49958891501)) across 500,000 fact rows x 6 columns (15.56 MiB CSV, 3.04 MiB Parquet, 5.32 MiB `.updf`) and a 5,000 row dimension table using median of 5 isolated process runs with strict numerical output parity across all 5 engines:

| Workload (500,000 rows) | `up.data` (`-O3`) | Pandas 3.1.2 | Polars 2.2.0 | DuckDB 2.0.1 | Dask 2026.11.0 |
| --- | ---: | ---: | ---: | ---: | ---: |
| CSV Parse + Type Inference | 3,774 ms | 24.8 ms | 27.9 ms | 97.0 ms | 82.9 ms |
| Binary / Columnar Read (`.updf` / Parquet) | 4,331 ms | 36.8 ms | 13.4 ms | 31.4 ms | 57.7 ms |
| Filter + GroupBy (6 Aggs) | 501 ms | 26.8 ms | 11.9 ms | 6.53 ms | 119 ms |
| Multi-key Sort (`region` ASC, `revenue` DESC) | 1,343 ms | 72.7 ms | 46.9 ms | 66.6 ms | 147 ms |
| Hash Inner Join (500K x 5K) | 1,249 ms | 22.8 ms | 14.7 ms | 32.5 ms | 96.2 ms |
| Rolling Window (20-step mean + sum) | 76.0 ms | 14.4 ms | 13.4 ms | 56.8 ms | 139 ms |
| Cold End-to-End Wall Time | 11,752 ms | 616 ms | 329 ms | 459 ms | 1,448 ms |
| Peak Process RSS | 651.5 MiB | 363.7 MiB | 254.4 MiB | 245.3 MiB | 429.3 MiB |

See [benchmarks/README.md](./benchmarks/README.md) for full provenance, [docs/COMPARISON.md](./docs/COMPARISON.md) for the complete feature matrix and migration guide, and [data.uplang.dev/benchmarks](https://data.uplang.dev/benchmarks) for the live benchmark dashboard.

## Documentation

| Resource | Link |
| --- | --- |
| Live Website | [data.uplang.dev](https://data.uplang.dev) |
| User Guide | [docs/GUIDE.md](./docs/GUIDE.md) |
| Peer Comparison and Benchmarks | [docs/COMPARISON.md](./docs/COMPARISON.md) |
| API Reference (100% Docstring Coverage) | [docs/REFERENCE.md](./docs/REFERENCE.md) |
| Runnable Example | [examples/quickstart.up](./examples/quickstart.up) |

## License

Apache-2.0. See [LICENSE](./LICENSE).
