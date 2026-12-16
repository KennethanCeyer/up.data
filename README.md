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

Install `up.data` using [upkg](https://upkg.uplang.dev):

```bash
up pkg add up.data
```

Or declare it in `upkg.toml` and run `up pkg install`:

```toml
[dependencies]
"up.data" = "0.2.0"
```

## Quick Start

Parse a CSV dataset with automatic type inference, compute a regional summary, run a 4 thread parallel sum, and print a box-drawn terminal table:

```up
import up.data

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

## Peer Comparison and Benchmarks

See [docs/COMPARISON.md](./docs/COMPARISON.md) for the full feature matrix against Pandas, Polars, DuckDB, and Dask, migration tables, and the isolated Google Cloud `n2-standard-8` benchmark suite (`benchmarks/run_n2.sh`) measuring median of 5 runs with output parity verification.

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
