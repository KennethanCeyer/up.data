<p align="center">
  <img src="./docs/assets/logo_dark.svg#gh-dark-mode-only" width="440" alt="up.data logo" />
  <img src="./docs/assets/logo_light.svg#gh-light-mode-only" width="440" alt="up.data logo" />
</p>

<p align="center">
  Columnar DataFrames, typed Series, lazy query plans, parallel partitioned reductions, and relational joins for <a href="https://uplang.dev">up</a>.
</p>

<p align="center">
  <a href="https://github.com/KennethanCeyer/up.data/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/KennethanCeyer/up.data/ci.yml?branch=main&style=flat&label=CI&labelColor=222222" alt="CI" /></a>
  <a href="https://github.com/KennethanCeyer/up.data/releases"><img src="https://img.shields.io/github/v/release/KennethanCeyer/up.data?style=flat&label=release&labelColor=222222&color=555555" alt="Release" /></a>
  <a href="./LICENSE"><img src="https://img.shields.io/github/license/KennethanCeyer/up.data?style=flat&label=license&labelColor=222222&color=555555" alt="License" /></a>
  <a href="https://data.uplang.dev"><img src="https://img.shields.io/badge/docs-live-555555?style=flat&labelColor=222222" alt="Live Docs" /></a>
</p>

![up.data demo](./docs/assets/demo_dark.svg#gh-dark-mode-only)
![up.data demo](./docs/assets/demo_light.svg#gh-light-mode-only)

`up.data` compiles tabular analytics directly to machine code through LLVM 18 without Python, NumPy, or C extensions. It provides nullable columnar `Series`, immutable `DataFrame` pipelines, a `LazyFrame` query planner, Dask-style `PartitionedFrame` parallel reductions over `upflow`, and direct display integration with [up.plot](https://github.com/KennethanCeyer/up.plot) and [upnote](https://github.com/KennethanCeyer/upnote).

## Install

Requires the [up v0.5.16](https://github.com/KennethanCeyer/up/releases/tag/v0.5.16) toolchain. Install `up.data` using [upkg](https://upkg.uplang.dev):

```bash
up pkg add up.data
```

Or declare it in `upkg.toml` and run `up pkg install`:

```toml
[toolchain]
up = "0.5.16"

[dependencies]
"up.data" = "0.2.0"
```

## Quick Start

Chain declarative `df.query` / `df.eval`, fluent Pandas/Dask-style methods, and `upquery` (`from r in ...`) separately, simultaneously, or mixed in a single pipeline:

```up
import { dataFormatFloat, dfFromRows, parseCsv } from up.data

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

    # 1. Fluent chaining + declarative df.query / df.eval + GroupBy
    summary = df
        .query("revenue >= 90 and units >= 10")
        .eval("unit_rev = revenue / units")
        .groupBy("region")
        .aggMulti([
            ["revenue", "count", "rows"],
            ["revenue", "sum", "total_rev"],
            ["unit_rev", "mean", "avg_unit_rev"]
        ])
        .sortDesc("total_rev")
    print(summary.toTable(10, false))

    # 2. Standalone upquery over df.rows()
    topRows = from r in df.rows()
              where r.f("revenue") >= 115.0
              orderby r.f("revenue") desc
              take 3
              select r
    print(dfFromRows(topRows).toTable(5, false))

    # 3. Mixed chaining + inline upquery (.queryRows) + Dask-style PartitionedFrame
    mixed = df
        .assignExpr("unit_rev", "revenue / units")
        .queryRows(rows =>
            from r in rows
            where r.f("unit_rev") > 9.5 && r.s("region") != "north"
            orderby r.f("revenue") desc
            select r
        )
        .repartition(2)
    print("Mixed parallel total:", dataFormatFloat(mixed.sumPar("revenue"), 2))
}
```

Run it with:

```bash
up run -O3 examples/quickstart.up
```

## Capabilities

- **Fluent Chaining, `df.query`/`df.eval`, and `upquery`**: Chain every operation directly on `DataFrame`, `Series`, `GroupBy`, `LazyFrame`, and `PartitionedFrame` (`filter`, `keep`, `query`, `eval`, `assignExpr`, `assignFloat`/`Int`/`Str`/`Bool`, `mapColFloat`/`Str`, `pipe`, `tap`, `groupBy`, `join`, `merge`, `melt`, `pivot`, `pivotTable`, `crosstab`, `lazy`, `repartition`, `writeCsv`/`Updf`, `toTable`, `show`). Combine freely with `upquery` (`from r in df.rows() where ... orderby ... select r` -> `dfFromRows(...)`, `df.takeRows(...)`, or inline `df.queryRows(rows => from r in rows ...)`).
- **Typed `Series` with dictionary compression & null bitmaps**: `f64`, `i64`, `bool`, and `u8`/`i32` dictionary-encoded `str` vectors with fluent `add`/`sub`/`mul`/`div`/`pow`/`sqrt`/`log`/`round`/`mapFloat`/`filterFloat`/`gt`/`between`/`argmax`/`argmin`, zero-overhead non-null bitmaps, `dropna`, `fillnaFloat`, `ffill`, `bfill`, `interpolate`, `clip`, `shift`, `diff`, `pctChange`, `cumsum`, `cummax`, `cummin`, `cumprod`, `expandingSum`, `expandingMean`, parallel O(n) `rollingMean`/`rollingSum`, O(n) monotonic-deque `rollingMin`/`rollingMax`, O(n) `rollingStd`, `ewmMean`, `ewmStd`, `rank`, `pctRank`, `zscore`, `minMaxScale`, `skew`, `kurtosis`, `cut`, `qcut`, and string transforms.
- **Columnar `DataFrame`**: `select`, `exclude`, `dropCols`, `rename`, `renameCols`, `withCol`, `withCols`, `castFloat`/`Int`/`Str`, parallel `filterGt`/`Ge`/`Lt`, `filterLe`/`Eq`/`Ne`/`Between`/`IsIn`/`Contains`/`StartsWith`/`EndsWith`, parallel bucket + IEEE-754 radix `sortByMulti`, `sortAsc`/`sortDesc`, `skip`/`limit`, `sample`/`sampleFrac`, `distinct`/`duplicated`/`dropDuplicates`, `nullCounts`, `valueCounts`, `explode`, `melt`, `pivot`, `pivotTable`, `crosstab`, `concat`/`concatCols`, `describe`, `aggCol`, and `corrMatrix`.
- **GroupBy and Joins**: Fluent `df.groupBy(col)` / `df.groupByMulti(cols)` (`agg`, `aggMulti`, `count`, `sum`, `mean`, `min`, `max`, `median`, `std`, `first`, `last`, `nunique`, `quantile`, `summary`, `keys`, `getGroup`, `head`, `transformMean`, `transformSum`) with parallel shifted-origin variance merges, plus flat-table parallel relational joins (`df.join`, `df.joinOn`, `df.merge`, `inner`/`left`/`right`/`outer`/`semi`/`anti`/`cross`) and ordered `df.joinAsof` (`backward`, `forward`, `nearest`).
- **Lazy Plans and Dask-style Parallel Partitions**: Deferred `LazyFrame` (`df.lazy()`, `scanCsv`, `query`, `assignExpr`, `eval`, `join`, `groupByAgg`, `sortByMulti`, `pipe`, `rows`, `queryRows`, `explain`, `collect`) with predicate and projection pushdown, plus Dask-style `PartitionedFrame` (`df.repartition(n)`, `mapPartitions`, `query`, `filter`, `assignExpr`, `eval`, `sumPar`, `meanPar`, `minPar`, `maxPar`, `countPar`, `groupBySumPar`, `groupByAggPar`, `sortByPar`, `head`, `rows`, `queryRows`) backed by `upflow`.
- **I/O and Display**: Multi-threaded 64-bit SWAR RFC 4180 CSV/TSV with UTF-8 BOM stripping, multi-line quoted records, parallel range reads, and projection pushdown (`readCsvProjected`); structured JSON, malformed-line-tolerant JSONL, TOML, YAML, and XLSX codecs (`codec_structured.up`); xxhash64-verified striped LZ4 columnar `.updf` binary containers (`codec_updf.up`); chainable `writeCsv`/`Tsv`/`Json`/`Jsonl`/`Toml`/`Yaml`/`Xlsx`/`Updf`; UTF-8/Hangul/CJK display-width-aligned terminal tables with numeric right-alignment and head/tail ellipsis (`toTable`, `show`); Markdown, HTML, and `upnote` MIME tables.

## Peer Comparison and GCP `n2-standard-8` Benchmarks

<p align="center">
  <img src="./docs/assets/bench_dark.svg#gh-dark-mode-only" alt="up.data GCP n2-standard-8 benchmark chart (dark)" />
  <img src="./docs/assets/bench_light.svg#gh-light-mode-only" alt="up.data GCP n2-standard-8 benchmark chart (light)" />
</p>

Measured on an isolated Google Cloud `n2-standard-8` VM (Intel Ice Lake, 8 vCPU, 31.3 GB RAM, Ubuntu 24.04.5 LTS, kernel `7.0.0-1021-gcp`, [CI Run 50092514955](https://github.com/KennethanCeyer/up/actions/runs/50092514955)) across 500,000 fact rows x 6 columns (15.56 MiB CSV, 3.04 MiB Snappy Parquet, 2.19 MiB striped LZ4 `.updf`) and a 5,000 row dimension table using median of 5 isolated process runs with strict numerical output parity across all 5 engines:

| Workload (500,000 rows) | `up.data` (`-O3`) | Pandas 3.1.2 | Polars 2.2.0 | DuckDB 2.0.1 | Dask 2026.11.0 |
| --- | ---: | ---: | ---: | ---: | ---: |
| CSV Parse + Type Inference | **23.0 ms** | 23.6 ms | 26.1 ms | 94.2 ms | 77.1 ms |
| Binary / Columnar Read (`.updf` / Parquet) | **9.00 ms** | 34.3 ms | 12.6 ms | 32.9 ms | 54.2 ms |
| Filter + GroupBy (6 Aggs) | **4.00 ms** | 24.6 ms | 11.7 ms | 6.36 ms | 110 ms |
| Multi-key Sort (`region` ASC, `revenue` DESC) | **13.0 ms** | 67.0 ms | 43.6 ms | 54.7 ms | 139 ms |
| Hash Inner Join (500K x 5K) | **2.00 ms** | 21.7 ms | 14.4 ms | 31.3 ms | 85.4 ms |
| Rolling Window (20 step mean + sum) | **2.00 ms** | 13.2 ms | 12.9 ms | 55.9 ms | 120 ms |
| Cold End-to-End Wall Time | **64.6 ms** | 556 ms | 311 ms | 440 ms | 1,304 ms |
| Peak Process RSS | **78.3 MiB** | 357.3 MiB | 258.4 MiB | 244.0 MiB | 423.4 MiB |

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
