<p align="center">
  <img src="./docs/assets/logo_dark.svg#gh-dark-mode-only" width="440" alt="up.data logo" />
  <img src="./docs/assets/logo_light.svg#gh-light-mode-only" width="440" alt="up.data logo" />
</p>

<p align="center">
  Native columnar DataFrames, typed Series, GroupBy aggregations, relational hash joins, rolling windows, and CSV/JSON/JSONL/.updf I/O for <a href="https://uplang.dev">up</a>.
</p>

<p align="center">
  <a href="https://github.com/KennethanCeyer/up.data/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/KennethanCeyer/up.data/ci.yml?branch=main&style=flat&label=CI&labelColor=222222" alt="CI" /></a>
  <a href="https://github.com/KennethanCeyer/up.data/releases"><img src="https://img.shields.io/github/v/release/KennethanCeyer/up.data?style=flat&label=release&labelColor=222222&color=555555" alt="Release" /></a>
  <a href="./LICENSE"><img src="https://img.shields.io/github/license/KennethanCeyer/up.data?style=flat&label=license&labelColor=222222&color=555555" alt="License" /></a>
  <a href="https://data.uplang.dev"><img src="https://img.shields.io/badge/docs-live-555555?style=flat&labelColor=222222" alt="Live Docs" /></a>
</p>

![up.data demo](./docs/assets/demo_dark.svg#gh-dark-mode-only)
![up.data demo](./docs/assets/demo_light.svg#gh-light-mode-only)

`up.data` brings ergonomic tabular analytics to `up` with zero Python runtime or C extensions. DataFrames compile to native LLVM 18 machine code with scope-managed zero-leak memory, multi-threaded `upflow` reductions, and direct interoperability with [up.plot](https://github.com/KennethanCeyer/up.plot) and [upnote](https://github.com/KennethanCeyer/upnote).

## Installation

Install `up.data` with [upkg](https://upkg.uplang.dev):

```bash
up pkg add up.data
```

Or declare it in `upkg.toml` and run `up pkg install`:

```toml
[dependencies]
"up.data" = "0.1.0"
```

## Quick Start

Load CSV data with automatic type inference, group by region, compute rolling statistics, and render a terminal table:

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
    print("4-thread total:", formatFloat(df.sumPar("revenue", 4), 2))
}
```

Run it with:

```bash
up run -O3 examples/quickstart.up
```

## Core Capabilities

- **Typed `Series` with null bitmaps**: `f64`, `i64`, `str`, `bool` columns with `dropna`, `fillnaFloat`, `clip`, `shift`, `diff`, `pctChange`, `cumsum`, `rollingMean`, `rollingStd`, `ewmMean`, `quantile`, and string helpers.
- **Columnar `DataFrame`**: `select`, `dropCols`, `rename`, `withCol`, `filterGt`/`filterEqStr`, `sortBy`, `dropDuplicates`, `dfMelt`, `dfPivot`, `dfConcatRows`, `describe`, `corrMatrix`, and parallel `sumPar` via `upflow`.
- **GroupBy & Hash Joins**: `dfGroupBy` (`count`, `sum`, `mean`, `min`, `max`, `median`, `std`, `summary`) and `dfJoin` / `dfJoinOn` (`inner`, `left`, `right`, `outer`, `semi`, `anti`, `cross`).
- **Native I/O**: RFC 4180 CSV & TSV with type inference, JSON & JSONL, plus zlib-compressed CRC32-verified `.updf` binary containers.
- **Visual & Notebook Integration**: Box-drawn terminal tables, Markdown/HTML output, `toUpnoteTableJson` MIME envelopes, and seamless charting with `up.plot`.

<p align="center">
  <img src="./docs/assets/showcase_groupby_dark.svg#gh-dark-mode-only" width="760" alt="up.data GroupBy chart rendered with up.plot" />
  <img src="./docs/assets/showcase_groupby_light.svg#gh-light-mode-only" width="760" alt="up.data GroupBy chart rendered with up.plot" />
</p>

## Benchmarks

Measured on a 20,000 row realistic transaction dataset comparing native `up.data` (`-O3`) against Python 3 stdlib, charted with `up.plot`:

<p align="center">
  <img src="./docs/assets/bench_dark.svg#gh-dark-mode-only" width="760" alt="up.data benchmark comparison" />
  <img src="./docs/assets/bench_light.svg#gh-light-mode-only" width="760" alt="up.data benchmark comparison" />
</p>

## Documentation

| Resource | Link |
| --- | --- |
| Live Website | [data.uplang.dev](https://data.uplang.dev) |
| Runnable Example | [examples/quickstart.up](./examples/quickstart.up) |
| API Reference (100% Coverage) | [docs/REFERENCE.md](./docs/REFERENCE.md) |
| Companion Plotting | [up.plot](https://github.com/KennethanCeyer/up.plot) |
| Interactive Notebooks | [upnote](https://github.com/KennethanCeyer/upnote) |

## License

Apache-2.0. See [LICENSE](./LICENSE).
