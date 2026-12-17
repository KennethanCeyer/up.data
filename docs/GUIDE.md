# User Guide

This guide introduces `up.data` for engineers and data scientists moving tabular pipelines from Python or building native analytics in `up` (requires `up v0.3.0`). Every example compiles directly with `up run -O3`.

## Core Data Structures

`up.data` organizes tabular data around 4 primary abstractions:

1. `Series`: a typed, nullable 1D column vector (`f64`, `i64`, `str`, or `bool`) with an explicit validity bitmap.
2. `DataFrame`: an immutable collection of equal length `Series` columns indexed by column name.
3. `LazyFrame`: a deferred query builder that optimizes filter order before executing on an in-memory `DataFrame` or a CSV file on disk.
4. `PartitionedFrame`: a shard container that splits rows into `N` partitions and executes reductions and map-reduce aggregations across threads using `upflow`.

## Loading and Saving Data

`up.data` infers column types automatically when reading CSV, TSV, JSON, or JSONL files. Missing tokens (`""`, `null`, `NA`, `NaN`, `None`) set the row validity bit to `false` rather than forcing numeric columns into strings.

```up
import { parseCsvOptions, readCsv, readUpdf, renderTerminalTable, writeUpdf } from up.data

func main() {
    df = readCsv("sales.csv")
    print(df.info())

    # Custom delimiters and comment headers
    custom = parseCsvOptions("# export\nwest;120.5\neast;98.0\n", ";", false, 1)

    # Save as compact zlib-compressed binary with CRC32 verification
    writeUpdf("sales.updf", df)
    reloaded = readUpdf("sales.updf")
    print(renderTerminalTable(reloaded, 10, true))
}
```

## Cleaning Missing Data and Feature Engineering

Numeric and string series expose vectorized cleaning, window, ranking, and binning operations without mutating the source column.

```up
import { dfFromSeries, renderTerminalTable, seriesNullableFloat } from up.data

func main() {
    raw = seriesNullableFloat("temp", [18.0, 0.0, 0.0, 24.0, 26.0], [true, false, false, true, true])
    filled = raw.interpolate()
    rolling = filled.rollingMean(3)
    z = filled.zscore()
    buckets = filled.cut([0.0, 20.0, 25.0, 40.0], ["cool", "mild", "warm"])

    df = dfFromSeries([filled, rolling.rename("ma3"), z.rename("zscore"), buckets])
    print(renderTerminalTable(df, 10, false))
}
```

## Filtering, Sorting, and Reshaping

Chain immutable `DataFrame` transformations to filter ranges, sort on multiple keys, compute frequency counts, explode delimited tags, and reshape between wide and long layouts.

```up
import { dfCrosstab, dfPivotAgg, parseCsv, renderTerminalTable } from up.data

func main() {
    df = parseCsv("""region,tier,revenue,tags
west,pro,240.0,core|fast
east,free,85.0,core
west,free,140.0,cloud|fast
east,pro,310.0,cloud
""")

    top = df
        .filterBetween("revenue", 100.0, 350.0)
        .sortByMulti(["region", "revenue"], [true, false])

    counts = dfCrosstab(df, "region", "tier")
    pivoted = dfPivotAgg(df, "region", "tier", "revenue", "mean")
    exploded = df.explode("tags", "|")

    print(renderTerminalTable(top, 10, false))
    print(renderTerminalTable(counts, 10, false))
    print(renderTerminalTable(pivoted, 10, false))
    print(renderTerminalTable(exploded, 10, false))
}
```

## GroupBy Aggregations and Joins

Use `dfGroupBy` for single keys and `dfGroupByMulti` for composite keys. Relational joins support all 7 standard modes (`inner`, `left`, `right`, `outer`, `semi`, `anti`, `cross`) plus ordered time-series as-of joins (`backward`, `forward`, `nearest`).

```up
import { dfFromSeries, dfJoinAsof, renderTerminalTable, seriesFloat, seriesStr } from up.data

func main() {
    trades = dfFromSeries([
        seriesFloat("ts", [10.0, 22.0, 35.0]),
        seriesStr("symbol", ["UP", "UP", "UP"])
    ])
    quotes = dfFromSeries([
        seriesFloat("ts", [8.0, 20.0, 25.0, 40.0]),
        seriesFloat("bid", [100.0, 102.0, 105.0, 110.0])
    ])

    aligned = dfJoinAsof(trades, quotes, "ts", "backward")
    print(renderTerminalTable(aligned, 10, false))
}
```

## Lazy Queries and Parallel Partitions

For larger workloads, wrap a `DataFrame` or CSV path in a `LazyFrame` to inspect the optimized operator plan before execution, or split into a `PartitionedFrame` to run map-reduce sums and filters across multiple CPU threads.

```up
import { dataFormatFloat, dfPartition, readCsv, renderTerminalTable, scanFrame } from up.data

func main() {
    df = readCsv("transactions.csv")

    plan = scanFrame(df)
        .sortBy("revenue", false)
        .filterGt("revenue", 250.0)
        .select(["region", "revenue"])
        .limit(20)

    print(plan.explain())
    top20 = plan.collect()

    shards = dfPartition(df, 4)
    total = shards.sumPar("revenue")
    byRegion = shards.groupBySumPar("region", "revenue")
    print(renderTerminalTable(byRegion, 10, false))
    print("total:", dataFormatFloat(total, 2))
}
```
