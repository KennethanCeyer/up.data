# User Guide

This guide introduces `up.data` for engineers and data scientists moving tabular pipelines from Python or building native analytics in `up` (requires `up v0.5.14`). Every example compiles directly with `up run -O3`.

## Core Data Structures

`up.data` organizes tabular data around 4 primary abstractions:

1. `Series`: a typed, nullable 1D column vector (`f64`, `i64`, `str`, or `bool`) with an explicit validity bitmap.
2. `DataFrame`: an immutable collection of equal length `Series` columns indexed by column name.
3. `LazyFrame`: a deferred query builder that optimizes filter order before executing on an in-memory `DataFrame` or a CSV file on disk.
4. `PartitionedFrame`: a shard container that splits rows into `N` partitions and executes reductions and map-reduce aggregations across threads using `upflow`.

## Loading and Saving Data

`up.data` infers column types automatically when reading CSV, TSV, JSON, or JSONL files. Missing tokens (`""`, `null`, `NA`, `NaN`, `None`) set the row validity bit to `false` rather than forcing numeric columns into strings.

```up
import file
import { parseCsv, parseCsvOptions, readUpdf, renderTerminalTable, writeUpdf } from up.data

func main() {
    df = parseCsv("region,revenue\nwest,120.5\neast,98.0\n")
    print(df.info())

    # Custom delimiters and comment headers
    custom = parseCsvOptions("# export\nwest;120.5\neast;98.0\n", ";", false, 1)
    print(custom.nrows())

    # Save as compact striped LZ4 binary with xxhash64 verification
    updfPath = file.tempDir() + "/up_data_guide_sales.updf"
    writeUpdf(updfPath, df)
    reloaded = readUpdf(updfPath)
    print(renderTerminalTable(reloaded, 10, false))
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

## Filtering, Chaining, `df.query`, and Native `upquery`

Every transformation is available directly as a fluent method on `DataFrame`, `Series`, `GroupBy`, `LazyFrame`, and `PartitionedFrame` — and can be freely used separately, simultaneously, or mixed with Pandas-style `df.query`/`df.eval` and native `up` `upquery` (`from r in df.rows() ...`):

```up
import { dfFromRows, parseCsv } from up.data

func main() {
    df = parseCsv("""region,tier,revenue,cost,tags
west,pro,240.0,100.0,core|fast
east,free,85.0,60.0,core
west,free,140.0,80.0,cloud|fast
east,pro,310.0,130.0,cloud
""")

    # 1. Pure fluent chaining + Pandas-style declarative query/eval
    top = df
        .query("revenue >= 100 and region in ('west', 'east')")
        .eval("margin = revenue - cost; margin_pct = round(margin / revenue * 100, 1)")
        .sortByMulti(["region", "margin"], [true, false])

    # 2. Pure native upquery standalone over df.rows()
    picked = from r in df.rows()
             where r.f("revenue") > 120.0 && r.s("tier") == "pro"
             orderby r.f("revenue") desc
             select r
    proOnly = dfFromRows(picked)

    # 3. Mixed fluent chaining + inline native upquery (.queryRows) + GroupBy chaining
    report = df
        .assignExpr("margin", "revenue - cost")
        .queryRows(rows =>
            from r in rows
            where r.f("margin") >= 60.0
            orderby r.f("margin") desc
            select r
        )
        .groupBy("region")
        .aggMulti([["revenue", "sum", "total_rev"], ["margin", "mean", "avg_margin"]])
        .sortDesc("total_rev")

    print(top.toTable(10, false))
    print(proOnly.toTable(10, false))
    print(report.toTable(10, false))
    print(df.crosstab("region", "tier").toTable(10, false))
    print(df.pivotTable("region", "tier", "revenue", "mean").toTable(10, false))
}
```

## GroupBy Aggregations and Joins

Chain `df.groupBy(col)` or `df.groupByMulti(cols)` with `agg`, `aggMulti`, `transformMean`, `transformSum`, `head`, or `getGroup`. Relational joins (`df.join`, `df.joinOn`, `df.merge`, `df.joinAsof`) support all 7 standard modes (`inner`, `left`, `right`, `outer`, `semi`, `anti`, `cross`) plus ordered time-series as-of joins (`backward`, `forward`, `nearest`).

```up
import { dfFromSeries, seriesFloat, seriesStr } from up.data

func main() {
    trades = dfFromSeries([
        seriesFloat("ts", [10.0, 22.0, 35.0]),
        seriesStr("symbol", ["UP", "UP", "UP"])
    ])
    quotes = dfFromSeries([
        seriesFloat("ts", [8.0, 20.0, 25.0, 40.0]),
        seriesFloat("bid", [100.0, 102.0, 105.0, 110.0])
    ])

    aligned = trades.joinAsof(quotes, "ts", "backward")
    print(aligned.toTable(10, false))
}
```

## Lazy Queries and Dask-Style Parallel Partitions

Chain `df.lazy()` (or `scanCsv(path)`) for deferred predicate/projection pushdown, or `df.repartition(n)` for Dask-style `PartitionedFrame` parallel pipelines (`mapPartitions`, `query`, `filter`, `assignExpr`, `groupByAggPar`, `head`, `sumPar`, `meanPar`, `minPar`, `maxPar`). Both integrate directly with native `upquery` via `.rows()` and `.queryRows(...)`:

```up
import { dataFormatFloat, parseCsv } from up.data

func main() {
    df = parseCsv("""region,revenue,cost
west,320.0,140.0
east,280.0,110.0
west,410.0,190.0
north,150.0,80.0
east,360.0,150.0
""")

    plan = df.lazy()
        .query("revenue > 250")
        .assignExpr("net", "revenue - cost")
        .sortDesc("net")
        .head(20)

    print(plan.explain())
    top20 = plan.collect()
    print(top20.toTable(10, false))

    shards = df.repartition(4)
        .query("revenue > 100")
        .assignExpr("net", "revenue - cost")
    print(shards.groupByAggPar("region", "net", ["count", "sum", "mean"]).toTable(10, false))
    print("total:", dataFormatFloat(shards.sumPar("net"), 2))
}
```
