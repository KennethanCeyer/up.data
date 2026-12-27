# up.data API Reference

Complete API reference for `up.data` covering 815 exported symbols across 25 modules.

## Modules

| Module | Source | Symbols | Description |
| --- | --- | ---: | --- |
| [Package Entry Point](#mod) | `src/mod.up` | 1 | Unified re-export of all up.data subsystems and package version metadata. |
| [Series Core & Typed Accessors](#series-core) | `src/series/core.up` | 57 | Columnar Series container, dtype tags (f64, i64, str, bool, date, timestamp, duration), null masks, and constructors. |
| [Series Gather, Radix Sort & Uniqueness](#series-sort) | `src/series/sort.up` | 21 | Parallel gather kernels, O(n) LSD radix sort, dictionary counting sort, argsort, unique, valueCounts, and membership. |
| [Series Numeric & Statistical Ops](#series-numeric) | `src/series/numeric.up` | 51 | Vectorized arithmetic, descriptive stats, quantiles, ranking, scaling, binning, comparisons, and functional maps. |
| [Series String & Regex Ops](#series-string) | `src/series/string.up` | 16 | Case/trim/slice transforms, substring predicates, regex extract/replace/match, and delimiter splitting. |
| [Series Date, Timestamp & Duration](#series-datetime) | `src/series/datetime.up` | 41 | Native calendar Date, tz-aware UTC/offset Timestamp, and Duration Series with ISO-8601 parsing, calendar accessors, and truncation. |
| [Series Rolling, EWMA & Null Fills](#series-rolling) | `src/series/rolling.up` | 24 | Parallel O(n) rolling mean/sum/std/min/max/quantile, EWMA, expanding/cumulative ops, and unified fillNull strategies. |
| [DataFrame Core & DataRow](#df-core) | `src/df/core.up` | 77 | Columnar DataFrame container, zero-copy DataRow upquery views, single-spawn multi-column gather, joins, and parallel reductions. |
| [DataFrame Filter, Sort & Null Cleaning](#df-sort-filter) | `src/df/sort_filter.up` | 63 | Parallel numeric/string filtering, bucket+radix multi-key sorting, sampling, deduplication, and fillNull/dropNulls. |
| [DataFrame Reshape & Fluent I/O](#df-reshape) | `src/df/reshape.up` | 38 | Vertical/horizontal concat, melt/unpivot, pivot/crosstab, explode, Markdown/HTML, and fluent CSV/JSON/UPDF/Parquet/Arrow I/O. |
| [DataFrame Window Functions & Resampling](#df-window) | `src/df/window.up` | 37 | Partitioned & ordered WindowSpec (`over()`) for rowNumber/rank/denseRank/lag/lead/cum/rolling/ewm plus time-series groupByDynamic/resample. |
| [Declarative Query & Eval Engine](#query) | `src/query.up` | 37 | Vectorized Pandas-style boolean query filtering (`df.query`), computed column expressions (`df.assignExpr`), and multi-statement scripts (`df.eval`). |
| [GroupBy Aggregations](#groupby) | `src/groupby.up` | 28 | Hash-partitioned group aggregations (count, sum, mean, min, max, std, median, multi-metric, and transforms). |
| [Relational Multi-Key & As-Of Joins](#join) | `src/join.up` | 17 | Single- and multi-key inner, left, right, full outer, semi, anti, and cross joins plus partitioned as-of joins with tolerance. |
| [Shared Schema Inference & Delimited Writer](#codec-schema) | `src/codec/schema.up` | 19 | Shared type inference, auto-promotion diagnostics, UTF-8 sanitization, BOM stripping, and RFC 4180 CSV/TSV formatting. |
| [RFC 4180 Fallback & Streaming Readers](#codec-csv-rfc4180) | `src/codec/csv_rfc4180.up` | 8 | Quoted/multiline CSV parser plus bounded-memory streaming chunked CSV/JSONL readers with scan-level predicate pushdown. |
| [64-Bit SWAR Parallel CSV/TSV Engine](#codec-csv-swar) | `src/codec/csv_swar.up` | 20 | Multi-threaded parallel range I/O and zero-copy 64-bit SWAR byte-slice CSV/TSV parsing with column projection pushdown. |
| [JSON, JSONL, TOML, YAML & XLSX Codecs](#codec-structured) | `src/codec/structured.up` | 27 | Structured document and spreadsheet codecs with BOM stripping, malformed-line tolerance, and ZIP magic guards. |
| [UPDF Binary Columnar Codec](#codec-updf) | `src/codec/updf.up` | 16 | Parallel row-group striped LZ4 + xxhash64 `.updf` v3/v2 containers with temporal types, projection pushdown, and v1 compatibility. |
| [Parquet Thrift Compact & RLE Codec](#codec-parquet-thrift) | `src/codec/parquet_thrift.up` | 28 | Apache Thrift Compact Protocol wire encoder/decoder, RLE/BitPacked hybrid codec, and Snappy/Zstd/Gzip page compression. |
| [Apache Parquet Reader & Writer](#codec-parquet) | `src/codec/parquet.up` | 19 | Interoperable Apache Parquet v1/v2 reader & writer (Uncompressed/Snappy/Gzip/Zstd, PLAIN/RLE_DICTIONARY, column pruning). |
| [Apache Arrow IPC Reader & Writer](#codec-arrow) | `src/codec/arrow.up` | 37 | Interoperable Apache Arrow IPC File Format (.arrow / .feather v2) FlatBuffers reader & writer with Utf8/LargeUtf8/Utf8View and pruning. |
| [LazyFrame Query Optimizer](#lazy-plan) | `src/lazy/plan.up` | 90 | Deferred query planner with Predicate Pushdown, Projection Pushdown, Common Subplan Elimination (CSE), explain(), and telemetry. |
| [PartitionedFrame Parallel Shards](#lazy-partitioned) | `src/lazy/partitioned.up` | 33 | Dask-style shard-partitioned DataFrames executing map-reduce filters, sums, and GroupBy aggregations in parallel via upflow. |
| [Terminal & upnote Display](#terminal) | `src/terminal.up` | 10 | UTF-8/CJK width-aligned Unicode box-drawing terminal table renderer and upnote structured MIME serializer. |

<a id="mod"></a>
## Package Entry Point

Unified re-export of all up.data subsystems and package version metadata.

### `upDataVersion`

```up
func upDataVersion() -> str
```

Return the current semantic version string of the up.data package.

Returns: Package version string (for example "0.2.0").

<a id="series-core"></a>
## Series Core & Typed Accessors

Columnar Series container, dtype tags (f64, i64, str, bool, date, timestamp, duration), null masks, and constructors.

### `DTYPE_FLOAT`

```up
const DTYPE_FLOAT: int = 0
```

Data type identifier for 64-bit floating-point Series.

### `DTYPE_INT`

```up
const DTYPE_INT: int = 1
```

Data type identifier for 64-bit signed integer Series.

### `DTYPE_STR`

```up
const DTYPE_STR: int = 2
```

Data type identifier for UTF-8 string Series.

### `DTYPE_BOOL`

```up
const DTYPE_BOOL: int = 3
```

Data type identifier for boolean Series.

### `DTYPE_DATE`

```up
const DTYPE_DATE: int = 4
```

Data type identifier for calendar Date Series (days since 1970-01-01 stored in ivals).

### `DTYPE_TIMESTAMP`

```up
const DTYPE_TIMESTAMP: int = 5
```

Data type identifier for timezone-aware Timestamp Series (UTC microseconds since epoch stored in ivals with tzOffsetSec).

### `DTYPE_DURATION`

```up
const DTYPE_DURATION: int = 6
```

Data type identifier for signed Duration Series (microseconds stored in ivals).

### `dataThreadCount`

```up
func dataThreadCount() -> int
```

Return the configured worker thread count for parallel columnar kernels (UPDATA_THREADS or default 8).

Returns: Number of worker threads (>= 1, capped at 16).

### `dtypeIsIntBacked`

```up
func dtypeIsIntBacked(dtype: int) -> bool
```

Return true if a dtype stores its payload in the int64 ivals buffer.

Parameters:
- `dtype`: Integer dtype tag.

Returns: True for int64, date, timestamp, or duration dtypes.

### `dtypeName`

```up
func dtypeName(dtype: int) -> str
```

Return a human-readable label for a column dtype code.

Parameters:
- `dtype`: Integer dtype tag (DTYPE_FLOAT..DTYPE_DURATION).

Returns: Short dtype name ("f64", "i64", "str", "bool", "date", "timestamp", or "duration").

### `dataFormatFloat`

```up
func dataFormatFloat(v: float, decimals: int) -> str
```

Format a float64 with compact decimal precision, trimming trailing zeros.

Parameters:
- `v`: Floating-point value to format.
- `decimals`: Maximum number of decimal places.

Returns: Formatted string representation.

### `seriesGatherF64Worker`

```up
func seriesGatherF64Worker(pSrc: Ptr, pIdx: Ptr, pDst: Ptr, start: int, end: int) -> int
```

Worker helper gathering f64 values over [start, end) into an output buffer.

Parameters:
- `pSrc`: Source f64 array pointer.
- `pIdx`: Row index array pointer (i64).
- `pDst`: Destination f64 array pointer.
- `start`: Inclusive start index.
- `end`: Exclusive end index.

Returns: Number of elements gathered.

### `seriesGatherI64Worker`

```up
func seriesGatherI64Worker(pSrc: Ptr, pIdx: Ptr, pDst: Ptr, start: int, end: int) -> int
```

Worker helper gathering i64 values over [start, end) into an output buffer.

Parameters:
- `pSrc`: Source i64 array pointer.
- `pIdx`: Row index array pointer (i64).
- `pDst`: Destination i64 array pointer.
- `start`: Inclusive start index.
- `end`: Exclusive end index.

Returns: Number of elements gathered.

### `seriesGatherU8Worker`

```up
func seriesGatherU8Worker(pSrc: Ptr, pIdx: Ptr, pDst: Ptr, start: int, end: int) -> int
```

Worker helper gathering u8 dictionary codes over [start, end) into an output Bytes buffer.

Parameters:
- `pSrc`: Source u8 codes pointer.
- `pIdx`: Row index array pointer (i64).
- `pDst`: Destination u8 codes pointer.
- `start`: Inclusive start index.
- `end`: Exclusive end index.

Returns: Number of codes gathered.

### `seriesGatherI32Worker`

```up
func seriesGatherI32Worker(pSrc: Ptr, pIdx: Ptr, pDst: Ptr, start: int, end: int) -> int
```

Worker helper gathering i32 dictionary codes over [start, end) into an output Bytes buffer.

Parameters:
- `pSrc`: Source i32 codes pointer.
- `pIdx`: Row index array pointer (i64).
- `pDst`: Destination i32 codes pointer.
- `start`: Inclusive start index.
- `end`: Exclusive end index.

Returns: Number of codes gathered.

### `SeriesStats`

```up
class SeriesStats
```

Summary statistics container produced by Series.describe.

Fields:
- `count: int`
- `nulls: int`
- `mean: float`
- `std: float`
- `min: float`
- `q25: float`
- `median: float`
- `q75: float`
- `max: float`
- `sum: float`

### `SeriesStats.init`

```up
func SeriesStats.init(count: int, nulls: int, mean: float, std: float, min: float, q25: float, median: float, q75: float, max: float, sum: float) -> SeriesStats
```

Initialize a SeriesStats summary record.

Parameters:
- `count`: Number of non-null observations.
- `nulls`: Number of null observations.
- `mean`: Arithmetic mean.
- `std`: Sample standard deviation.
- `min`: Minimum value.
- `q25`: 25th percentile.
- `median`: 50th percentile.
- `q75`: 75th percentile.
- `max`: Maximum value.
- `sum`: Arithmetic sum.

### `ValueCount`

```up
class ValueCount
```

Frequency pair produced by Series.valueCounts.

Fields:
- `value: str`
- `count: int`

### `ValueCount.init`

```up
func ValueCount.init(value: str, count: int) -> ValueCount
```

Create a ValueCount entry.

Parameters:
- `value`: Distinct stringified value.
- `count`: Occurrence frequency.

### `Series`

```up
class Series
```

Typed columnar vector with null validity bitmap, dictionary string encoding, temporal types, and parallel kernels.

Fields:
- `name: str`
- `dtype: int`
- `fvals: List<float>`
- `ivals: List<int>`
- `svals: List<str>`
- `bvals: List<bool>`
- `valid: List<bool>`
- `nrows: int`
- `allValid: bool`
- `isDict: bool`
- `dict: List<str>`
- `codes: Bytes`
- `codeWidth: int`
- `tzOffsetSec: int`

### `Series.init`

```up
func Series.init(name: str, dtype: int, fvals: List<float>, ivals: List<int>, svals: List<str>, bvals: List<bool>, valid: List<bool>) -> Series
```

Construct a Series from explicit typed backing buffers and validity mask.

Parameters:
- `name`: Column name.
- `dtype`: Column dtype tag (DTYPE_FLOAT..DTYPE_DURATION).
- `fvals`: Float64 backing buffer (used when dtype == DTYPE_FLOAT).
- `ivals`: Int64 backing buffer (used for int, date, timestamp, duration).
- `svals`: String backing buffer (used when dtype == DTYPE_STR).
- `bvals`: Bool backing buffer (used when dtype == DTYPE_BOOL).
- `valid`: Validity bitmap (true means non-null, false means null).

### `Series.len`

```up
func Series.len() -> int
```

Return the number of elements in the Series.

Returns: Element count including nulls.

### `Series.isValidAt`

```up
func Series.isValidAt(i: int) -> bool
```

Check whether element i is non-null (fast path avoids validity bitmap when allValid is true).

Parameters:
- `i`: Zero-based element index.

Returns: True if valid (non-null).

### `Series.dictCodeAt`

```up
func Series.dictCodeAt(i: int) -> int
```

Read dictionary code for row i when isDict is true.

Parameters:
- `i`: Zero-based element index.

Returns: Dictionary code index.

### `Series.isNull`

```up
func Series.isNull(i: int) -> bool
```

Return true when element i is null.

Parameters:
- `i`: Zero-based element index.

Returns: True if null.

### `Series.nullCount`

```up
func Series.nullCount() -> int
```

Count the number of null entries in the Series.

Returns: Total null count.

### `Series.rename`

```up
func Series.rename(newName: str) -> Series
```

Return a copy of the Series with a new name.

Parameters:
- `newName`: Replacement Series name.

Returns: Renamed Series sharing buffers in O(1).

### `Series.atFloat`

```up
func Series.atFloat(i: int) -> float
```

Read element i as float64 (converts int, temporal, and bool cleanly).

Parameters:
- `i`: Zero-based element index.

Returns: Numeric float64 value.

### `Series.atInt`

```up
func Series.atInt(i: int) -> int
```

Read element i as int64 (returns raw days/microseconds for temporal columns).

Parameters:
- `i`: Zero-based element index.

Returns: Integer value.

### `Series.atStr`

```up
func Series.atStr(i: int) -> str
```

Read element i as string ("null" when missing; ISO-8601 for temporal columns).

Parameters:
- `i`: Zero-based element index.

Returns: String value.

### `Series.atBool`

```up
func Series.atBool(i: int) -> bool
```

Read element i as boolean.

Parameters:
- `i`: Zero-based element index.

Returns: Boolean value.

### `Series.toFloatList`

```up
func Series.toFloatList() -> List<float>
```

Extract all elements as a float64 list (nulls become 0.0 unless filtered).

Returns: Float64 list aligned with this Series.

### `Series.toStrList`

```up
func Series.toStrList() -> List<str>
```

Extract all elements as a string list.

Returns: String list aligned with this Series.

### `Series.toIntList`

```up
func Series.toIntList() -> List<int>
```

Export non-null values as a native List<int> (ready for upquery `from x in s.toIntList()`).

Returns: List of integer values.

### `Series.toBoolList`

```up
func Series.toBoolList() -> List<bool>
```

Export non-null values as a native List<bool> (ready for upquery `from b in s.toBoolList()`).

Returns: List of boolean values.

### `Series.emptyLike`

```up
func Series.emptyLike() -> Series
```

Construct an empty Series with the same schema (name, dtype, dictionary/timezone metadata) as this Series.

Returns: Empty Series preserving metadata.

### `Series.slice`

```up
func Series.slice(start: int, end: int) -> Series
```

Slice the Series over the half-open interval [start, end).

Parameters:
- `start`: Inclusive start index.
- `end`: Exclusive end index.

Returns: Sliced Series.

### `Series.head`

```up
func Series.head(k: int) -> Series
```

Return the first k elements of the Series.

Parameters:
- `k`: Maximum number of elements to keep.

Returns: Leading slice.

### `Series.tail`

```up
func Series.tail(k: int) -> Series
```

Return the last k elements of the Series.

Parameters:
- `k`: Maximum number of elements to keep.

Returns: Trailing slice.

### `Series.filterMask`

```up
func Series.filterMask(mask: List<bool>) -> Series
```

Keep only elements where mask[i] is true.

Parameters:
- `mask`: Boolean filter mask matching Series length.

Returns: Filtered Series.

### `Series.dropna`

```up
func Series.dropna() -> Series
```

Drop all null entries from the Series.

Returns: Series containing only non-null elements.

### `Series.astypeFloat`

```up
func Series.astypeFloat() -> Series
```

Cast the Series to float64 while preserving nulls.

Returns: Float64 Series.

### `Series.astypeInt`

```up
func Series.astypeInt() -> Series
```

Cast Series values to 64-bit signed integer preserving null positions.

Returns: Converted int64 Series.

### `Series.astypeStr`

```up
func Series.astypeStr() -> Series
```

Cast the Series to string while preserving nulls.

Returns: String Series.

### `Series.isna`

```up
func Series.isna() -> List<bool>
```

Return a boolean mask where true indicates a null entry.

Returns: Boolean null mask of length len().

### `Series.notna`

```up
func Series.notna() -> List<bool>
```

Return a boolean mask where true indicates a non-null entry.

Returns: Boolean validity mask of length len().

### `seriesFloat`

```up
func seriesFloat(name: str, vals: List<float>) -> Series
```

Create a float64 Series (omits validity bitmap when no NaN values exist; IEEE-754 NaN entries are normalized to null).

Parameters:
- `name`: Column name.
- `vals`: Float64 data values.

Returns: Constructed float64 Series.

### `seriesNullableFloat`

```up
func seriesNullableFloat(name: str, vals: List<float>, valid: List<bool>) -> Series
```

Create a nullable float64 Series with an explicit validity bitmap (IEEE-754 NaN entries are normalized to null).

Parameters:
- `name`: Column name.
- `vals`: Float64 values.
- `valid`: Validity mask (false marks missing/null entries).

Returns: Nullable float64 Series.

### `seriesInt`

```up
func seriesInt(name: str, vals: List<int>) -> Series
```

Create a non-null int64 Series (zero-overhead omitted validity bitmap).

Parameters:
- `name`: Column name.
- `vals`: Int64 data values.

Returns: Constructed int64 Series.

### `seriesNullableInt`

```up
func seriesNullableInt(name: str, vals: List<int>, valid: List<bool>) -> Series
```

Create a nullable int64 Series with an explicit validity bitmap.

Parameters:
- `name`: Column name.
- `vals`: Int64 values.
- `valid`: Validity mask (false marks missing/null entries).

Returns: Nullable int64 Series.

### `seriesStr`

```up
func seriesStr(name: str, vals: List<str>) -> Series
```

Create a non-null string Series (zero-overhead omitted validity bitmap).

Parameters:
- `name`: Column name.
- `vals`: String data values.

Returns: Constructed string Series.

### `seriesDictStr`

```up
func seriesDictStr(name: str, dict: List<str>, codes: Bytes, codeWidth: int, nrows: int) -> Series
```

Create a non-null dictionary-encoded string Series backed by packed u8 or i32 codes.

Parameters:
- `name`: Column name.
- `dict`: Unique string dictionary.
- `codes`: Packed code bytes (u8 when codeWidth == 1, i32 when codeWidth == 4).
- `codeWidth`: Byte width per code (1 or 4).
- `nrows`: Number of rows.

Returns: Dictionary-encoded string Series.

### `seriesNullableDictStr`

```up
func seriesNullableDictStr(name: str, dict: List<str>, codes: Bytes, codeWidth: int, valid: List<bool>) -> Series
```

Create a nullable dictionary-encoded string Series backed by packed codes and explicit validity mask.

Parameters:
- `name`: Column name.
- `dict`: Unique string dictionary.
- `codes`: Packed code bytes (u8 when codeWidth == 1, i32 when codeWidth == 4).
- `codeWidth`: Byte width per code (1 or 4).
- `valid`: Validity mask aligned with nrows.

Returns: Nullable dictionary-encoded string Series.

### `seriesNullableStr`

```up
func seriesNullableStr(name: str, vals: List<str>, valid: List<bool>) -> Series
```

Create a nullable string Series with an explicit validity bitmap.

Parameters:
- `name`: Column name.
- `vals`: String values.
- `valid`: Validity mask (false marks missing/null entries).

Returns: Nullable string Series.

### `seriesBool`

```up
func seriesBool(name: str, vals: List<bool>) -> Series
```

Create a non-null boolean Series (zero-overhead omitted validity bitmap).

Parameters:
- `name`: Column name.
- `vals`: Boolean data values.

Returns: Constructed boolean Series.

### `seriesNullableBool`

```up
func seriesNullableBool(name: str, vals: List<bool>, valid: List<bool>) -> Series
```

Create a nullable boolean Series with an explicit validity bitmap.

Parameters:
- `name`: Column name.
- `vals`: Boolean values.
- `valid`: Validity mask (false marks missing/null entries).

Returns: Nullable boolean Series.

### `seriesLinspace`

```up
func seriesLinspace(name: str, start: float, stop: float, count: int) -> Series
```

Create an evenly spaced float64 Series over [start, stop].

Parameters:
- `name`: Column name.
- `start`: Start value.
- `stop`: Inclusive end value.
- `count`: Number of points (>= 1).

Returns: Float64 Series.

<a id="series-sort"></a>
## Series Gather, Radix Sort & Uniqueness

Parallel gather kernels, O(n) LSD radix sort, dictionary counting sort, argsort, unique, valueCounts, and membership.

### `Series.takePtrDense`

```up
func Series.takePtrDense(pIdx: Ptr, n: int) -> Series
```

Fast-path gather for dense non-null Series when all indices are guaranteed non-negative.

Parameters:
- `pIdx`: Raw pointer to n int64 row indices.
- `n`: Number of rows to gather (> 0).

Returns: Gathered Series preserving dtype, dictionary, and timezone metadata.

### `Series.takePtrDictDense`

```up
func Series.takePtrDictDense(pIdx: Ptr, n: int, w: int) -> Series
```

Fast-path dense gather for dictionary-encoded string Series (u8 or i32 codes).

Parameters:
- `pIdx`: Raw pointer to n int64 row indices.
- `n`: Number of rows to gather.
- `w`: Worker thread count.

Returns: Gathered dictionary string Series.

### `Series.takePtrNullable`

```up
func Series.takePtrNullable(pIdx: Ptr, n: int) -> Series
```

Nullable gather fallback supporting nulls and negative indices across all dtypes.

Parameters:
- `pIdx`: Raw pointer to n int64 row indices (negative produces null).
- `n`: Number of rows to gather.

Returns: Gathered nullable Series.

### `Series.takePtr`

```up
func Series.takePtr(pIdx: Ptr, n: int, allNonNeg: bool) -> Series
```

Gather elements using a raw int64 row index pointer (supports parallel fast paths for dense non-null columns).

Parameters:
- `pIdx`: Raw pointer to n int64 row indices.
- `n`: Number of rows to gather.
- `allNonNeg`: True when caller guarantees every index in pIdx is in [0, this.nrows).

Returns: Gathered Series preserving name, dtype, dictionary, and timezone metadata.

### `Series.take`

```up
func Series.take(indices: List<int>) -> Series
```

Gather elements at the given row indices into a new Series.

Parameters:
- `indices`: Row indices to select (negative index yields a null entry).

Returns: Gathered Series preserving name and dtype.

### `dataFloatBitsToSortKey`

```up
func dataFloatBitsToSortKey(bits: int, ascending: bool) -> int
```

Convert raw IEEE-754 float64 bit pattern into a total-order signed int64 sort key.

Parameters:
- `bits`: Raw 64-bit IEEE-754 representation read as signed int64.
- `ascending`: Sort ascending when true, descending when false.

Returns: Order-preserving signed int64 key.

### `dataInsertionSortPairsPtr`

```up
func dataInsertionSortPairsPtr(kSrc: Ptr, iSrc: Ptr, n: int, outIdx: Ptr) -> nil
```

Insertion sort fallback for small (key, index) pair buffers (n <= 32).

Parameters:
- `kSrc`: Input signed int64 keys pointer.
- `iSrc`: Input int64 row indices pointer.
- `n`: Element count.
- `outIdx`: Output int64 row indices pointer.

### `dataRadixSortPairsPtr`

```up
func dataRadixSortPairsPtr(kSrc: Ptr, iSrc: Ptr, n: int, outIdx: Ptr) -> nil
```

Stably sort n (key, index) pairs in place via 8-bit LSD radix sort with xor-diff constant-byte skip optimization.

Parameters:
- `kSrc`: Input signed int64 keys pointer (n * 8 bytes).
- `iSrc`: Input int64 row indices pointer (n * 8 bytes).
- `n`: Number of elements to sort.
- `outIdx`: Output int64 row indices pointer (n * 8 bytes).

### `dataArgsortFloat`

```up
func dataArgsortFloat(vals: List<float>, valid: List<bool>, ascending: bool) -> List<int>
```

Stable O(n) radix argsort of row indices using float64 keys and null-last ordering.

Parameters:
- `vals`: Float64 sort keys.
- `valid`: Validity mask aligned with vals (empty means all valid).
- `ascending`: Sort ascending when true, descending when false.

Returns: Permutation list of row indices.

### `dataStrCmp`

```up
func dataStrCmp(a: str, b: str) -> int
```

Compare two strings lexicographically by UTF-8 byte order.

Parameters:
- `a`: First string.
- `b`: Second string.

Returns: Negative if a < b, 0 if equal, positive if a > b.

### `dataArgsortInt`

```up
func dataArgsortInt(vals: List<int>, valid: List<bool>, ascending: bool) -> List<int>
```

Stable O(n) radix argsort of row indices using integer keys and null-last ordering.

Parameters:
- `vals`: Integer sort keys.
- `valid`: Validity mask aligned with vals (empty means all valid).
- `ascending`: Sort ascending when true, descending when false.

Returns: Permutation list of row indices.

### `dataArgsortStrDirect`

```up
func dataArgsortStrDirect(vals: List<str>, valid: List<bool>, ascending: bool) -> List<int>
```

Direct stable argsort of row indices using native `List.sort(cmp)` over string keys and null-last ordering.

Parameters:
- `vals`: String sort keys.
- `valid`: Validity mask aligned with vals.
- `ascending`: Sort ascending when true, descending when false.

Returns: Permutation list of row indices.

### `dataDictRanks`

```up
func dataDictRanks(dict: List<str>, ascending: bool) -> List<int>
```

Compute sorted rank mapping for a string dictionary (code -> ascending or descending rank).

Parameters:
- `dict`: Dictionary of distinct strings.
- `ascending`: True for ascending lexicographic rank, false for descending.

Returns: List of integer ranks aligned with dict indices.

### `dataArgsortDict`

```up
func dataArgsortDict(dict: List<str>, codes: Bytes, codeWidth: int, n: int, allValid: bool, valid: List<bool>, ascending: bool) -> List<int>
```

O(n) counting sort argsort for dictionary-encoded string Series (nulls placed last).

Parameters:
- `dict`: String dictionary.
- `codes`: Packed u8 or i32 dictionary codes.
- `codeWidth`: Code width in bytes (1 or 4).
- `n`: Row count.
- `allValid`: True when column has no nulls.
- `valid`: Validity mask when allValid is false.
- `ascending`: Sort ascending when true, descending when false.

Returns: Permutation list of row indices.

### `dataArgsortStr`

```up
func dataArgsortStr(vals: List<str>, valid: List<bool>, ascending: bool) -> List<int>
```

In-place argsort of row indices using string keys and null-last ordering (dictionary-accelerated for low cardinality).

Parameters:
- `vals`: String sort keys.
- `valid`: Validity mask aligned with vals (empty means all valid).
- `ascending`: Sort ascending when true, descending when false.

Returns: Permutation list of row indices.

### `Series.unique`

```up
func Series.unique() -> List<str>
```

Return distinct non-null stringified values in first-seen order.

Returns: List of unique values.

### `Series.nunique`

```up
func Series.nunique() -> int
```

Count distinct non-null values in the Series.

Returns: Number of unique non-null values.

### `Series.valueCounts`

```up
func Series.valueCounts() -> List<ValueCount>
```

Compute value frequencies sorted descending by count.

Returns: List of ValueCount entries.

### `Series.argsort`

```up
func Series.argsort(ascending: bool) -> List<int>
```

Compute sort permutation indices for this Series (nulls always sorted last).

Parameters:
- `ascending`: Sort ascending when true, descending when false.

Returns: Permutation index list.

### `Series.sortValues`

```up
func Series.sortValues(ascending: bool) -> Series
```

Return a new Series sorted by value.

Parameters:
- `ascending`: Sort ascending when true, descending when false.

Returns: Sorted Series.

### `Series.isin`

```up
func Series.isin(targets: List<str>) -> List<bool>
```

Test membership of each entry against a list of allowed string values.

Parameters:
- `targets`: Allowed string values.

Returns: Boolean mask indicating membership.

<a id="series-numeric"></a>
## Series Numeric & Statistical Ops

Vectorized arithmetic, descriptive stats, quantiles, ranking, scaling, binning, comparisons, and functional maps.

### `Series.sum`

```up
func Series.sum() -> float
```

Compute the sum of all non-null numeric elements.

Returns: Arithmetic sum (0.0 when empty).

### `Series.mean`

```up
func Series.mean() -> float
```

Compute the arithmetic mean of non-null numeric elements.

Returns: Mean value (NaN when no non-null values exist).

### `Series.min`

```up
func Series.min() -> float
```

Compute the minimum non-null numeric value.

Returns: Minimum float64 value.

### `Series.max`

```up
func Series.max() -> float
```

Compute the maximum non-null numeric value.

Returns: Maximum float64 value.

### `Series.variance`

```up
func Series.variance() -> float
```

Compute sample variance with Bessel's correction (ddof = 1).

Returns: Sample variance (0.0 when count < 2).

### `Series.std`

```up
func Series.std() -> float
```

Compute sample standard deviation (ddof = 1).

Returns: Sample standard deviation.

### `Series.quantile`

```up
func Series.quantile(q: float) -> float
```

Compute an interpolated quantile q in [0.0, 1.0] over non-null values.

Parameters:
- `q`: Quantile fraction between 0.0 and 1.0.

Returns: Interpolated quantile value.

### `Series.median`

```up
func Series.median() -> float
```

Compute the median (0.5 quantile) of non-null numeric elements.

Returns: Median value.

### `Series.describe`

```up
func Series.describe() -> SeriesStats
```

Compute a full summary statistics record (count, mean, std, quartiles, min, max, sum).

Returns: SeriesStats record.

### `Series.clip`

```up
func Series.clip(lo: float, hi: float) -> Series
```

Clamp numeric values to [lo, hi] while preserving nulls.

Parameters:
- `lo`: Lower bound.
- `hi`: Upper bound.

Returns: Clipped float64 Series.

### `Series.abs`

```up
func Series.abs() -> Series
```

Compute elementwise absolute value while preserving nulls.

Returns: Float64 Series of absolute values.

### `Series.scale`

```up
func Series.scale(factor: float, offset: float) -> Series
```

Apply an affine transform a * x + b to each numeric element.

Parameters:
- `factor`: Multiplicative scale factor.
- `offset`: Additive offset.

Returns: Transformed float64 Series.

### `Series.rank`

```up
func Series.rank(ascending: bool, dense: bool) -> Series
```

Assign 1-based ordinal or dense ranks to non-null entries (null entries remain null).

Parameters:
- `ascending`: Rank smallest first when true, largest first when false.
- `dense`: Use consecutive dense ranks (1, 1, 2) when true, competition ranks (1, 1, 3) when false.

Returns: Float64 Series containing ranks.

### `Series.pctRank`

```up
func Series.pctRank(ascending: bool) -> Series
```

Compute fractional percentile ranks in (0, 1] for non-null entries.

Parameters:
- `ascending`: Rank smallest first when true, largest first when false.

Returns: Float64 Series of percentile ranks.

### `Series.zscore`

```up
func Series.zscore() -> Series
```

Standardize numeric values into z-scores using (x - mean) / std.

Returns: Standardized float64 Series.

### `Series.minMaxScale`

```up
func Series.minMaxScale() -> Series
```

Normalize numeric values into the [0, 1] interval via min-max scaling.

Returns: Scaled float64 Series.

### `Series.skew`

```up
func Series.skew() -> float
```

Compute sample skewness of non-null numeric entries.

Returns: Sample skewness (0.0 when fewer than 3 valid values or zero variance).

### `Series.kurtosis`

```up
func Series.kurtosis() -> float
```

Compute excess kurtosis (Fisher definition) of non-null numeric entries.

Returns: Sample excess kurtosis (0.0 when fewer than 4 valid values or zero variance).

### `Series.cut`

```up
func Series.cut(edges: List<float>, labels: List<str>) -> Series
```

Bin numeric values into discrete intervals defined by ascending bin edges.

Parameters:
- `edges`: Sorted bin boundary values of length k + 1.
- `labels`: Optional bin labels of length k (auto-generated when empty).

Returns: Categorical string Series of bin assignments.

### `Series.qcut`

```up
func Series.qcut(q: int, labels: List<str>) -> Series
```

Bin numeric values into q equal-frequency quantile buckets.

Parameters:
- `q`: Number of quantile buckets (>= 2).
- `labels`: Optional labels of length q (auto-generated as Q1..Qq when empty).

Returns: Categorical string Series of quantile bucket assignments.

### `Series.add`

```up
func Series.add(other: Series) -> Series
```

Elementwise addition with another numeric Series (fluent chaining wrapper).

Parameters:
- `other`: Right-hand numeric Series.

Returns: Sum float64 Series retaining this column's name.

### `Series.sub`

```up
func Series.sub(other: Series) -> Series
```

Elementwise subtraction with another numeric Series (fluent chaining wrapper).

Parameters:
- `other`: Right-hand numeric Series.

Returns: Difference float64 Series retaining this column's name.

### `Series.mul`

```up
func Series.mul(other: Series) -> Series
```

Elementwise multiplication with another numeric Series (fluent chaining wrapper).

Parameters:
- `other`: Right-hand numeric Series.

Returns: Product float64 Series retaining this column's name.

### `Series.div`

```up
func Series.div(other: Series) -> Series
```

Elementwise division by another numeric Series (fluent chaining wrapper).

Parameters:
- `other`: Denominator numeric Series.

Returns: Quotient float64 Series retaining this column's name.

### `Series.corr`

```up
func Series.corr(other: Series) -> float
```

Compute Pearson correlation coefficient against another numeric Series.

Parameters:
- `other`: Comparison numeric Series.

Returns: Pearson r in [-1, 1].

### `Series.addScalar`

```up
func Series.addScalar(v: float) -> Series
```

Add a constant scalar offset to every valid numeric entry.

Parameters:
- `v`: Scalar offset to add.

Returns: Shifted float64 Series.

### `Series.subScalar`

```up
func Series.subScalar(v: float) -> Series
```

Subtract a constant scalar from every valid numeric entry.

Parameters:
- `v`: Scalar to subtract.

Returns: Shifted float64 Series.

### `Series.mulScalar`

```up
func Series.mulScalar(v: float) -> Series
```

Multiply every valid numeric entry by a scalar factor.

Parameters:
- `v`: Scalar multiplier.

Returns: Scaled float64 Series.

### `Series.divScalar`

```up
func Series.divScalar(v: float) -> Series
```

Divide every valid numeric entry by a scalar divisor (zero yields all nulls).

Parameters:
- `v`: Scalar divisor.

Returns: Scaled float64 Series.

### `Series.pow`

```up
func Series.pow(exp: float) -> Series
```

Raise every valid numeric entry to power exp.

Parameters:
- `exp`: Exponent value.

Returns: Float64 Series of pow(x, exp).

### `Series.sqrt`

```up
func Series.sqrt() -> Series
```

Compute elementwise square root for non-negative valid numeric entries (negative yields null).

Returns: Float64 Series of sqrt(x).

### `Series.log`

```up
func Series.log() -> Series
```

Compute natural logarithm for positive valid numeric entries (non-positive yields null).

Returns: Float64 Series of ln(x).

### `Series.round`

```up
func Series.round(decimals: int) -> Series
```

Round valid numeric entries to the specified number of decimal places.

Parameters:
- `decimals`: Decimal places (0 rounds to nearest integer float).

Returns: Rounded float64 Series.

### `Series.gt`

```up
func Series.gt(v: float) -> List<bool>
```

Return boolean mask where valid numeric values are strictly greater than v.

Parameters:
- `v`: Threshold value.

Returns: Boolean mask list.

### `Series.ge`

```up
func Series.ge(v: float) -> List<bool>
```

Return boolean mask where valid numeric values are greater than or equal to v.

Parameters:
- `v`: Threshold value.

Returns: Boolean mask list.

### `Series.lt`

```up
func Series.lt(v: float) -> List<bool>
```

Return boolean mask where valid numeric values are strictly less than v.

Parameters:
- `v`: Threshold value.

Returns: Boolean mask list.

### `Series.le`

```up
func Series.le(v: float) -> List<bool>
```

Return boolean mask where valid numeric values are less than or equal to v.

Parameters:
- `v`: Threshold value.

Returns: Boolean mask list.

### `Series.eqFloat`

```up
func Series.eqFloat(v: float) -> List<bool>
```

Return boolean mask where valid numeric values equal v.

Parameters:
- `v`: Target value.

Returns: Boolean mask list.

### `Series.eqStr`

```up
func Series.eqStr(target: str) -> List<bool>
```

Return boolean mask where valid string representations equal target.

Parameters:
- `target`: Target string.

Returns: Boolean mask list.

### `Series.between`

```up
func Series.between(lo: float, hi: float) -> List<bool>
```

Return boolean mask where valid numeric values fall within [lo, hi] inclusive.

Parameters:
- `lo`: Inclusive lower bound.
- `hi`: Inclusive upper bound.

Returns: Boolean mask list.

### `Series.mapFloat`

```up
func Series.mapFloat(fn: (float) -> float) -> Series
```

Transform every valid numeric entry with a user closure while preserving nulls.

Parameters:
- `fn`: Transformation closure taking float and returning float.

Returns: Transformed float64 Series.

### `Series.filterFloat`

```up
func Series.filterFloat(pred: (float) -> bool) -> Series
```

Filter Series entries using a numeric predicate closure.

Parameters:
- `pred`: Predicate closure taking float and returning bool.

Returns: Filtered Series containing only matching non-null entries.

### `Series.any`

```up
func Series.any() -> bool
```

Return true if any valid entry is truthy.

Returns: True when at least one valid entry evaluates true.

### `Series.all`

```up
func Series.all() -> bool
```

Return true if every valid entry is truthy (and at least one valid entry exists).

Returns: True when all valid entries evaluate true.

### `Series.argmax`

```up
func Series.argmax() -> int
```

Return the zero-based row index of the first maximum valid numeric value (-1 if none).

Returns: Index of maximum value or -1.

### `Series.argmin`

```up
func Series.argmin() -> int
```

Return the zero-based row index of the first minimum valid numeric value (-1 if none).

Returns: Index of minimum value or -1.

### `seriesAdd`

```up
func seriesAdd(a: Series, b: Series, outName: str) -> Series
```

Elementwise addition of two numeric Series with null propagation.

Parameters:
- `a`: Left operand Series.
- `b`: Right operand Series.
- `outName`: Name for the resulting Series.

Returns: Sum float64 Series.

### `seriesSub`

```up
func seriesSub(a: Series, b: Series, outName: str) -> Series
```

Elementwise subtraction (a - b) of two numeric Series with null propagation.

Parameters:
- `a`: Left operand Series.
- `b`: Right operand Series.
- `outName`: Name for the resulting Series.

Returns: Difference float64 Series.

### `seriesMul`

```up
func seriesMul(a: Series, b: Series, outName: str) -> Series
```

Elementwise multiplication of two numeric Series with null propagation.

Parameters:
- `a`: Left operand Series.
- `b`: Right operand Series.
- `outName`: Name for the resulting Series.

Returns: Product float64 Series.

### `seriesDiv`

```up
func seriesDiv(a: Series, b: Series, outName: str) -> Series
```

Elementwise division (a / b) of two numeric Series (division by zero yields null).

Parameters:
- `a`: Numerator Series.
- `b`: Denominator Series.
- `outName`: Name for the resulting Series.

Returns: Quotient float64 Series.

### `seriesCorr`

```up
func seriesCorr(a: Series, b: Series) -> float
```

Compute Pearson correlation coefficient between two numeric Series.

Parameters:
- `a`: First numeric Series.
- `b`: Second numeric Series.

Returns: Pearson r in [-1, 1] (0.0 when degenerate).

<a id="series-string"></a>
## Series String & Regex Ops

Case/trim/slice transforms, substring predicates, regex extract/replace/match, and delimiter splitting.

### `Series.strLower`

```up
func Series.strLower() -> Series
```

Convert string values to lowercase while preserving nulls.

Returns: Lowercased string Series.

### `Series.strUpper`

```up
func Series.strUpper() -> Series
```

Convert string values to uppercase while preserving nulls.

Returns: Uppercased string Series.

### `Series.strTrim`

```up
func Series.strTrim() -> Series
```

Trim leading and trailing whitespace from string elements.

Returns: Trimmed string Series.

### `Series.strContains`

```up
func Series.strContains(needle: str) -> List<bool>
```

Test whether each element contains a given substring.

Parameters:
- `needle`: Substring to match.

Returns: Boolean mask list aligned with Series length.

### `Series.strReplace`

```up
func Series.strReplace(oldSub: str, newSub: str) -> Series
```

Replace all occurrences of oldSub with newSub across string entries.

Parameters:
- `oldSub`: Substring to search for.
- `newSub`: Replacement substring.

Returns: Transformed string Series.

### `Series.strStartsWith`

```up
func Series.strStartsWith(prefix: str) -> List<bool>
```

Return a boolean mask for entries starting with prefix.

Parameters:
- `prefix`: Required prefix string.

Returns: Boolean match mask.

### `Series.strEndsWith`

```up
func Series.strEndsWith(suffix: str) -> List<bool>
```

Return a boolean mask for entries ending with suffix.

Parameters:
- `suffix`: Required suffix string.

Returns: Boolean match mask.

### `Series.strLen`

```up
func Series.strLen() -> Series
```

Compute byte length of each entry as a nullable integer Series.

Returns: Integer Series of string lengths.

### `Series.strSlice`

```up
func Series.strSlice(start: int, count: int) -> Series
```

Extract a substring slice of length count starting at byte offset start.

Parameters:
- `start`: Zero-based start offset.
- `count`: Maximum bytes to extract.

Returns: Sliced string Series.

### `Series.strRegexContains`

```up
func Series.strRegexContains(pattern: str) -> List<bool>
```

Test whether each string element matches a regular expression pattern.

Parameters:
- `pattern`: Regular expression pattern.

Returns: Boolean match mask aligned with Series length.

### `Series.strExtract`

```up
func Series.strExtract(pattern: str) -> Series
```

Extract the first regex match from each string entry (non-matching entries become null).

Parameters:
- `pattern`: Regular expression pattern.

Returns: Nullable string Series of extracted substrings.

### `Series.strReplaceRegex`

```up
func Series.strReplaceRegex(pattern: str, replacement: str) -> Series
```

Replace all matches of a regular expression pattern with replacement across string entries.

Parameters:
- `pattern`: Regular expression pattern.
- `replacement`: Replacement string.

Returns: Transformed string Series preserving nulls.

### `Series.strSplit`

```up
func Series.strSplit(sep: str) -> List<List<str>>
```

Split every string entry on delimiter sep into a nested list of tokens (nulls yield empty lists).

Parameters:
- `sep`: Delimiter string.

Returns: List of token lists aligned with Series length.

### `Series.strSplitGet`

```up
func Series.strSplitGet(sep: str, idx: int) -> Series
```

Split every string entry on delimiter sep and extract token at zero-based index idx (null if out of range).

Parameters:
- `sep`: Delimiter string.
- `idx`: Zero-based token index (supports negative index from end).

Returns: Nullable string Series of extracted tokens.

### `Series.mapStr`

```up
func Series.mapStr(fn: (str) -> str) -> Series
```

Transform every valid string entry with a user closure while preserving nulls.

Parameters:
- `fn`: Transformation closure taking str and returning str.

Returns: Transformed string Series.

### `Series.filterStr`

```up
func Series.filterStr(pred: (str) -> bool) -> Series
```

Filter Series entries using a string predicate closure.

Parameters:
- `pred`: Predicate closure taking str and returning bool.

Returns: Filtered Series containing only matching non-null entries.

<a id="series-datetime"></a>
## Series Date, Timestamp & Duration

Native calendar Date, tz-aware UTC/offset Timestamp, and Duration Series with ISO-8601 parsing, calendar accessors, and truncation.

### `DT_US_PER_SEC`

```up
const DT_US_PER_SEC: int = 1000000
```

Microseconds per second.

### `DT_US_PER_MIN`

```up
const DT_US_PER_MIN: int = 60000000
```

Microseconds per minute.

### `DT_US_PER_HOUR`

```up
const DT_US_PER_HOUR: int = 3600000000
```

Microseconds per hour.

### `DT_US_PER_DAY`

```up
const DT_US_PER_DAY: int = 86400000000
```

Microseconds per day.

### `dtFloorDiv`

```up
func dtFloorDiv(a: int, b: int) -> int
```

Compute mathematical floor division a / b for possibly negative integers (b > 0).

Parameters:
- `a`: Dividend.
- `b`: Positive divisor.

Returns: Floor quotient.

### `dtFloorMod`

```up
func dtFloorMod(a: int, b: int) -> int
```

Compute non-negative Euclidean remainder a mod b (b > 0).

Parameters:
- `a`: Dividend.
- `b`: Positive divisor.

Returns: Remainder in [0, b - 1].

### `dtPadZero`

```up
func dtPadZero(v: int, width: int) -> str
```

Format a non-negative integer left-padded with zeros to the requested width.

Parameters:
- `v`: Non-negative integer value.
- `width`: Minimum digit width.

Returns: Zero-padded decimal string.

### `dtDaysFromCivil`

```up
func dtDaysFromCivil(year: int, month: int, day: int) -> int
```

Convert proleptic Gregorian (year, month 1..12, day 1..31) to days since 1970-01-01 using native `date.of`.

Parameters:
- `year`: Civil year.
- `month`: Month in 1..12.
- `day`: Day of month in 1..31.

Returns: Signed days since 1970-01-01.

### `dtCivilFromDays`

```up
func dtCivilFromDays(days: int) -> List<int>
```

Convert signed days since 1970-01-01 into [year, month, day] using native `date.fromUnix`.

Parameters:
- `days`: Signed days since 1970-01-01.

Returns: 3-element list [year, month (1..12), day (1..31)].

### `dtWeekdayFromDays`

```up
func dtWeekdayFromDays(days: int) -> int
```

Compute ISO weekday from days since 1970-01-01 (0=Monday .. 6=Sunday, matching Polars/Pandas).

Parameters:
- `days`: Signed days since 1970-01-01.

Returns: Weekday in 0..6 (0=Mon, 6=Sun).

### `dtFormatIsoDate`

```up
func dtFormatIsoDate(days: int) -> str
```

Format days since 1970-01-01 as an ISO-8601 date string ("YYYY-MM-DD").

Parameters:
- `days`: Days since 1970-01-01.

Returns: ISO-8601 date string.

### `dtFormatIsoTimestamp`

```up
func dtFormatIsoTimestamp(microsUtc: int, tzOffsetSec: int) -> str
```

Format UTC microseconds and timezone offset as an ISO-8601 timestamp string.

Parameters:
- `microsUtc`: Microseconds since 1970-01-01T00:00:00Z.
- `tzOffsetSec`: Fixed timezone offset in seconds from UTC (0 formats as "Z").

Returns: ISO-8601 timestamp string.

### `dtFormatDuration`

```up
func dtFormatDuration(micros: int) -> str
```

Format a duration in microseconds as a compact human-readable string (e.g. "1d2h30m", "500ms", "-15s").

Parameters:
- `micros`: Duration in microseconds.

Returns: Formatted duration string.

### `dtParseDigits`

```up
func dtParseDigits(s: str, pos: int, count: int) -> int
```

Parse fixed-width ASCII digits starting at offset pos in s (-1 on invalid digits).

Parameters:
- `s`: Source string.
- `pos`: Start byte index.
- `count`: Number of digits to parse.

Returns: Non-negative parsed integer or -1 if malformed.

### `dtParseIsoDate`

```up
func dtParseIsoDate(raw: str) -> List<int>
```

Parse an ISO-8601 date string ("YYYY-MM-DD") into [ok(1/0), daysSinceEpoch].

Parameters:
- `raw`: Date string.

Returns: 2-element list [ok, daysSinceEpoch].

### `dtParseIsoTimestamp`

```up
func dtParseIsoTimestamp(raw: str) -> List<int>
```

Parse an ISO-8601 timestamp string (UTC 'Z' or '±HH:MM' offset) into [ok(1/0), microsUtc, tzOffsetSec].

Parameters:
- `raw`: Timestamp string (e.g. "2025-03-15T14:30:05.125+09:00" or "2025-03-15 14:30:05Z").

Returns: 3-element list [ok, microsUtc, tzOffsetSec].

### `dtParseDurationUs`

```up
func dtParseDurationUs(raw: str) -> List<int>
```

Parse a duration specification string (e.g. "1d", "2h", "15m", "30s", "500ms", "100us", "-5m") into [ok, micros].

Parameters:
- `raw`: Duration string.

Returns: 2-element list [ok(1/0), microseconds].

### `seriesDate`

```up
func seriesDate(name: str, days: List<int>) -> Series
```

Create a non-null Date Series from signed days since 1970-01-01.

Parameters:
- `name`: Column name.
- `days`: Days since 1970-01-01.

Returns: Date Series.

### `seriesNullableDate`

```up
func seriesNullableDate(name: str, days: List<int>, valid: List<bool>) -> Series
```

Create a nullable Date Series from signed days since 1970-01-01 and validity bitmap.

Parameters:
- `name`: Column name.
- `days`: Days since 1970-01-01.
- `valid`: Validity bitmap.

Returns: Nullable Date Series.

### `seriesDateFromIso`

```up
func seriesDateFromIso(name: str, isoStrings: List<str>) -> Series
```

Parse a list of ISO-8601 date strings ("YYYY-MM-DD") into a Date Series (invalid/empty entries become null).

Parameters:
- `name`: Column name.
- `isoStrings`: List of ISO-8601 date strings.

Returns: Date Series.

### `seriesTimestamp`

```up
func seriesTimestamp(name: str, microsUtc: List<int>, tzOffsetSec: int) -> Series
```

Create a non-null timezone-aware Timestamp Series from UTC microseconds and fixed offset seconds.

Parameters:
- `name`: Column name.
- `microsUtc`: Microseconds since 1970-01-01T00:00:00Z.
- `tzOffsetSec`: Timezone offset in seconds from UTC (0 for UTC).

Returns: Timestamp Series.

### `seriesNullableTimestamp`

```up
func seriesNullableTimestamp(name: str, microsUtc: List<int>, valid: List<bool>, tzOffsetSec: int) -> Series
```

Create a nullable timezone-aware Timestamp Series.

Parameters:
- `name`: Column name.
- `microsUtc`: Microseconds since 1970-01-01T00:00:00Z.
- `valid`: Validity bitmap.
- `tzOffsetSec`: Timezone offset in seconds from UTC.

Returns: Nullable Timestamp Series.

### `seriesTimestampFromIso`

```up
func seriesTimestampFromIso(name: str, isoStrings: List<str>) -> Series
```

Parse a list of ISO-8601 timestamp strings into a timezone-aware Timestamp Series (inherits first valid tz offset).

Parameters:
- `name`: Column name.
- `isoStrings`: List of ISO-8601 timestamp strings.

Returns: Timestamp Series.

### `seriesDuration`

```up
func seriesDuration(name: str, micros: List<int>) -> Series
```

Create a non-null Duration Series from signed microseconds.

Parameters:
- `name`: Column name.
- `micros`: Signed duration values in microseconds.

Returns: Duration Series.

### `seriesNullableDuration`

```up
func seriesNullableDuration(name: str, micros: List<int>, valid: List<bool>) -> Series
```

Create a nullable Duration Series from signed microseconds and validity bitmap.

Parameters:
- `name`: Column name.
- `micros`: Signed duration values in microseconds.
- `valid`: Validity bitmap.

Returns: Nullable Duration Series.

### `seriesDurationFromStr`

```up
func seriesDurationFromStr(name: str, specs: List<str>) -> Series
```

Parse duration strings ("1d", "2h", "30m", "500ms", "-15s") into a Duration Series.

Parameters:
- `name`: Column name.
- `specs`: List of duration specification strings.

Returns: Duration Series.

### `dtSeriesLocalDays`

```up
func dtSeriesLocalDays(s: Series, i: int) -> int
```

Extract civil days since 1970-01-01 for row i of a Date or Timestamp Series (respecting tzOffsetSec).

Parameters:
- `s`: Temporal Series (DTYPE_DATE or DTYPE_TIMESTAMP).
- `i`: Zero-based row index.

Returns: Local calendar days since epoch.

### `Series.dtYear`

```up
func Series.dtYear() -> Series
```

Extract calendar year from a Date or Timestamp Series.

Returns: Int64 Series of 4-digit years preserving nulls.

### `Series.dtMonth`

```up
func Series.dtMonth() -> Series
```

Extract calendar month (1..12) from a Date or Timestamp Series.

Returns: Int64 Series of months preserving nulls.

### `Series.dtDay`

```up
func Series.dtDay() -> Series
```

Extract day of month (1..31) from a Date or Timestamp Series.

Returns: Int64 Series of days preserving nulls.

### `Series.dtWeekday`

```up
func Series.dtWeekday() -> Series
```

Extract ISO weekday (0=Monday .. 6=Sunday) from a Date or Timestamp Series.

Returns: Int64 Series of weekdays preserving nulls.

### `Series.dtHour`

```up
func Series.dtHour() -> Series
```

Extract local hour (0..23) from a Timestamp or Date Series.

Returns: Int64 Series of hours preserving nulls.

### `Series.dtMinute`

```up
func Series.dtMinute() -> Series
```

Extract local minute (0..59) from a Timestamp or Date Series.

Returns: Int64 Series of minutes preserving nulls.

### `Series.dtSecond`

```up
func Series.dtSecond() -> Series
```

Extract local second (0..59) from a Timestamp or Date Series.

Returns: Int64 Series of seconds preserving nulls.

### `Series.dtTruncate`

```up
func Series.dtTruncate(every: str) -> Series
```

Truncate a Date or Timestamp Series down to the start of a fixed or calendar interval ("1s", "5m", "1h", "1d", "1w", "1mo", "1y").

Parameters:
- `every`: Interval specification string.

Returns: Truncated temporal Series preserving dtype and timezone.

### `Series.dtWithTimezone`

```up
func Series.dtWithTimezone(tzOffsetSec: int) -> Series
```

Re-tag a Timestamp Series with a different display timezone offset in seconds (preserves underlying UTC instant).

Parameters:
- `tzOffsetSec`: New timezone offset in seconds from UTC (e.g. 32400 for +09:00).

Returns: Timestamp Series sharing exact UTC instants with updated tzOffsetSec.

### `Series.dtToUtc`

```up
func Series.dtToUtc() -> Series
```

Convert a Timestamp Series to UTC display offset (0).

Returns: UTC Timestamp Series.

### `Series.dtAddDuration`

```up
func Series.dtAddDuration(deltaUs: int) -> Series
```

Add a fixed duration (in microseconds) to every valid Date, Timestamp, or Duration entry.

Parameters:
- `deltaUs`: Signed duration offset in microseconds.

Returns: Shifted temporal Series.

### `Series.dtDiff`

```up
func Series.dtDiff(other: Series) -> Series
```

Compute elementwise duration difference (this - other) between two temporal Series as a Duration Series.

Parameters:
- `other`: Right-hand Date, Timestamp, or Duration Series.

Returns: Duration Series in microseconds.

### `Series.dtTotalSeconds`

```up
func Series.dtTotalSeconds() -> Series
```

Convert a Duration Series to fractional seconds as a float64 Series.

Returns: Float64 Series of seconds.

### `Series.dtTotalMillis`

```up
func Series.dtTotalMillis() -> Series
```

Convert a Duration Series to fractional milliseconds as a float64 Series.

Returns: Float64 Series of milliseconds.

<a id="series-rolling"></a>
## Series Rolling, EWMA & Null Fills

Parallel O(n) rolling mean/sum/std/min/max/quantile, EWMA, expanding/cumulative ops, and unified fillNull strategies.

### `Series.fillnaFloat`

```up
func Series.fillnaFloat(fill: float) -> Series
```

Replace null entries with a float64 fill value (casts numeric Series to float64).

Parameters:
- `fill`: Replacement float64 value for nulls.

Returns: Series with no nulls.

### `Series.fillnaStr`

```up
func Series.fillnaStr(fill: str) -> Series
```

Replace null entries with a string fill value.

Parameters:
- `fill`: Replacement string value for nulls.

Returns: String Series with no nulls.

### `Series.ffill`

```up
func Series.ffill() -> Series
```

Forward-fill null entries using the last observed non-null value.

Returns: Forward-filled float64 Series (or string Series for text columns).

### `Series.bfill`

```up
func Series.bfill() -> Series
```

Backward-fill null entries using the next observed non-null value.

Returns: Backward-filled float64 Series (or string Series for text columns).

### `Series.interpolate`

```up
func Series.interpolate() -> Series
```

Linearly interpolate missing numeric values between neighboring valid observations.

Returns: Interpolated float64 Series.

### `Series.fillNull`

```up
func Series.fillNull(strategy: str) -> Series
```

Fill null entries using a named strategy ("forward", "backward", "interpolate", "mean", "median", "min", "max", "zero").

Parameters:
- `strategy`: Fill strategy name.

Returns: Filled Series.

### `seriesRollingF64Worker`

```up
func seriesRollingF64Worker(pSrc: Ptr, pDst: Ptr, pValid: Ptr, start: int, end: int, window: int, scale: float) -> int
```

Worker helper computing exact trailing rolling sum or mean over [start, end) for non-null f64 input.

Parameters:
- `pSrc`: Source f64 pointer.
- `pDst`: Destination f64 pointer.
- `pValid`: Destination valid bitmap pointer (List<bool> i64 slots).
- `start`: Inclusive start row (>= window - 1).
- `end`: Exclusive end row.
- `window`: Window width (>= 1).
- `scale`: Multiplier applied to window sum (1.0 for sum, 1.0 / window for mean).

Returns: Number of rows written.

### `Series.shift`

```up
func Series.shift(periods: int) -> Series
```

Shift elements by periods positions, filling vacated slots with nulls.

Parameters:
- `periods`: Positive shifts forward (lags), negative shifts backward (leads).

Returns: Shifted Series.

### `Series.diff`

```up
func Series.diff(periods: int) -> Series
```

Compute discrete first difference x[i] - x[i - periods].

Parameters:
- `periods`: Lag step (typically 1).

Returns: Float64 Series of differences with leading nulls.

### `Series.pctChange`

```up
func Series.pctChange(periods: int) -> Series
```

Compute fractional percentage change (x[i] - x[i - periods]) / x[i - periods].

Parameters:
- `periods`: Lag step (typically 1).

Returns: Float64 Series of fractional changes.

### `Series.cumsum`

```up
func Series.cumsum() -> Series
```

Compute running cumulative sum while skipping nulls.

Returns: Float64 cumulative sum Series.

### `Series.cummax`

```up
func Series.cummax() -> Series
```

Compute cumulative maximum over non-null numeric entries.

Returns: Cumulative maximum float64 Series.

### `Series.cummin`

```up
func Series.cummin() -> Series
```

Compute cumulative minimum over non-null numeric entries.

Returns: Cumulative minimum float64 Series.

### `Series.cumprod`

```up
func Series.cumprod() -> Series
```

Compute cumulative product over non-null numeric entries.

Returns: Cumulative product float64 Series.

### `Series.expandingSum`

```up
func Series.expandingSum() -> Series
```

Compute expanding (prefix) sum over all observations up to each index i.

Returns: Float64 expanding sum Series.

### `Series.expandingMean`

```up
func Series.expandingMean() -> Series
```

Compute expanding (prefix) arithmetic mean over all valid observations up to each index i.

Returns: Float64 expanding mean Series.

### `Series.rollingMean`

```up
func Series.rollingMean(window: int) -> Series
```

Compute trailing rolling arithmetic mean over a fixed window size in O(n) time (parallelized for large vectors).

Parameters:
- `window`: Window width (>= 1).

Returns: Float64 Series of rolling means.

### `Series.rollingSum`

```up
func Series.rollingSum(window: int) -> Series
```

Compute trailing rolling sum over a fixed window size in O(n) time (parallelized for large vectors).

Parameters:
- `window`: Window width (>= 1).

Returns: Float64 Series of window sums.

### `Series.rollingStd`

```up
func Series.rollingStd(window: int) -> Series
```

Compute trailing rolling sample standard deviation over a fixed window size in O(n) time.

Parameters:
- `window`: Window width (>= 2).

Returns: Float64 Series of rolling standard deviations.

### `Series.rollingMin`

```up
func Series.rollingMin(window: int) -> Series
```

Compute rolling window minimum over a trailing window of size window in O(n) time via monotonic deque.

Parameters:
- `window`: Window length (>= 1).

Returns: Rolling minimum float64 Series.

### `Series.rollingMax`

```up
func Series.rollingMax(window: int) -> Series
```

Compute rolling window maximum over a trailing window of size window in O(n) time via monotonic deque.

Parameters:
- `window`: Window length (>= 1).

Returns: Rolling maximum float64 Series.

### `Series.rollingQuantile`

```up
func Series.rollingQuantile(window: int, q: float) -> Series
```

Compute trailing rolling linear-interpolated quantile q in [0, 1] over a fixed window size.

Parameters:
- `window`: Window width (>= 1).
- `q`: Quantile fraction in [0.0, 1.0].

Returns: Float64 Series of rolling quantiles.

### `Series.ewmMean`

```up
func Series.ewmMean(alpha: float) -> Series
```

Compute exponentially weighted moving average (EWMA) with smoothing factor alpha.

Parameters:
- `alpha`: Smoothing weight in (0, 1].

Returns: Float64 EWMA Series.

### `Series.ewmStd`

```up
func Series.ewmStd(alpha: float) -> Series
```

Compute exponentially weighted moving standard deviation with smoothing factor alpha.

Parameters:
- `alpha`: Smoothing weight in (0, 1].

Returns: Exponentially weighted moving standard deviation Series.

<a id="df-core"></a>
## DataFrame Core & DataRow

Columnar DataFrame container, zero-copy DataRow upquery views, single-spawn multi-column gather, joins, and parallel reductions.

### `DataRow`

```up
class DataRow
```

Zero-copy typed row view into a DataFrame for native upquery (`from r in df.rows()`) and closure pipelines.

Fields:
- `df: DataFrame`
- `rowIdx: int`

### `DataRow.init`

```up
func DataRow.init(df: DataFrame, rowIdx: int) -> DataRow
```

Construct a row view bound to a DataFrame and zero-based row index.

Parameters:
- `df`: Parent DataFrame.
- `rowIdx`: Zero-based row index.

### `DataRow.index`

```up
func DataRow.index() -> int
```

Return the zero-based row index inside the parent DataFrame.

Returns: Row index.

### `DataRow.float`

```up
func DataRow.float(colName: str) -> float
```

Read column colName as float64 (NaN when null).

Parameters:
- `colName`: Column name.

Returns: Float64 value.

### `DataRow.f`

```up
func DataRow.f(colName: str) -> float
```

Concise alias for float(colName).

Parameters:
- `colName`: Column name.

Returns: Float64 value.

### `DataRow.int`

```up
func DataRow.int(colName: str) -> int
```

Read column colName as int64 (0 when null).

Parameters:
- `colName`: Column name.

Returns: Int64 value.

### `DataRow.i`

```up
func DataRow.i(colName: str) -> int
```

Concise alias for int(colName).

Parameters:
- `colName`: Column name.

Returns: Int64 value.

### `DataRow.str`

```up
func DataRow.str(colName: str) -> str
```

Read column colName as string ("null" when missing).

Parameters:
- `colName`: Column name.

Returns: String value.

### `DataRow.s`

```up
func DataRow.s(colName: str) -> str
```

Concise alias for str(colName).

Parameters:
- `colName`: Column name.

Returns: String value.

### `DataRow.bool`

```up
func DataRow.bool(colName: str) -> bool
```

Read column colName as bool (false when null).

Parameters:
- `colName`: Column name.

Returns: Boolean value.

### `DataRow.b`

```up
func DataRow.b(colName: str) -> bool
```

Concise alias for bool(colName).

Parameters:
- `colName`: Column name.

Returns: Boolean value.

### `DataRow.isNull`

```up
func DataRow.isNull(colName: str) -> bool
```

Check whether column colName is null at this row.

Parameters:
- `colName`: Column name.

Returns: True if null.

### `DataRow.has`

```up
func DataRow.has(colName: str) -> bool
```

Check whether the parent DataFrame contains column colName.

Parameters:
- `colName`: Column name.

Returns: True if present.

### `DataRow.columns`

```up
func DataRow.columns() -> List<str>
```

Return ordered column names of the parent DataFrame.

Returns: List of column names.

### `DataRow.toMap`

```up
func DataRow.toMap() -> Map<str,
```

Materialize this row as a string-valued column map.

Returns: Map from column name to stringified cell value.

### `DataRow.toStr`

```up
func DataRow.toStr() -> str
```

Format this row as a concise human-readable debug string.

Returns: Row summary string.

### `dfSliceCol`

```up
func dfSliceCol(col: Series, start: int, end: int) -> Series
```

Slice a single Series over [start, end) without colliding with built-in slice syntax.

Parameters:
- `col`: Input Series.
- `start`: Inclusive start row.
- `end`: Exclusive end row.

Returns: Sliced Series.

### `dfGatherMultiWorker`

```up
func dfGatherMultiWorker(pDesc: Ptr, nc: int, pIdx: Ptr, start: int, end: int) -> int
```

Worker helper gathering multiple dense columns over [start, end) in a single thread launch.

Parameters:
- `pDesc`: Column descriptor table (nc * 24 bytes: [kind:i64, pSrc:Ptr, pDst:Ptr], kind 0=8B, 1=u8, 2=i32).
- `nc`: Number of columns.
- `pIdx`: Row index array pointer (i64).
- `start`: Inclusive start output row.
- `end`: Exclusive end output row.

Returns: Number of rows gathered.

### `dfChunkSumPtr`

```up
func dfChunkSumPtr(pv: Ptr, start: int, end: int) -> float
```

Worker helper computing a partial float sum over [start, end) of a packed f64 buffer.

Parameters:
- `pv`: Raw pointer to packed float64 column values (nulls encoded as 0.0).
- `start`: Inclusive start row index.
- `end`: Exclusive end row index.

Returns: Partial sum over the slice.

### `DataFrame`

```up
class DataFrame
```

Columnar tabular DataFrame built from aligned typed Series columns.

Fields:
- `cols: List<Series>`
- `colMap: Map<str, int>`

### `DataFrame.init`

```up
func DataFrame.init(cols: List<Series>) -> DataFrame
```

Initialize a DataFrame from a list of equal-length Series.

Parameters:
- `cols`: Ordered list of Series columns.

### `DataFrame.nrows`

```up
func DataFrame.nrows() -> int
```

Return the number of rows in the DataFrame.

Returns: Row count (0 for an empty DataFrame).

### `DataFrame.ncols`

```up
func DataFrame.ncols() -> int
```

Return the number of columns in the DataFrame.

Returns: Column count.

### `DataFrame.isEmpty`

```up
func DataFrame.isEmpty() -> bool
```

Return true when the DataFrame has zero rows or zero columns.

Returns: True if empty.

### `DataFrame.shape`

```up
func DataFrame.shape() -> List<int>
```

Return the `[nrows, ncols]` shape tuple as a 2-element List<int>.

Returns: Two-element list `[nrows, ncols]`.

### `DataFrame.columns`

```up
func DataFrame.columns() -> List<str>
```

Return ordered column names.

Returns: List of column names.

### `DataFrame.dtypes`

```up
func DataFrame.dtypes() -> List<str>
```

Return ordered human-readable column dtype labels.

Returns: List of dtype strings.

### `DataFrame.hasCol`

```up
func DataFrame.hasCol(name: str) -> bool
```

Check whether a column with the given name exists.

Parameters:
- `name`: Column name to test.

Returns: True if present.

### `DataFrame.colIndex`

```up
func DataFrame.colIndex(name: str) -> int
```

Resolve the zero-based column index for name, or -1 if missing.

Parameters:
- `name`: Column name.

Returns: Column index or -1.

### `DataFrame.col`

```up
func DataFrame.col(name: str) -> Series
```

Retrieve a column Series by name.

Parameters:
- `name`: Column name.

Returns: Matching Series.

### `DataFrame.info`

```up
func DataFrame.info() -> str
```

Produce a compact schema summary string listing dimensions, columns, types, and null counts.

Returns: Multi-line schema description.

### `DataFrame.select`

```up
func DataFrame.select(names: List<str>) -> DataFrame
```

Project a subset of columns in the requested order.

Parameters:
- `names`: Ordered list of column names to retain.

Returns: Projected DataFrame.

### `DataFrame.dropCols`

```up
func DataFrame.dropCols(names: List<str>) -> DataFrame
```

Drop one or more columns by name.

Parameters:
- `names`: Column names to exclude.

Returns: DataFrame without the specified columns.

### `DataFrame.exclude`

```up
func DataFrame.exclude(names: List<str>) -> DataFrame
```

Concise alias for dropCols(names) excluding the specified columns.

Parameters:
- `names`: Column names to exclude.

Returns: DataFrame excluding the specified columns.

### `DataFrame.rename`

```up
func DataFrame.rename(oldName: str, newName: str) -> DataFrame
```

Rename a single column while keeping column order intact.

Parameters:
- `oldName`: Existing column name.
- `newName`: Replacement column name.

Returns: DataFrame with renamed column.

### `DataFrame.renameCols`

```up
func DataFrame.renameCols(mapping: Map<str, str>) -> DataFrame
```

Rename multiple columns simultaneously via a mapping (Pandas `df.rename(columns={...})`).

Parameters:
- `mapping`: Map from old column names to new column names.

Returns: DataFrame with renamed columns.

### `DataFrame.withCol`

```up
func DataFrame.withCol(s: Series) -> DataFrame
```

Add a new column or replace an existing column with the same name.

Parameters:
- `s`: Series column to attach.

Returns: New DataFrame containing s.

### `DataFrame.withCols`

```up
func DataFrame.withCols(seriesList: List<Series>) -> DataFrame
```

Attach or replace multiple Series columns in a single fluent step.

Parameters:
- `seriesList`: Ordered list of Series to add or replace.

Returns: Updated DataFrame.

### `DataFrame.takePtrDenseMulti`

```up
func DataFrame.takePtrDenseMulti(pIdx: Ptr, n: int) -> DataFrame
```

Single-spawn multi-column parallel gather helper for dense non-null DataFrames.

Parameters:
- `pIdx`: Raw pointer to n int64 row indices.
- `n`: Number of rows to gather.

Returns: Gathered dense DataFrame.

### `DataFrame.takePtr`

```up
func DataFrame.takePtr(pIdx: Ptr, n: int, allNonNeg: bool) -> DataFrame
```

Gather rows using a raw int64 row index pointer (uses single-spawn multi-column parallel gather for dense tables).

Parameters:
- `pIdx`: Raw pointer to n int64 row indices.
- `n`: Number of rows to gather.
- `allNonNeg`: True when caller guarantees every index in pIdx is in [0, nrows).

Returns: Gathered DataFrame.

### `DataFrame.take`

```up
func DataFrame.take(indices: List<int>) -> DataFrame
```

Gather rows by integer index list (negative indices yield null rows).

Parameters:
- `indices`: Row index permutation or selection.

Returns: Gathered DataFrame.

### `DataFrame.slice`

```up
func DataFrame.slice(start: int, end: int) -> DataFrame
```

Slice rows over [start, end).

Parameters:
- `start`: Inclusive start row.
- `end`: Exclusive end row.

Returns: Sliced DataFrame.

### `DataFrame.head`

```up
func DataFrame.head(k: int) -> DataFrame
```

Return the first k rows.

Parameters:
- `k`: Maximum rows to keep.

Returns: Leading rows DataFrame.

### `DataFrame.tail`

```up
func DataFrame.tail(k: int) -> DataFrame
```

Return the last k rows.

Parameters:
- `k`: Maximum rows to keep.

Returns: Trailing rows DataFrame.

### `DataFrame.limit`

```up
func DataFrame.limit(k: int) -> DataFrame
```

SQL/Polars-style alias for head(k).

Parameters:
- `k`: Maximum rows to return.

Returns: Leading rows DataFrame.

### `DataFrame.skip`

```up
func DataFrame.skip(k: int) -> DataFrame
```

Skip the leading k rows and return the remainder.

Parameters:
- `k`: Number of rows to skip.

Returns: Remaining rows DataFrame.

### `DataFrame.row`

```up
func DataFrame.row(i: int) -> DataRow
```

Return a zero-copy typed DataRow view at row index i (supports negative indexing such as -1).

Parameters:
- `i`: Row index (negative indices count from the end).

Returns: DataRow handle.

### `DataFrame.rows`

```up
func DataFrame.rows() -> List<DataRow>
```

Return all rows as zero-copy DataRow views for direct native upquery (`from r in df.rows() ...`).

Returns: List of DataRow views.

### `DataFrame.takeRows`

```up
func DataFrame.takeRows(picked: List<DataRow>) -> DataFrame
```

Materialize a DataFrame from a filtered/reordered list of DataRow views (typically produced by upquery).

Parameters:
- `picked`: List of DataRow handles referencing rows of this DataFrame.

Returns: New DataFrame containing the picked rows in order.

### `DataFrame.queryRows`

```up
func DataFrame.queryRows(fn: (List<DataRow>) -> List<DataRow>) -> DataFrame
```

Run an inline native upquery closure inside a fluent DataFrame chain.

Parameters:
- `fn`: Closure mapping List<DataRow> to List<DataRow>.

Returns: Filtered/reordered DataFrame ready for continued chaining.

### `DataFrame.toRecords`

```up
func DataFrame.toRecords() -> List<Map<str,
```

Export all rows as a list of column-name-to-string record maps.

Returns: List of row maps.

### `DataFrame.filter`

```up
func DataFrame.filter(pred: (DataRow) -> bool) -> DataFrame
```

Filter rows using a user-supplied row predicate closure (`df.filter(r => r.f("revenue") > 100.0)`).

Parameters:
- `pred`: Predicate closure taking DataRow and returning bool.

Returns: Filtered DataFrame.

### `DataFrame.keep`

```up
func DataFrame.keep(pred: (DataRow) -> bool) -> DataFrame
```

Concise alias for filter(pred) keeping rows matching the predicate closure.

Parameters:
- `pred`: Predicate closure taking DataRow and returning bool.

Returns: Filtered DataFrame.

### `DataFrame.pipe`

```up
func DataFrame.pipe(fn: (DataFrame) -> DataFrame) -> DataFrame
```

Pass this DataFrame into a reusable transformation closure (Pandas `df.pipe(fn)`).

Parameters:
- `fn`: Transformation closure taking DataFrame and returning DataFrame.

Returns: Transformed DataFrame.

### `DataFrame.tap`

```up
func DataFrame.tap(fn: (DataFrame) -> nil) -> DataFrame
```

Inspect or log this DataFrame mid-chain without breaking the fluent pipeline.

Parameters:
- `fn`: Side-effect closure receiving this DataFrame.

Returns: Unmodified this DataFrame.

### `DataFrame.groupBy`

```up
func DataFrame.groupBy(keyCol: str) -> GroupBy
```

Partition this DataFrame into groups by keyCol for fluent GroupBy chaining.

Parameters:
- `keyCol`: Grouping key column name.

Returns: GroupBy handle.

### `DataFrame.groupByMulti`

```up
func DataFrame.groupByMulti(keyCols: List<str>) -> GroupBy
```

Partition this DataFrame into groups by multiple key columns for fluent GroupBy chaining.

Parameters:
- `keyCols`: Ordered list of grouping key columns.

Returns: GroupBy handle.

### `DataFrame.join`

```up
func DataFrame.join(right: DataFrame, keyCol: str, how: str) -> DataFrame
```

Join this DataFrame with right on a shared key column name.

Parameters:
- `right`: Right-hand DataFrame.
- `keyCol`: Shared join key column name.
- `how`: Join mode ("inner", "left", "right", "outer", "full", "semi", "anti", "cross").

Returns: Joined DataFrame.

### `DataFrame.joinOn`

```up
func DataFrame.joinOn(right: DataFrame, leftKey: str, rightKey: str, how: str) -> DataFrame
```

Join this DataFrame with right using distinct left and right key column names.

Parameters:
- `right`: Right-hand DataFrame.
- `leftKey`: Join key column in this DataFrame.
- `rightKey`: Join key column in right DataFrame.
- `how`: Join mode ("inner", "left", "right", "outer", "full", "semi", "anti", "cross").

Returns: Joined DataFrame.

### `DataFrame.joinMulti`

```up
func DataFrame.joinMulti(right: DataFrame, onCols: List<str>, how: str) -> DataFrame
```

Perform a multi-key relational hash join on shared key column names.

Parameters:
- `right`: Right-hand DataFrame.
- `onCols`: Shared join key column names.
- `how`: Join mode ("inner", "left", "right", "outer", "full", "semi", "anti", "cross").

Returns: Joined DataFrame.

### `DataFrame.joinOnMulti`

```up
func DataFrame.joinOnMulti(right: DataFrame, leftKeys: List<str>, rightKeys: List<str>, how: str) -> DataFrame
```

Perform a multi-key relational hash join with distinct left and right key column lists.

Parameters:
- `right`: Right-hand DataFrame.
- `leftKeys`: Left join key column names.
- `rightKeys`: Right join key column names.
- `how`: Join mode ("inner", "left", "right", "outer", "full", "semi", "anti", "cross").

Returns: Joined DataFrame.

### `DataFrame.merge`

```up
func DataFrame.merge(right: DataFrame, leftKey: str, rightKey: str, how: str) -> DataFrame
```

Pandas-style alias for joinOn(right, leftKey, rightKey, how).

Parameters:
- `right`: Right-hand DataFrame.
- `leftKey`: Left join key column.
- `rightKey`: Right join key column.
- `how`: Join mode.

Returns: Joined DataFrame.

### `DataFrame.joinAsof`

```up
func DataFrame.joinAsof(right: DataFrame, keyCol: str, direction: str) -> DataFrame
```

Ordered as-of join against right on numeric or temporal keyCol.

Parameters:
- `right`: Right-hand DataFrame.
- `keyCol`: Shared numeric/temporal ordering key column.
- `direction`: Match direction ("backward", "forward", or "nearest").

Returns: Enriched left-aligned DataFrame.

### `DataFrame.joinAsofTolerance`

```up
func DataFrame.joinAsofTolerance(right: DataFrame, keyCol: str, direction: str, tolerance: float) -> DataFrame
```

Ordered as-of join with an explicit maximum distance tolerance.

Parameters:
- `right`: Right-hand DataFrame.
- `keyCol`: Shared numeric/temporal ordering key column.
- `direction`: Match direction ("backward", "forward", or "nearest").
- `tolerance`: Maximum allowed absolute key difference (<= 0 disables tolerance).

Returns: Enriched left-aligned DataFrame.

### `DataFrame.joinAsofBy`

```up
func DataFrame.joinAsofBy(right: DataFrame, keyCol: str, byCols: List<str>, direction: str, tolerance: float) -> DataFrame
```

Ordered as-of join partitioned by exact equality on one or more `by` group keys with tolerance.

Parameters:
- `right`: Right-hand DataFrame.
- `keyCol`: Shared numeric/temporal ordering key column.
- `byCols`: Exact-match grouping key columns.
- `direction`: Match direction ("backward", "forward", or "nearest").
- `tolerance`: Maximum allowed absolute key difference (<= 0 disables tolerance).

Returns: Enriched left-aligned DataFrame.

### `DataFrame.concat`

```up
func DataFrame.concat(other: DataFrame) -> DataFrame
```

Vertically concatenate rows of other onto this DataFrame.

Parameters:
- `other`: DataFrame with matching schema.

Returns: Combined DataFrame.

### `DataFrame.concatCols`

```up
func DataFrame.concatCols(other: DataFrame) -> DataFrame
```

Horizontally concatenate columns of other onto this DataFrame.

Parameters:
- `other`: DataFrame with matching row count.

Returns: Wide combined DataFrame.

### `DataFrame.lazy`

```up
func DataFrame.lazy() -> LazyFrame
```

Wrap this DataFrame in a deferred LazyFrame for predicate and projection pushdown.

Returns: LazyFrame handle.

### `DataFrame.repartition`

```up
func DataFrame.repartition(npartitions: int) -> PartitionedFrame
```

Split this DataFrame into a Dask-style parallel PartitionedFrame.

Parameters:
- `npartitions`: Desired partition count (>= 1).

Returns: PartitionedFrame handle.

### `DataFrame.toPartitioned`

```up
func DataFrame.toPartitioned(npartitions: int) -> PartitionedFrame
```

Alias for repartition(npartitions) converting to a PartitionedFrame.

Parameters:
- `npartitions`: Desired partition count (>= 1).

Returns: PartitionedFrame handle.

### `DataFrame.describe`

```up
func DataFrame.describe() -> DataFrame
```

Compute descriptive statistics across all numeric columns as a summary DataFrame.

Returns: Summary DataFrame with rows for count, mean, std, min, 25%, 50%, 75%, max.

### `DataFrame.corrMatrix`

```up
func DataFrame.corrMatrix() -> DataFrame
```

Compute the pairwise Pearson correlation matrix across all numeric columns.

Returns: Square correlation DataFrame with a leading "column" label column.

### `DataFrame.sumPar`

```up
func DataFrame.sumPar(colName: str, workers: int) -> float
```

Compute the sum of a numeric column in parallel across worker threads using upflow.

Parameters:
- `colName`: Target numeric column name.
- `workers`: Number of parallel worker tasks (>= 1).

Returns: Total column sum.

### `dfFromRows`

```up
func dfFromRows(rows: List<DataRow>) -> DataFrame
```

Construct a DataFrame from a `List<DataRow>` produced by native `upquery` (`from r in df.rows() where ... select r`).

Parameters:
- `rows`: Ordered list of DataRow views.

Returns: Materialized DataFrame preserving column dtypes, temporal metadata, and null masks.

### `dfFromRecords`

```up
func dfFromRecords(records: List<Map<str, str>>) -> DataFrame
```

Construct a typed DataFrame from a list of string-valued record maps.

Parameters:
- `records`: Ordered list of column-to-value maps.

Returns: Constructed DataFrame with automatic column type inference.

### `dfEmpty`

```up
func dfEmpty() -> DataFrame
```

Construct an empty DataFrame with zero columns.

Returns: Empty DataFrame.

### `dfFromSeries`

```up
func dfFromSeries(cols: List<Series>) -> DataFrame
```

Construct a DataFrame from a list of Series columns.

Parameters:
- `cols`: Ordered list of equal-length Series.

Returns: Constructed DataFrame.

<a id="df-sort-filter"></a>
## DataFrame Filter, Sort & Null Cleaning

Parallel numeric/string filtering, bucket+radix multi-key sorting, sampling, deduplication, and fillNull/dropNulls.

### `dfFilterFloatCountWorker`

```up
func dfFilterFloatCountWorker(pf: Ptr, start: int, end: int, op: int, threshold: float) -> int
```

Worker helper counting rows matching a float comparison over [start, end).

Parameters:
- `pf`: Source float64 pointer.
- `start`: Inclusive start row.
- `end`: Exclusive end row.
- `op`: Comparison mode: 1 for >, 2 for >=, 3 for <.
- `threshold`: Threshold value.

Returns: Number of matching rows in [start, end).

### `dfFilterFloatScatterWorker`

```up
func dfFilterFloatScatterWorker(pf: Ptr, pOut: Ptr, outOff: int, start: int, end: int, op: int, threshold: float) -> int
```

Worker helper scattering matching row indices for a float comparison over [start, end).

Parameters:
- `pf`: Source float64 pointer.
- `pOut`: Destination int64 row index pointer.
- `outOff`: Starting write offset in pOut (element index).
- `start`: Inclusive start row.
- `end`: Exclusive end row.
- `op`: Comparison mode: 1 for >, 2 for >=, 3 for <.
- `threshold`: Threshold value.

Returns: Number of indices written.

### `dfSortBucketFloatWorker`

```up
func dfSortBucketFloatWorker(pPerm: Ptr, pFvals: Ptr, start: int, end: int, ascending: bool) -> int
```

Worker helper radix-sorting a single bucket of row indices by a float64 secondary key.

Parameters:
- `pPerm`: Row index array pointer (sorted in place over [start, end)).
- `pFvals`: Source float64 column pointer.
- `start`: Inclusive bucket start offset.
- `end`: Exclusive bucket end offset.
- `ascending`: Sort ascending when true, descending when false.

Returns: Number of rows sorted.

### `dfSortBucketIntWorker`

```up
func dfSortBucketIntWorker(pPerm: Ptr, pIvals: Ptr, start: int, end: int, ascending: bool) -> int
```

Worker helper radix-sorting a single bucket of row indices by an int64 secondary key.

Parameters:
- `pPerm`: Row index array pointer (sorted in place over [start, end)).
- `pIvals`: Source int64 column pointer.
- `start`: Inclusive bucket start offset.
- `end`: Exclusive bucket end offset.
- `ascending`: Sort ascending when true, descending when false.

Returns: Number of rows sorted.

### `dfCountRanksWorker`

```up
func dfCountRanksWorker(pCodes: Ptr, codeWidth: int, pRank: Ptr, pOutCnt: Ptr, start: int, end: int) -> int
```

Worker helper counting dictionary ranks over [start, end) for parallel bucket partitioning.

Parameters:
- `pCodes`: Source dictionary codes pointer.
- `codeWidth`: Byte width of codes (1 or 4).
- `pRank`: Rank lookup pointer (code -> sorted rank).
- `pOutCnt`: Destination per-thread rank count pointer (u * 8 bytes).
- `start`: Inclusive start row.
- `end`: Exclusive end row.

Returns: Rows counted.

### `dfScatterRanksWorker`

```up
func dfScatterRanksWorker(pCodes: Ptr, codeWidth: int, pRank: Ptr, pCurOff: Ptr, pPerm: Ptr, start: int, end: int) -> int
```

Worker helper scattering row indices into rank buckets over [start, end).

Parameters:
- `pCodes`: Source dictionary codes pointer.
- `codeWidth`: Byte width of codes (1 or 4).
- `pRank`: Rank lookup pointer (code -> sorted rank).
- `pCurOff`: Mutable per-thread write cursor array (u * 8 bytes).
- `pPerm`: Destination row permutation array pointer.
- `start`: Inclusive start row.
- `end`: Exclusive end row.

Returns: Rows scattered.

### `dfSortByMultiDictFast`

```up
func dfSortByMultiDictFast(df: DataFrame, k0: Series, k1: Series, asc0: bool, asc1: bool) -> DataFrame
```

Parallel bucket + radix 2-key sort fast path for dictionary primary key and dense numeric secondary key.

Parameters:
- `df`: Input DataFrame.
- `k0`: Dictionary-encoded primary key Series.
- `k1`: Dense numeric secondary key Series.
- `asc0`: Primary sort direction.
- `asc1`: Secondary sort direction.

Returns: Sorted DataFrame.

### `DataFrame.filterMask`

```up
func DataFrame.filterMask(mask: List<bool>) -> DataFrame
```

Keep only rows where mask[i] is true.

Parameters:
- `mask`: Boolean row filter mask.

Returns: Filtered DataFrame.

### `DataFrame.filterFloatOp`

```up
func DataFrame.filterFloatOp(colName: str, op: int, threshold: float) -> DataFrame
```

Internal helper executing parallel float comparisons (1: >, 2: >=, 3: <).

Parameters:
- `colName`: Target numeric column name.
- `op`: Comparison mode (1: >, 2: >=, 3: <).
- `threshold`: Bound value.

Returns: Filtered DataFrame.

### `DataFrame.filterGt`

```up
func DataFrame.filterGt(colName: str, threshold: float) -> DataFrame
```

Filter rows where numeric column colName > threshold.

Parameters:
- `colName`: Target numeric column name.
- `threshold`: Strict lower bound.

Returns: Filtered DataFrame.

### `DataFrame.filterGe`

```up
func DataFrame.filterGe(colName: str, threshold: float) -> DataFrame
```

Filter rows where numeric column colName >= threshold.

Parameters:
- `colName`: Target numeric column name.
- `threshold`: Inclusive lower bound.

Returns: Filtered DataFrame.

### `DataFrame.filterLt`

```up
func DataFrame.filterLt(colName: str, threshold: float) -> DataFrame
```

Filter rows where numeric column colName < threshold.

Parameters:
- `colName`: Target numeric column name.
- `threshold`: Strict upper bound.

Returns: Filtered DataFrame.

### `DataFrame.filterLe`

```up
func DataFrame.filterLe(colName: str, threshold: float) -> DataFrame
```

Filter rows where numeric column colName <= threshold.

Parameters:
- `colName`: Target numeric column name.
- `threshold`: Inclusive upper bound.

Returns: Filtered DataFrame.

### `DataFrame.filterEq`

```up
func DataFrame.filterEq(colName: str, value: float) -> DataFrame
```

Filter rows where numeric column colName == value.

Parameters:
- `colName`: Target numeric column name.
- `value`: Target numeric value.

Returns: Filtered DataFrame.

### `DataFrame.filterNe`

```up
func DataFrame.filterNe(colName: str, value: float) -> DataFrame
```

Filter rows where numeric column colName != value (and non-null).

Parameters:
- `colName`: Target numeric column name.
- `value`: Excluded numeric value.

Returns: Filtered DataFrame.

### `DataFrame.filterEqStr`

```up
func DataFrame.filterEqStr(colName: str, value: str) -> DataFrame
```

Filter rows where column colName equals a given string value.

Parameters:
- `colName`: Target column name.
- `value`: Exact string value to match.

Returns: Filtered DataFrame.

### `DataFrame.filterNeStr`

```up
func DataFrame.filterNeStr(colName: str, value: str) -> DataFrame
```

Filter rows where column colName does not equal a given string value.

Parameters:
- `colName`: Target column name.
- `value`: Excluded string value.

Returns: Filtered DataFrame.

### `DataFrame.filterBetween`

```up
func DataFrame.filterBetween(colName: str, lo: float, hi: float) -> DataFrame
```

Filter rows where numeric column colName lies in the inclusive range [lo, hi].

Parameters:
- `colName`: Target numeric column name.
- `lo`: Inclusive lower bound.
- `hi`: Inclusive upper bound.

Returns: Filtered DataFrame.

### `DataFrame.filterIsIn`

```up
func DataFrame.filterIsIn(colName: str, values: List<str>) -> DataFrame
```

Filter rows where column colName matches any string in values.

Parameters:
- `colName`: Target column name.
- `values`: Allowed string values.

Returns: Filtered DataFrame.

### `DataFrame.filterNull`

```up
func DataFrame.filterNull(colName: str) -> DataFrame
```

Filter rows where column colName is null.

Parameters:
- `colName`: Target column name.

Returns: Filtered DataFrame containing rows with null in colName.

### `DataFrame.filterNotNull`

```up
func DataFrame.filterNotNull(colName: str) -> DataFrame
```

Filter rows where column colName is not null.

Parameters:
- `colName`: Target column name.

Returns: Filtered DataFrame containing rows with valid values in colName.

### `DataFrame.filterContains`

```up
func DataFrame.filterContains(colName: str, needle: str) -> DataFrame
```

Filter rows where string column colName contains substring needle.

Parameters:
- `colName`: Target string column name.
- `needle`: Substring to match.

Returns: Filtered DataFrame.

### `DataFrame.filterStartsWith`

```up
func DataFrame.filterStartsWith(colName: str, prefix: str) -> DataFrame
```

Filter rows where string column colName starts with prefix.

Parameters:
- `colName`: Target string column name.
- `prefix`: Required prefix.

Returns: Filtered DataFrame.

### `DataFrame.filterEndsWith`

```up
func DataFrame.filterEndsWith(colName: str, suffix: str) -> DataFrame
```

Filter rows where string column colName ends with suffix.

Parameters:
- `colName`: Target string column name.
- `suffix`: Required suffix.

Returns: Filtered DataFrame.

### `DataFrame.query`

```up
func DataFrame.query(expr: str) -> DataFrame
```

Filter rows using a declarative Pandas-style boolean expression string.

Parameters:
- `expr`: Boolean query expression.

Returns: Filtered DataFrame.

### `DataFrame.assignExpr`

```up
func DataFrame.assignExpr(colName: str, expr: str) -> DataFrame
```

Evaluate a vectorized column expression and attach or replace colName.

Parameters:
- `colName`: Destination column name.
- `expr`: Expression string.

Returns: Updated DataFrame.

### `DataFrame.eval`

```up
func DataFrame.eval(script: str) -> DataFrame
```

Evaluate one or more semicolon- or newline-separated assignments (`a = ...; b = ...`).

Parameters:
- `script`: Multi-assignment script.

Returns: Updated DataFrame with computed columns attached.

### `DataFrame.assignFloat`

```up
func DataFrame.assignFloat(colName: str, fn: (DataRow) -> float) -> DataFrame
```

Compute and attach a float64 column from a row closure.

Parameters:
- `colName`: Destination column name.
- `fn`: Row closure returning float64.

Returns: New DataFrame with colName attached.

### `DataFrame.assignInt`

```up
func DataFrame.assignInt(colName: str, fn: (DataRow) -> int) -> DataFrame
```

Compute and attach an int64 column from a row closure.

Parameters:
- `colName`: Destination column name.
- `fn`: Row closure returning int64.

Returns: New DataFrame with colName attached.

### `DataFrame.assignStr`

```up
func DataFrame.assignStr(colName: str, fn: (DataRow) -> str) -> DataFrame
```

Compute and attach a string column from a row closure.

Parameters:
- `colName`: Destination column name.
- `fn`: Row closure returning str.

Returns: New DataFrame with colName attached.

### `DataFrame.assignBool`

```up
func DataFrame.assignBool(colName: str, fn: (DataRow) -> bool) -> DataFrame
```

Compute and attach a boolean column from a row closure.

Parameters:
- `colName`: Destination column name.
- `fn`: Row closure returning bool.

Returns: New DataFrame with colName attached.

### `DataFrame.mapColFloat`

```up
func DataFrame.mapColFloat(colName: str, outName: str, fn: (float) -> float) -> DataFrame
```

Transform a numeric column elementwise with a closure and attach it as outName.

Parameters:
- `colName`: Source numeric column name.
- `outName`: Destination column name.
- `fn`: Float transformation closure.

Returns: Updated DataFrame.

### `DataFrame.mapColStr`

```up
func DataFrame.mapColStr(colName: str, outName: str, fn: (str) -> str) -> DataFrame
```

Transform a string column elementwise with a closure and attach it as outName.

Parameters:
- `colName`: Source string column name.
- `outName`: Destination column name.
- `fn`: String transformation closure.

Returns: Updated DataFrame.

### `DataFrame.castFloat`

```up
func DataFrame.castFloat(colName: str) -> DataFrame
```

Cast column colName to float64 in-place within the returned DataFrame.

Parameters:
- `colName`: Target column name.

Returns: Updated DataFrame.

### `DataFrame.castInt`

```up
func DataFrame.castInt(colName: str) -> DataFrame
```

Cast column colName to int64 in-place within the returned DataFrame.

Parameters:
- `colName`: Target column name.

Returns: Updated DataFrame.

### `DataFrame.castStr`

```up
func DataFrame.castStr(colName: str) -> DataFrame
```

Cast column colName to string in-place within the returned DataFrame.

Parameters:
- `colName`: Target column name.

Returns: Updated DataFrame.

### `DataFrame.sortBy`

```up
func DataFrame.sortBy(colName: str, ascending: bool) -> DataFrame
```

Sort all rows by a single column (nulls always placed last).

Parameters:
- `colName`: Column name to sort by.
- `ascending`: Sort ascending when true, descending when false.

Returns: Sorted DataFrame.

### `DataFrame.sortAsc`

```up
func DataFrame.sortAsc(colName: str) -> DataFrame
```

Sort rows ascending by colName.

Parameters:
- `colName`: Target column name.

Returns: Sorted DataFrame.

### `DataFrame.sortDesc`

```up
func DataFrame.sortDesc(colName: str) -> DataFrame
```

Sort rows descending by colName.

Parameters:
- `colName`: Target column name.

Returns: Sorted DataFrame.

### `DataFrame.sortByMulti`

```up
func DataFrame.sortByMulti(colNames: List<str>, ascendingList: List<bool>) -> DataFrame
```

Sort rows by multiple columns in priority order (parallel bucket + radix sort for dictionary/numeric keys).

Parameters:
- `colNames`: Ordered list of sort key column names.
- `ascendingList`: Per-column ascending flags (defaults to ascending when shorter than colNames).

Returns: Multi-key sorted DataFrame.

### `DataFrame.nlargest`

```up
func DataFrame.nlargest(k: int, colName: str) -> DataFrame
```

Return the top k rows ordered descending by a numeric column.

Parameters:
- `k`: Number of rows to keep.
- `colName`: Target column name.

Returns: Top-k DataFrame.

### `DataFrame.nsmallest`

```up
func DataFrame.nsmallest(k: int, colName: str) -> DataFrame
```

Return the bottom k rows ordered ascending by a numeric column.

Parameters:
- `k`: Number of rows to keep.
- `colName`: Target column name.

Returns: Bottom-k DataFrame.

### `DataFrame.sample`

```up
func DataFrame.sample(k: int, seed: int) -> DataFrame
```

Deterministically draw up to k rows without replacement using a seeded linear congruential generator.

Parameters:
- `k`: Number of rows to sample.
- `seed`: Deterministic RNG seed.

Returns: Sampled DataFrame.

### `DataFrame.sampleFrac`

```up
func DataFrame.sampleFrac(frac: float, seed: int) -> DataFrame
```

Sample a fraction frac in [0, 1] of rows deterministically using seed.

Parameters:
- `frac`: Sampling fraction in [0.0, 1.0].
- `seed`: Deterministic PRNG seed.

Returns: Sampled DataFrame.

### `DataFrame.fillnaFloat`

```up
func DataFrame.fillnaFloat(colName: str, val: float) -> DataFrame
```

Fill nulls in a single numeric column with a constant float value.

Parameters:
- `colName`: Target column name.
- `val`: Replacement numeric value.

Returns: Updated DataFrame.

### `DataFrame.fillnaStr`

```up
func DataFrame.fillnaStr(colName: str, val: str) -> DataFrame
```

Fill nulls in string column colName with val.

Parameters:
- `colName`: Target column name.
- `val`: Replacement string.

Returns: Updated DataFrame.

### `DataFrame.fillnaAllFloat`

```up
func DataFrame.fillnaAllFloat(val: float) -> DataFrame
```

Fill nulls across every numeric (float/int) column with val.

Parameters:
- `val`: Replacement numeric value.

Returns: Updated DataFrame.

### `DataFrame.fillNull`

```up
func DataFrame.fillNull(colName: str, strategy: str) -> DataFrame
```

Fill nulls in colName using a named strategy ("forward", "backward", "interpolate", "mean", "median", "min", "max", "zero").

Parameters:
- `colName`: Target column name.
- `strategy`: Fill strategy name.

Returns: Updated DataFrame.

### `DataFrame.ffill`

```up
func DataFrame.ffill(colName: str) -> DataFrame
```

Forward-fill nulls in a single column.

Parameters:
- `colName`: Target column name.

Returns: Updated DataFrame.

### `DataFrame.bfill`

```up
func DataFrame.bfill(colName: str) -> DataFrame
```

Backward-fill nulls in a single column.

Parameters:
- `colName`: Target column name.

Returns: Updated DataFrame.

### `DataFrame.interpolate`

```up
func DataFrame.interpolate(colName: str) -> DataFrame
```

Linearly interpolate missing numeric values in a single column.

Parameters:
- `colName`: Target column name.

Returns: Updated DataFrame.

### `DataFrame.dropna`

```up
func DataFrame.dropna() -> DataFrame
```

Drop any row containing at least one null value across all columns.

Returns: DataFrame with complete rows only.

### `DataFrame.dropnaCols`

```up
func DataFrame.dropnaCols(subset: List<str>) -> DataFrame
```

Drop rows where any column in subset is null (Pandas `df.dropna(subset=[...])`).

Parameters:
- `subset`: Column names to inspect for nulls (empty means all columns).

Returns: Cleaned DataFrame.

### `DataFrame.dropNulls`

```up
func DataFrame.dropNulls(subset: List<str>) -> DataFrame
```

Polars-style alias for dropnaCols(subset) dropping rows with nulls in subset (all columns when subset is empty).

Parameters:
- `subset`: Key columns to check for nulls (empty checks all columns).

Returns: Cleaned DataFrame.

### `DataFrame.clipCol`

```up
func DataFrame.clipCol(colName: str, lo: float, hi: float) -> DataFrame
```

Clip values in numeric column colName to [lo, hi].

Parameters:
- `colName`: Target numeric column name.
- `lo`: Inclusive lower bound.
- `hi`: Inclusive upper bound.

Returns: Updated DataFrame.

### `DataFrame.unique`

```up
func DataFrame.unique(colName: str) -> List<str>
```

Return distinct non-null string representations from column colName.

Parameters:
- `colName`: Target column name.

Returns: Ordered unique values list.

### `DataFrame.nunique`

```up
func DataFrame.nunique(colName: str) -> int
```

Return count of distinct non-null values in column colName.

Parameters:
- `colName`: Target column name.

Returns: Distinct value count.

### `DataFrame.nullCounts`

```up
func DataFrame.nullCounts() -> DataFrame
```

Return a two-column DataFrame (`column`, `nulls`) summarizing missing values per column.

Returns: Null-count summary DataFrame.

### `DataFrame.valueCounts`

```up
func DataFrame.valueCounts(colName: str) -> DataFrame
```

Compute a frequency table DataFrame (value, count, proportion) for a single column.

Parameters:
- `colName`: Target column name.

Returns: Frequency summary DataFrame sorted descending by count.

### `DataFrame.duplicated`

```up
func DataFrame.duplicated(subset: List<str>) -> List<bool>
```

Return a boolean mask marking duplicate rows (true for second and subsequent occurrences) on subset columns.

Parameters:
- `subset`: Key columns (all columns when empty).

Returns: Boolean duplicate indicator list.

### `DataFrame.dropDuplicates`

```up
func DataFrame.dropDuplicates(subset: List<str>) -> DataFrame
```

Drop duplicate rows based on a subset of key columns (all columns when subset is empty).

Parameters:
- `subset`: Key column names to deduplicate on (empty means all columns).

Returns: Deduplicated DataFrame preserving first occurrence.

### `DataFrame.distinct`

```up
func DataFrame.distinct() -> DataFrame
```

Deduplicate rows across all columns.

Returns: Deduplicated DataFrame.

### `DataFrame.aggCol`

```up
func DataFrame.aggCol(colName: str, metrics: List<str>) -> DataFrame
```

Compute one or more summary metrics over a single numeric column as a 1-row DataFrame.

Parameters:
- `colName`: Target numeric column name.
- `metrics`: Metrics list ("count", "sum", "mean", "min", "max", "std", "median").

Returns: Single-row summary DataFrame.

<a id="df-reshape"></a>
## DataFrame Reshape & Fluent I/O

Vertical/horizontal concat, melt/unpivot, pivot/crosstab, explode, Markdown/HTML, and fluent CSV/JSON/UPDF/Parquet/Arrow I/O.

### `dfConcatRows`

```up
func dfConcatRows(a: DataFrame, b: DataFrame) -> DataFrame
```

Vertically concatenate two DataFrames with identical schemas (preserves temporal dtypes and timezones).

Parameters:
- `a`: Top DataFrame.
- `b`: Bottom DataFrame.

Returns: Combined DataFrame with a.nrows() + b.nrows() rows.

### `dfConcatCols`

```up
func dfConcatCols(a: DataFrame, b: DataFrame) -> DataFrame
```

Horizontally concatenate two DataFrames with identical row counts.

Parameters:
- `a`: Left DataFrame.
- `b`: Right DataFrame (colliding column names receive a "_right" suffix).

Returns: Combined wide DataFrame.

### `dfCrosstab`

```up
func dfCrosstab(df: DataFrame, rowCol: str, colCol: str) -> DataFrame
```

Compute a contingency cross-tabulation frequency table between two categorical columns.

Parameters:
- `df`: Source DataFrame.
- `rowCol`: Column defining output rows.
- `colCol`: Column whose unique values become output count columns.

Returns: Cross-tabulation DataFrame with integer frequency counts.

### `dfPivotAgg`

```up
func dfPivotAgg(df: DataFrame, indexCol: str, pivotCol: str, valueCol: str, agg: str) -> DataFrame
```

Pivot a long DataFrame into a wide summary matrix with configurable aggregation mode.

Parameters:
- `df`: Source DataFrame.
- `indexCol`: Row key column name.
- `pivotCol`: Column whose unique values become output column names.
- `valueCol`: Numeric column to aggregate.
- `agg`: Aggregation function: "sum", "mean", "count", "min", or "max".

Returns: Pivoted wide DataFrame.

### `dfUnpivot`

```up
func dfUnpivot(df: DataFrame, idCols: List<str>, valueCols: List<str>, variableName: str, valueName: str) -> DataFrame
```

Unpivot a wide DataFrame into long format with customizable variable and value column names (Polars unpivot).

Parameters:
- `df`: Input wide DataFrame.
- `idCols`: Identifier columns repeated for each unpivoted measurement.
- `valueCols`: Value columns to stack into variable/value pairs.
- `variableName`: Output column name holding source column names.
- `valueName`: Output column name holding stacked values.

Returns: Long-format DataFrame.

### `dfMelt`

```up
func dfMelt(df: DataFrame, idCols: List<str>, valueCols: List<str>) -> DataFrame
```

Unpivot a wide DataFrame into long format (idCols + "variable" + "value").

Parameters:
- `df`: Input wide DataFrame.
- `idCols`: Identifier columns repeated for each melted measurement.
- `valueCols`: Value columns to stack into variable/value pairs.

Returns: Long-format DataFrame.

### `dfPivot`

```up
func dfPivot(df: DataFrame, indexCol: str, pivotCol: str, valueCol: str) -> DataFrame
```

Pivot a long DataFrame into a wide summary matrix (sum aggregation on collisions).

Parameters:
- `df`: Source DataFrame.
- `indexCol`: Row key column name.
- `pivotCol`: Column whose unique values become output column names.
- `valueCol`: Numeric column whose values fill the pivoted cells.

Returns: Pivoted wide DataFrame.

### `DataFrame.explode`

```up
func DataFrame.explode(colName: str, sep: str) -> DataFrame
```

Split delimited string entries in colName into multiple rows while duplicating other columns.

Parameters:
- `colName`: Column containing delimited tokens.
- `sep`: Token separator (for example "," or "|").

Returns: Exploded DataFrame.

### `DataFrame.melt`

```up
func DataFrame.melt(idCols: List<str>, valueCols: List<str>) -> DataFrame
```

Unpivot this wide DataFrame into long format (idCols + variable + value).

Parameters:
- `idCols`: Identifier columns to repeat.
- `valueCols`: Value columns to melt.

Returns: Melted DataFrame.

### `DataFrame.unpivot`

```up
func DataFrame.unpivot(idCols: List<str>, valueCols: List<str>, variableName: str, valueName: str) -> DataFrame
```

Unpivot this wide DataFrame with custom variableName and valueName columns (Polars-style).

Parameters:
- `idCols`: Identifier columns to repeat.
- `valueCols`: Value columns to unpivot.
- `variableName`: Output column name for variable labels.
- `valueName`: Output column name for values.

Returns: Unpivoted long DataFrame.

### `DataFrame.pivot`

```up
func DataFrame.pivot(indexCol: str, pivotCol: str, valueCol: str) -> DataFrame
```

Pivot this long DataFrame into a wide summary matrix (sum aggregation).

Parameters:
- `indexCol`: Row key column.
- `pivotCol`: Column whose distinct values become output columns.
- `valueCol`: Numeric column to aggregate.

Returns: Pivoted wide DataFrame.

### `DataFrame.pivotTable`

```up
func DataFrame.pivotTable(indexCol: str, pivotCol: str, valueCol: str, agg: str) -> DataFrame
```

Pivot this long DataFrame with explicit aggregation mode ("sum", "mean", "count", "min", "max").

Parameters:
- `indexCol`: Row key column.
- `pivotCol`: Column whose distinct values become output columns.
- `valueCol`: Numeric column to aggregate.
- `agg`: Aggregation function name.

Returns: Pivoted wide DataFrame.

### `DataFrame.crosstab`

```up
func DataFrame.crosstab(rowCol: str, colCol: str) -> DataFrame
```

Compute a cross-tabulation frequency table between rowCol and colCol.

Parameters:
- `rowCol`: Row grouping column.
- `colCol`: Column grouping column.

Returns: Frequency cross-tabulation DataFrame.

### `DataFrame.toMarkdown`

```up
func DataFrame.toMarkdown() -> str
```

Render the DataFrame as a GitHub-Flavored Markdown table.

Returns: Markdown table string.

### `DataFrame.toHtml`

```up
func DataFrame.toHtml() -> str
```

Render the DataFrame as a clean semantic HTML table.

Returns: HTML table markup.

### `DataFrame.toCsv`

```up
func DataFrame.toCsv() -> str
```

Serialize this DataFrame to CSV text.

Returns: CSV string.

### `DataFrame.toTsv`

```up
func DataFrame.toTsv() -> str
```

Serialize this DataFrame to TSV text.

Returns: TSV string.

### `DataFrame.toJson`

```up
func DataFrame.toJson() -> str
```

Serialize this DataFrame to JSON array-of-objects text.

Returns: JSON string.

### `DataFrame.toJsonl`

```up
func DataFrame.toJsonl() -> str
```

Serialize this DataFrame to JSON Lines text.

Returns: JSONL string.

### `DataFrame.toUpdf`

```up
func DataFrame.toUpdf() -> Bytes
```

Encode this DataFrame into the compressed binary UPDF v3 columnar format.

Returns: Encoded UPDF Bytes.

### `DataFrame.writeCsv`

```up
func DataFrame.writeCsv(path: str) -> DataFrame
```

Write this DataFrame to a CSV file on disk and return this for continued chaining.

Parameters:
- `path`: Destination .csv path.

Returns: Unmodified this DataFrame.

### `DataFrame.writeTsv`

```up
func DataFrame.writeTsv(path: str) -> DataFrame
```

Write this DataFrame to a TSV file on disk and return this for continued chaining.

Parameters:
- `path`: Destination .tsv path.

Returns: Unmodified this DataFrame.

### `DataFrame.writeJson`

```up
func DataFrame.writeJson(path: str) -> DataFrame
```

Write this DataFrame to a JSON file on disk and return this for continued chaining.

Parameters:
- `path`: Destination .json path.

Returns: Unmodified this DataFrame.

### `DataFrame.writeJsonl`

```up
func DataFrame.writeJsonl(path: str) -> DataFrame
```

Write this DataFrame to a JSONL file on disk and return this for continued chaining.

Parameters:
- `path`: Destination .jsonl path.

Returns: Unmodified this DataFrame.

### `DataFrame.writeUpdf`

```up
func DataFrame.writeUpdf(path: str) -> DataFrame
```

Write this DataFrame to a compressed .updf file on disk and return this for continued chaining.

Parameters:
- `path`: Destination .updf path.

Returns: Unmodified this DataFrame.

### `DataFrame.toToml`

```up
func DataFrame.toToml() -> str
```

Serialize this DataFrame to TOML text (`[[rows]]` array of tables).

Returns: TOML string.

### `DataFrame.writeToml`

```up
func DataFrame.writeToml(path: str) -> DataFrame
```

Write this DataFrame to a TOML file on disk and return this for continued chaining.

Parameters:
- `path`: Destination .toml path.

Returns: Unmodified this DataFrame.

### `DataFrame.toYaml`

```up
func DataFrame.toYaml() -> str
```

Serialize this DataFrame to YAML text.

Returns: YAML string.

### `DataFrame.writeYaml`

```up
func DataFrame.writeYaml(path: str) -> DataFrame
```

Write this DataFrame to a YAML file on disk and return this for continued chaining.

Parameters:
- `path`: Destination .yaml path.

Returns: Unmodified this DataFrame.

### `DataFrame.toXlsx`

```up
func DataFrame.toXlsx(sheetName: str) -> Bytes
```

Encode this DataFrame into an Excel (.xlsx) workbook buffer.

Parameters:
- `sheetName`: Target worksheet title (defaults to "Sheet1" when empty).

Returns: Encoded XLSX Bytes.

### `DataFrame.writeXlsx`

```up
func DataFrame.writeXlsx(path: str, sheetName: str) -> DataFrame
```

Write this DataFrame to an Excel (.xlsx) file on disk and return this for continued chaining.

Parameters:
- `path`: Destination .xlsx path.
- `sheetName`: Target worksheet title.

Returns: Unmodified this DataFrame.

### `DataFrame.toParquet`

```up
func DataFrame.toParquet(compression: str) -> Bytes
```

Encode this DataFrame into standard Apache Parquet binary format.

Parameters:
- `compression`: Compression codec ("uncompressed", "snappy", "gzip", or "zstd").

Returns: Encoded Parquet Bytes.

### `DataFrame.writeParquet`

```up
func DataFrame.writeParquet(path: str, compression: str) -> DataFrame
```

Write this DataFrame to an Apache Parquet file on disk and return this for continued chaining.

Parameters:
- `path`: Destination .parquet path.
- `compression`: Compression codec ("uncompressed", "snappy", "gzip", or "zstd").

Returns: Unmodified this DataFrame.

### `DataFrame.toArrowIpc`

```up
func DataFrame.toArrowIpc() -> Bytes
```

Encode this DataFrame into Apache Arrow IPC File Format (.arrow / .feather v2).

Returns: Encoded Arrow IPC Bytes.

### `DataFrame.writeArrowIpc`

```up
func DataFrame.writeArrowIpc(path: str) -> DataFrame
```

Write this DataFrame to an Apache Arrow IPC file on disk and return this for continued chaining.

Parameters:
- `path`: Destination .arrow / .feather path.

Returns: Unmodified this DataFrame.

### `DataFrame.toTable`

```up
func DataFrame.toTable(maxRows: int, ansi: bool) -> str
```

Render this DataFrame as a Unicode box-drawing terminal table.

Parameters:
- `maxRows`: Maximum rows to display before inserting an ellipsis.
- `ansi`: Emit ANSI color codes when true.

Returns: Formatted table string.

### `DataFrame.toUpnoteTableJson`

```up
func DataFrame.toUpnoteTableJson() -> str
```

Render this DataFrame as an upnote structured table JSON envelope.

Returns: JSON string.

### `DataFrame.show`

```up
func DataFrame.show(maxRows: int) -> DataFrame
```

Print a formatted Unicode terminal table of this DataFrame and return this for fluent chaining.

Parameters:
- `maxRows`: Maximum rows to display.

Returns: Unmodified this DataFrame.

<a id="df-window"></a>
## DataFrame Window Functions & Resampling

Partitioned & ordered WindowSpec (`over()`) for rowNumber/rank/denseRank/lag/lead/cum/rolling/ewm plus time-series groupByDynamic/resample.

### `WindowSpec`

```up
class WindowSpec
```

Partitioned and ordered window specification bound to a DataFrame (SQL/Polars `OVER (PARTITION BY ... ORDER BY ...)`).

Fields:
- `df: DataFrame`
- `partitionBy: List<str>`
- `orderBy: List<str>`
- `ascendingList: List<bool>`

### `WindowSpec.init`

```up
func WindowSpec.init(df: DataFrame, partitionBy: List<str>, orderBy: List<str>, ascendingList: List<bool>) -> WindowSpec
```

Construct a WindowSpec over df with partitioning and ordering columns.

Parameters:
- `df`: Backing DataFrame.
- `partitionBy`: Grouping columns defining independent window partitions (empty means whole table).
- `orderBy`: Ordering columns applied within each partition (empty preserves input row order).
- `ascendingList`: Per-column ascending flags for orderBy (defaults to ascending).

### `WindowSpec.orderedPartitions`

```up
func WindowSpec.orderedPartitions() -> List<List<int>>
```

Build ordered row index lists for every partition, preserving original DataFrame row indices.

Returns: List of ordered row-index partitions.

### `WindowSpec.orderKeysEqual`

```up
func WindowSpec.orderKeysEqual(rA: int, rB: int) -> bool
```

Check whether two rows have identical values across all orderBy columns (for tie ranking).

Parameters:
- `rA`: First row index.
- `rB`: Second row index.

Returns: True when all orderBy keys match (including null == null for tie grouping).

### `WindowSpec.rowNumber`

```up
func WindowSpec.rowNumber(outName: str) -> DataFrame
```

Assign 1-based sequential row numbers within each ordered partition (`ROW_NUMBER() OVER (...)`).

Parameters:
- `outName`: Destination int64 column name.

Returns: DataFrame with outName attached.

### `WindowSpec.rank`

```up
func WindowSpec.rank(outName: str) -> DataFrame
```

Assign 1-based SQL competition ranks (1, 1, 3) within each ordered partition (`RANK() OVER (...)`).

Parameters:
- `outName`: Destination int64 column name.

Returns: DataFrame with outName attached.

### `WindowSpec.denseRank`

```up
func WindowSpec.denseRank(outName: str) -> DataFrame
```

Assign 1-based SQL dense ranks (1, 1, 2) within each ordered partition (`DENSE_RANK() OVER (...)`).

Parameters:
- `outName`: Destination int64 column name.

Returns: DataFrame with outName attached.

### `WindowSpec.lag`

```up
func WindowSpec.lag(colName: str, periods: int, outName: str) -> DataFrame
```

Shift values backward within each partition (`LAG(col, periods) OVER (...)`), preserving original dtype and nulls.

Parameters:
- `colName`: Source column name.
- `periods`: Positive lag offset.
- `outName`: Destination column name.

Returns: DataFrame with outName attached.

### `WindowSpec.lead`

```up
func WindowSpec.lead(colName: str, periods: int, outName: str) -> DataFrame
```

Shift values forward within each partition (`LEAD(col, periods) OVER (...)`), preserving original dtype and nulls.

Parameters:
- `colName`: Source column name.
- `periods`: Positive lead offset.
- `outName`: Destination column name.

Returns: DataFrame with outName attached.

### `WindowSpec.cumSum`

```up
func WindowSpec.cumSum(colName: str, outName: str) -> DataFrame
```

Compute partitioned cumulative sum (`SUM(col) OVER (PARTITION BY ... ORDER BY ... ROWS UNBOUNDED PRECEDING)`).

Parameters:
- `colName`: Source numeric column name.
- `outName`: Destination float64 column name.

Returns: DataFrame with outName attached.

### `WindowSpec.cumMin`

```up
func WindowSpec.cumMin(colName: str, outName: str) -> DataFrame
```

Compute partitioned cumulative minimum (`MIN(col) OVER (... ROWS UNBOUNDED PRECEDING)`).

Parameters:
- `colName`: Source numeric column name.
- `outName`: Destination float64 column name.

Returns: DataFrame with outName attached.

### `WindowSpec.cumMax`

```up
func WindowSpec.cumMax(colName: str, outName: str) -> DataFrame
```

Compute partitioned cumulative maximum (`MAX(col) OVER (... ROWS UNBOUNDED PRECEDING)`).

Parameters:
- `colName`: Source numeric column name.
- `outName`: Destination float64 column name.

Returns: DataFrame with outName attached.

### `WindowSpec.applyPartitionSeriesOp`

```up
func WindowSpec.applyPartitionSeriesOp(colName: str, outName: str, op: int, window: int, param: float) -> DataFrame
```

Apply a per-partition Series transformation (rolling/ewm) and scatter results back to original row indices.

Parameters:
- `colName`: Source numeric column name.
- `outName`: Destination float64 column name.
- `op`: Kind tag: 1=rollingMean, 2=rollingSum, 3=rollingStd, 4=rollingMin, 5=rollingMax, 6=rollingQuantile, 7=ewmMean.
- `window`: Window size for rolling ops.
- `param`: Float parameter (quantile q or EWMA alpha).

Returns: DataFrame with outName attached.

### `WindowSpec.rollingMean`

```up
func WindowSpec.rollingMean(colName: str, window: int, outName: str) -> DataFrame
```

Compute partitioned rolling mean over a trailing window of size window.

Parameters:
- `colName`: Source numeric column name.
- `window`: Window width (>= 1).
- `outName`: Destination column name.

Returns: DataFrame with outName attached.

### `WindowSpec.rollingSum`

```up
func WindowSpec.rollingSum(colName: str, window: int, outName: str) -> DataFrame
```

Compute partitioned rolling sum over a trailing window of size window.

Parameters:
- `colName`: Source numeric column name.
- `window`: Window width (>= 1).
- `outName`: Destination column name.

Returns: DataFrame with outName attached.

### `WindowSpec.rollingStd`

```up
func WindowSpec.rollingStd(colName: str, window: int, outName: str) -> DataFrame
```

Compute partitioned rolling sample standard deviation over a trailing window of size window.

Parameters:
- `colName`: Source numeric column name.
- `window`: Window width (>= 2).
- `outName`: Destination column name.

Returns: DataFrame with outName attached.

### `WindowSpec.rollingMin`

```up
func WindowSpec.rollingMin(colName: str, window: int, outName: str) -> DataFrame
```

Compute partitioned rolling minimum over a trailing window of size window.

Parameters:
- `colName`: Source numeric column name.
- `window`: Window width (>= 1).
- `outName`: Destination column name.

Returns: DataFrame with outName attached.

### `WindowSpec.rollingMax`

```up
func WindowSpec.rollingMax(colName: str, window: int, outName: str) -> DataFrame
```

Compute partitioned rolling maximum over a trailing window of size window.

Parameters:
- `colName`: Source numeric column name.
- `window`: Window width (>= 1).
- `outName`: Destination column name.

Returns: DataFrame with outName attached.

### `WindowSpec.rollingQuantile`

```up
func WindowSpec.rollingQuantile(colName: str, window: int, q: float, outName: str) -> DataFrame
```

Compute partitioned rolling linear-interpolated quantile q in [0, 1] over a trailing window.

Parameters:
- `colName`: Source numeric column name.
- `window`: Window width (>= 1).
- `q`: Quantile fraction in [0.0, 1.0].
- `outName`: Destination column name.

Returns: DataFrame with outName attached.

### `WindowSpec.ewmMean`

```up
func WindowSpec.ewmMean(colName: str, alpha: float, outName: str) -> DataFrame
```

Compute partitioned exponentially weighted moving average (EWMA) with smoothing factor alpha.

Parameters:
- `colName`: Source numeric column name.
- `alpha`: Smoothing weight in (0, 1].
- `outName`: Destination column name.

Returns: DataFrame with outName attached.

### `WindowSpec.sum`

```up
func WindowSpec.sum(colName: str, outName: str) -> DataFrame
```

Broadcast the total partition sum back to every row (`SUM(col) OVER (PARTITION BY ...)`).

Parameters:
- `colName`: Source numeric column name.
- `outName`: Destination float64 column name.

Returns: DataFrame with outName attached.

### `WindowSpec.mean`

```up
func WindowSpec.mean(colName: str, outName: str) -> DataFrame
```

Broadcast the partition arithmetic mean back to every row (`AVG(col) OVER (PARTITION BY ...)`).

Parameters:
- `colName`: Source numeric column name.
- `outName`: Destination float64 column name.

Returns: DataFrame with outName attached.

### `WindowSpec.count`

```up
func WindowSpec.count(colName: str, outName: str) -> DataFrame
```

Broadcast the partition non-null observation count back to every row (`COUNT(col) OVER (PARTITION BY ...)`).

Parameters:
- `colName`: Source column name.
- `outName`: Destination int64 column name.

Returns: DataFrame with outName attached.

### `DataFrame.over`

```up
func DataFrame.over(partitionBy: List<str>, orderBy: List<str>, ascendingList: List<bool>) -> WindowSpec
```

Open a SQL/Polars-style window specification over this DataFrame (`df.over(["dept"], ["ts"], [true]).rank("rk")`).

Parameters:
- `partitionBy`: Grouping columns (empty for whole-table window).
- `orderBy`: Ordering columns within each partition (empty for input order).
- `ascendingList`: Ascending sort flags for orderBy.

Returns: WindowSpec handle ready for window functions.

### `DataFrame.overPartition`

```up
func DataFrame.overPartition(partitionCol: str, orderCol: str) -> WindowSpec
```

Shorthand for single-column partition and ascending single-column order window specification.

Parameters:
- `partitionCol`: Single partition key column (empty string for whole-table window).
- `orderCol`: Single ascending order column (empty string for input order).

Returns: WindowSpec handle.

### `DataFrame.rollingMeanCol`

```up
func DataFrame.rollingMeanCol(colName: str, window: int, outName: str) -> DataFrame
```

Compute rolling arithmetic mean over colName and attach as outName.

Parameters:
- `colName`: Source numeric column name.
- `window`: Window size (>= 1).
- `outName`: Destination column name.

Returns: Updated DataFrame.

### `DataFrame.rollingSumCol`

```up
func DataFrame.rollingSumCol(colName: str, window: int, outName: str) -> DataFrame
```

Compute rolling sum over colName and attach as outName.

Parameters:
- `colName`: Source numeric column name.
- `window`: Window size (>= 1).
- `outName`: Destination column name.

Returns: Updated DataFrame.

### `DataFrame.rollingStdCol`

```up
func DataFrame.rollingStdCol(colName: str, window: int, outName: str) -> DataFrame
```

Compute rolling standard deviation over colName and attach as outName.

Parameters:
- `colName`: Source numeric column name.
- `window`: Window size (>= 2).
- `outName`: Destination column name.

Returns: Updated DataFrame.

### `DataFrame.rollingQuantileCol`

```up
func DataFrame.rollingQuantileCol(colName: str, window: int, q: float, outName: str) -> DataFrame
```

Compute rolling quantile q over colName and attach as outName.

Parameters:
- `colName`: Source numeric column name.
- `window`: Window size (>= 1).
- `q`: Quantile fraction in [0, 1].
- `outName`: Destination column name.

Returns: Updated DataFrame.

### `DataFrame.ewmMeanCol`

```up
func DataFrame.ewmMeanCol(colName: str, alpha: float, outName: str) -> DataFrame
```

Compute exponentially weighted moving average over colName and attach as outName.

Parameters:
- `colName`: Source numeric column name.
- `alpha`: Smoothing factor in (0, 1].
- `outName`: Destination column name.

Returns: Updated DataFrame.

### `DataFrame.cumsumCol`

```up
func DataFrame.cumsumCol(colName: str, outName: str) -> DataFrame
```

Compute cumulative sum over colName and attach as outName.

Parameters:
- `colName`: Source numeric column name.
- `outName`: Destination column name.

Returns: Updated DataFrame.

### `DataFrame.rankCol`

```up
func DataFrame.rankCol(colName: str, outName: str, ascending: bool) -> DataFrame
```

Compute rank over colName and attach as outName.

Parameters:
- `colName`: Source numeric column name.
- `outName`: Destination column name.
- `ascending`: Rank smallest first when true.

Returns: Updated DataFrame.

### `DataFrame.zscoreCol`

```up
func DataFrame.zscoreCol(colName: str, outName: str) -> DataFrame
```

Compute z-score standardization over colName and attach as outName.

Parameters:
- `colName`: Source numeric column name.
- `outName`: Destination column name.

Returns: Updated DataFrame.

### `dfResolveTemporalCol`

```up
func dfResolveTemporalCol(df: DataFrame, timeCol: str) -> Series
```

Resolve a time column as a Date or Timestamp Series (auto-parsing ISO-8601 strings when needed).

Parameters:
- `df`: Source DataFrame.
- `timeCol`: Column name.

Returns: Temporal Series (DTYPE_DATE or DTYPE_TIMESTAMP).

### `DataFrame.groupByDynamic`

```up
func DataFrame.groupByDynamic(timeCol: str, every: str, valCol: str, metrics: List<str>) -> DataFrame
```

Aggregate rows into fixed or calendar time buckets (Polars `group_by_dynamic`), sorted chronologically.

Parameters:
- `timeCol`: Date, Timestamp, or ISO-8601 string column.
- `every`: Bucket interval ("1s", "5m", "15m", "1h", "1d", "1w", "1mo", "1y").
- `valCol`: Numeric column to aggregate.
- `metrics`: Metrics list ("count", "sum", "mean", "min", "max", "std", "median").

Returns: Chronologically sorted bucket aggregation DataFrame.

### `DataFrame.groupByDynamicBy`

```up
func DataFrame.groupByDynamicBy(timeCol: str, every: str, byCols: List<str>, valCol: str, metrics: List<str>) -> DataFrame
```

Aggregate rows into time buckets partitioned by additional `byCols` grouping keys.

Parameters:
- `timeCol`: Date, Timestamp, or ISO-8601 string column.
- `every`: Bucket interval ("1m", "1h", "1d", "1w", "1mo", "1y").
- `byCols`: Additional categorical/key grouping columns.
- `valCol`: Numeric column to aggregate.
- `metrics`: Metrics list ("count", "sum", "mean", "min", "max", "std", "median").

Returns: Chronologically sorted bucket aggregation DataFrame.

### `DataFrame.resample`

```up
func DataFrame.resample(timeCol: str, rule: str, valCol: str, agg: str) -> DataFrame
```

Pandas-style time-series resampling over fixed or calendar buckets ("1m", "1h", "1d", "1w", "1mo", "1y").

Parameters:
- `timeCol`: Date, Timestamp, or ISO-8601 string column.
- `rule`: Resample interval specification.
- `valCol`: Numeric column to aggregate.
- `agg`: Single metric name ("sum", "mean", "min", "max", "count", "std", "median").

Returns: Resampled DataFrame with columns [timeCol, valCol].

<a id="query"></a>
## Declarative Query & Eval Engine

Vectorized Pandas-style boolean query filtering (`df.query`), computed column expressions (`df.assignExpr`), and multi-statement scripts (`df.eval`).

### `QTOK_EOF`

```up
const QTOK_EOF: int = 0
```

Query token kind: end of input.

### `QTOK_IDENT`

```up
const QTOK_IDENT: int = 1
```

Query token kind: identifier or keyword.

### `QTOK_NUM`

```up
const QTOK_NUM: int = 2
```

Query token kind: numeric literal.

### `QTOK_STR`

```up
const QTOK_STR: int = 3
```

Query token kind: quoted string literal.

### `QTOK_OP`

```up
const QTOK_OP: int = 4
```

Query token kind: operator symbol.

### `QTOK_LPAREN`

```up
const QTOK_LPAREN: int = 5
```

Query token kind: left parenthesis.

### `QTOK_RPAREN`

```up
const QTOK_RPAREN: int = 6
```

Query token kind: right parenthesis.

### `QTOK_COMMA`

```up
const QTOK_COMMA: int = 7
```

Query token kind: comma separator.

### `QueryTok`

```up
class QueryTok
```

Single lexical token emitted by the query expression tokenizer.

Fields:
- `kind: int`
- `text: str`

### `QueryTok.init`

```up
func QueryTok.init(kind: int, text: str) -> QueryTok
```

Construct a query token with its kind tag and lexeme text.

Parameters:
- `kind`: Token kind constant (QTOK_*).
- `text`: Raw token text.

### `queryIsIdentStart`

```up
func queryIsIdentStart(b: int) -> bool
```

Check whether an ASCII byte is a valid identifier start character.

Parameters:
- `b`: ASCII byte code.

Returns: True for letters and underscore.

### `queryIsDigit`

```up
func queryIsDigit(b: int) -> bool
```

Check whether an ASCII byte is an ASCII decimal digit.

Parameters:
- `b`: ASCII byte code.

Returns: True for '0'..'9'.

### `queryTokenize`

```up
func queryTokenize(expr: str) -> List<QueryTok>
```

Tokenize a declarative query or column expression string.

Parameters:
- `expr`: Expression text.

Returns: Sequence of QueryTok tokens ending with QTOK_EOF.

### `queryCompareSeries`

```up
func queryCompareSeries(a: Series, b: Series, op: str) -> List<bool>
```

Compare two aligned Series elementwise using a relational operator.

Parameters:
- `a`: Left operand Series.
- `b`: Right operand Series.
- `op`: Comparison operator ("==", "!=", "<", "<=", ">", ">=").

Returns: Boolean mask list of length a.len().

### `QueryEvaluator`

```up
class QueryEvaluator
```

Vectorized recursive-descent evaluator for DataFrame query and eval expressions.

Fields:
- `df: DataFrame`
- `toks: List<QueryTok>`
- `pos: int`

### `QueryEvaluator.init`

```up
func QueryEvaluator.init(df: DataFrame, toks: List<QueryTok>) -> QueryEvaluator
```

Construct an evaluator bound to a DataFrame and token stream.

Parameters:
- `df`: Target DataFrame.
- `toks`: Tokenized expression.

### `QueryEvaluator.cur`

```up
func QueryEvaluator.cur() -> QueryTok
```

Return the current token without advancing.

Returns: Current QueryTok.

### `QueryEvaluator.next`

```up
func QueryEvaluator.next() -> QueryTok
```

Consume and return the current token.

Returns: Consumed QueryTok.

### `QueryEvaluator.isKw`

```up
func QueryEvaluator.isKw(kw: str) -> bool
```

Check whether a keyword matches the current identifier (case-insensitive).

Parameters:
- `kw`: Lowercase keyword to check.

Returns: True when current token is an identifier equal to kw.

### `QueryEvaluator.scalarFloat`

```up
func QueryEvaluator.scalarFloat(v: float) -> Series
```

Broadcast a scalar float across all rows of the bound DataFrame.

Parameters:
- `v`: Scalar float64 value.

Returns: Constant float64 Series of length df.nrows().

### `QueryEvaluator.scalarStr`

```up
func QueryEvaluator.scalarStr(s: str) -> Series
```

Broadcast a scalar string across all rows of the bound DataFrame.

Parameters:
- `s`: Scalar string value.

Returns: Constant string Series of length df.nrows().

### `QueryEvaluator.scalarBool`

```up
func QueryEvaluator.scalarBool(b: bool) -> Series
```

Broadcast a scalar boolean across all rows of the bound DataFrame.

Parameters:
- `b`: Scalar bool value.

Returns: Constant boolean Series of length df.nrows().

### `QueryEvaluator.parenIsValueExpr`

```up
func QueryEvaluator.parenIsValueExpr() -> bool
```

Inspect tokens past a balanced '(' ... ')' group to determine if it forms a value expression.

Returns: True when the parenthesized group is the left-hand side of arithmetic or a comparison.

### `QueryEvaluator.parseBoolOr`

```up
func QueryEvaluator.parseBoolOr() -> List<bool>
```

Parse logical OR disjunction (`or`, `||`).

Returns: Boolean mask list.

### `QueryEvaluator.parseBoolAnd`

```up
func QueryEvaluator.parseBoolAnd() -> List<bool>
```

Parse logical AND conjunction (`and`, `&&`).

Returns: Boolean mask list.

### `QueryEvaluator.parseBoolNot`

```up
func QueryEvaluator.parseBoolNot() -> List<bool>
```

Parse logical negation (`not`, `!`).

Returns: Boolean mask list.

### `QueryEvaluator.parsePredicate`

```up
func QueryEvaluator.parsePredicate() -> List<bool>
```

Parse a single predicate: parenthesized boolean, null check, comparison, membership, between, or string match.

Returns: Boolean mask list.

### `QueryEvaluator.parseAddSub`

```up
func QueryEvaluator.parseAddSub() -> Series
```

Parse additive column expression (`+`, `-`).

Returns: Evaluated Series.

### `QueryEvaluator.parseMulDiv`

```up
func QueryEvaluator.parseMulDiv() -> Series
```

Parse multiplicative column expression (`*`, `/`, `%`).

Returns: Evaluated Series.

### `QueryEvaluator.parseUnary`

```up
func QueryEvaluator.parseUnary() -> Series
```

Parse unary negation (`-x`).

Returns: Evaluated Series.

### `QueryEvaluator.parsePrimary`

```up
func QueryEvaluator.parsePrimary() -> Series
```

Parse primary column expression: literal, parenthesized sub-expression, built-in function call, or column reference.

Returns: Evaluated Series.

### `QueryEvaluator.evalFunc`

```up
func QueryEvaluator.evalFunc(fname: str, args: List<Series>) -> Series
```

Evaluate a built-in vectorized column function (`abs`, `sqrt`, `log`, `exp`, `floor`, `ceil`, `round`, `min`, `max`, `clip`, `coalesce`).

Parameters:
- `fname`: Lowercase function name.
- `args`: Evaluated argument Series list.

Returns: Result Series.

### `dfQueryMask`

```up
func dfQueryMask(df: DataFrame, expr: str) -> List<bool>
```

Evaluate a declarative boolean query expression against a DataFrame and return a row mask.

Parameters:
- `df`: Target DataFrame.
- `expr`: Boolean expression (e.g. "revenue > 250 and region in ('apac', 'eu')").

Returns: Boolean mask list of length df.nrows().

### `dfQuery`

```up
func dfQuery(df: DataFrame, expr: str) -> DataFrame
```

Filter a DataFrame using a Pandas-style declarative query expression.

Parameters:
- `df`: Target DataFrame.
- `expr`: Boolean query expression.

Returns: Filtered DataFrame.

### `dfEvalExpr`

```up
func dfEvalExpr(df: DataFrame, outName: str, expr: str) -> Series
```

Evaluate a column arithmetic/function expression into a named Series.

Parameters:
- `df`: Target DataFrame.
- `outName`: Name assigned to the resulting Series.
- `expr`: Column expression (e.g. "revenue - cost" or "if(revenue > 200, 'high', 'low')").

Returns: Computed Series.

### `dfAssignExpr`

```up
func dfAssignExpr(df: DataFrame, outName: str, expr: str) -> DataFrame
```

Compute a new or replacement column via expression and attach it to the DataFrame.

Parameters:
- `df`: Target DataFrame.
- `outName`: Destination column name.
- `expr`: Column expression.

Returns: New DataFrame with outName attached.

### `dfEval`

```up
func dfEval(df: DataFrame, script: str) -> DataFrame
```

Evaluate one or more semicolon/newline-separated `name = expr` assignments sequentially on a DataFrame.

Parameters:
- `df`: Target DataFrame.
- `script`: Assignment script (e.g. "margin = revenue - cost; margin_pct = margin / revenue * 100").

Returns: New DataFrame with all computed columns attached.

<a id="groupby"></a>
## GroupBy Aggregations

Hash-partitioned group aggregations (count, sum, mean, min, max, std, median, multi-metric, and transforms).

### `gbDictStatsWorker`

```up
func gbDictStatsWorker(pCodes: Ptr, codeWidth: int, pVals: Ptr, isFloat: bool, u: int, pOut: Ptr, start: int, end: int) -> int
```

Worker helper computing per-group division-free shifted-origin stats over [start, end) for dictionary-encoded keys.

Parameters:
- `pCodes`: Dictionary codes pointer (u8 or i32).
- `codeWidth`: Code byte width (1 or 4).
- `pVals`: Source numeric values pointer (f64 when isFloat, else i64).
- `isFloat`: True when pVals holds float64, false for int64.
- `u`: Number of dictionary entries.
- `pOut`: Per-thread stats buffer: 6 slots (cnt_i64, sum_f64, mean_f64, m2_f64, min_f64, max_f64) * 8 bytes per group code.
- `start`: Inclusive start row.
- `end`: Exclusive end row.

Returns: Number of rows processed.

### `gbDictCountWorker`

```up
func gbDictCountWorker(pCodes: Ptr, codeWidth: int, pOut: Ptr, start: int, end: int) -> int
```

Worker helper computing per-group counts over [start, end) for dictionary-encoded keys.

Parameters:
- `pCodes`: Dictionary codes pointer (u8 or i32).
- `codeWidth`: Code byte width (1 or 4).
- `pOut`: Per-thread count array pointer (u * 8 bytes).
- `start`: Inclusive start row.
- `end`: Exclusive end row.

Returns: Number of rows counted.

### `GroupBy`

```up
class GroupBy
```

Hash-grouped DataFrame partition table supporting single- and multi-metric parallel aggregations.

Fields:
- `df: DataFrame`
- `keyCol: str`
- `groupKeys: List<str>`
- `groupRows: List<List<int>>`
- `useDictFast: bool`
- `rowsBuilt: bool`
- `dictOrder: List<int>`

### `GroupBy.init`

```up
func GroupBy.init(df: DataFrame, keyCol: str) -> GroupBy
```

Build a GroupBy partition index over a DataFrame column (uses zero-hash fast path for dictionary-encoded keys).

Parameters:
- `df`: Input DataFrame.
- `keyCol`: Grouping key column name.

### `GroupBy.buildGeneralRows`

```up
func GroupBy.buildGeneralRows() -> nil
```

Materialize per-group row index lists for non-dictionary or order-dependent aggregations.

### `GroupBy.computeDictNumericStats`

```up
func GroupBy.computeDictNumericStats(vc: Series) -> CMem
```

Internal helper computing merged parallel Welford stats across all dictionary codes for a dense numeric column.

Parameters:
- `vc`: Dense numeric Series (DTYPE_FLOAT or DTYPE_INT, allValid == true).

Returns: CMem holding 6 * 8 bytes per dictionary code: (cnt, sum, mean, m2, min, max).

### `GroupBy.ngroups`

```up
func GroupBy.ngroups() -> int
```

Return the number of distinct non-null groups.

Returns: Group count.

### `GroupBy.agg`

```up
func GroupBy.agg(valCol: str, metrics: List<str>) -> DataFrame
```

Compute multiple requested aggregations ("count", "sum", "mean", "min", "max", "std", "median") over valCol in a single parallel pass.

Parameters:
- `valCol`: Numeric column name to aggregate.
- `metrics`: Ordered list of metric names ("count", "sum", "mean", "min", "max", "std", "median").

Returns: DataFrame with keyCol followed by one column per requested metric.

### `GroupBy.count`

```up
func GroupBy.count() -> DataFrame
```

Aggregate row counts per group.

Returns: DataFrame with keyCol and "count" columns.

### `GroupBy.sum`

```up
func GroupBy.sum(valCol: str) -> DataFrame
```

Aggregate sum of a numeric target column per group.

Parameters:
- `valCol`: Numeric column name to sum.

Returns: DataFrame with keyCol and valCol columns.

### `GroupBy.mean`

```up
func GroupBy.mean(valCol: str) -> DataFrame
```

Aggregate arithmetic mean of a numeric target column per group.

Parameters:
- `valCol`: Numeric column name to average.

Returns: DataFrame with keyCol and valCol columns.

### `GroupBy.min`

```up
func GroupBy.min(valCol: str) -> DataFrame
```

Aggregate minimum of a numeric target column per group.

Parameters:
- `valCol`: Numeric column name.

Returns: DataFrame with keyCol and valCol columns.

### `GroupBy.max`

```up
func GroupBy.max(valCol: str) -> DataFrame
```

Aggregate maximum of a numeric target column per group.

Parameters:
- `valCol`: Numeric column name.

Returns: DataFrame with keyCol and valCol columns.

### `GroupBy.std`

```up
func GroupBy.std(valCol: str) -> DataFrame
```

Aggregate sample standard deviation of a numeric column per group.

Parameters:
- `valCol`: Numeric column name.

Returns: DataFrame with keyCol and valCol columns.

### `GroupBy.median`

```up
func GroupBy.median(valCol: str) -> DataFrame
```

Aggregate median of a numeric column per group.

Parameters:
- `valCol`: Numeric column name.

Returns: DataFrame with keyCol and valCol columns.

### `GroupBy.summary`

```up
func GroupBy.summary(valCol: str) -> DataFrame
```

Compute multi-metric group summary (count, sum, mean, min, median, max, std) in one call.

Parameters:
- `valCol`: Numeric column name to summarize.

Returns: Summary DataFrame with one row per group.

### `GroupBy.first`

```up
func GroupBy.first(valCol: str) -> DataFrame
```

Aggregate the first non-null numeric value per group.

Parameters:
- `valCol`: Numeric column name.

Returns: DataFrame with keyCol and valCol columns.

### `GroupBy.last`

```up
func GroupBy.last(valCol: str) -> DataFrame
```

Aggregate the last non-null numeric value per group.

Parameters:
- `valCol`: Numeric column name.

Returns: DataFrame with keyCol and valCol columns.

### `GroupBy.nunique`

```up
func GroupBy.nunique(valCol: str) -> DataFrame
```

Count distinct non-null values in valCol per group.

Parameters:
- `valCol`: Target column name.

Returns: DataFrame with keyCol and valCol unique count columns.

### `GroupBy.quantile`

```up
func GroupBy.quantile(valCol: str, q: float) -> DataFrame
```

Aggregate a specified quantile q in [0, 1] per group.

Parameters:
- `valCol`: Numeric column name.
- `q`: Quantile level in [0, 1].

Returns: DataFrame with keyCol and valCol quantile columns.

### `GroupBy.keys`

```up
func GroupBy.keys() -> List<str>
```

Return the ordered list of distinct group key strings.

Returns: List of group keys in appearance order.

### `GroupBy.getGroup`

```up
func GroupBy.getGroup(key: str) -> DataFrame
```

Extract all rows belonging to a specific group key as a DataFrame.

Parameters:
- `key`: Target group key string.

Returns: DataFrame containing rows in the matching group (empty if absent).

### `GroupBy.head`

```up
func GroupBy.head(k: int) -> DataFrame
```

Take up to the first k rows from each group (Pandas `gb.head(k)` equivalent).

Parameters:
- `k`: Maximum rows to keep per group.

Returns: DataFrame containing leading rows from every group.

### `GroupBy.aggMulti`

```up
func GroupBy.aggMulti(specs: List<List<str>>) -> DataFrame
```

Compute multiple column-metric aggregations in a single result DataFrame (Pandas `gb.agg({...})` equivalent).

Parameters:
- `specs`: List of `[colName, metric]` or `[colName, metric, alias]` specs (metrics: count, sum, mean, min, max, std, median, first, last, nunique).

Returns: Aggregated DataFrame with keyCol followed by one column per spec.

### `GroupBy.transformMean`

```up
func GroupBy.transformMean(valCol: str, outName: str) -> DataFrame
```

Broadcast each group's arithmetic mean back onto every row of the source DataFrame (Pandas `gb.transform("mean")`).

Parameters:
- `valCol`: Numeric column name to average per group.
- `outName`: Destination column name attached to the DataFrame.

Returns: DataFrame with the broadcast group-mean column attached.

### `GroupBy.transformSum`

```up
func GroupBy.transformSum(valCol: str, outName: str) -> DataFrame
```

Broadcast each group's sum back onto every row of the source DataFrame (Pandas `gb.transform("sum")`).

Parameters:
- `valCol`: Numeric column name to sum per group.
- `outName`: Destination column name attached to the DataFrame.

Returns: DataFrame with the broadcast group-sum column attached.

### `dfGroupBy`

```up
func dfGroupBy(df: DataFrame, keyCol: str) -> GroupBy
```

Partition a DataFrame into groups by keyCol.

Parameters:
- `df`: Source DataFrame.
- `keyCol`: Grouping key column name.

Returns: GroupBy handle ready for aggregation.

### `dfGroupByMulti`

```up
func dfGroupByMulti(df: DataFrame, keyCols: List<str>, sep: str) -> GroupBy
```

Partition a DataFrame by multiple key columns using a composite key separator.

Parameters:
- `df`: Source DataFrame.
- `keyCols`: Ordered list of grouping column names.
- `sep`: Separator joining composite keys (for example "|").

Returns: GroupBy handle keyed on the joined composite column.

<a id="join"></a>
## Relational Multi-Key & As-Of Joins

Single- and multi-key inner, left, right, full outer, semi, anti, and cross joins plus partitioned as-of joins with tolerance.

### `joinProbeDenseUniqueWorker`

```up
func joinProbeDenseUniqueWorker(pLk: Ptr, pTab: Ptr, minKey: int, span: int, pRIdx: Ptr, start: int, end: int) -> int
```

Worker helper probing a dense unique int64 lookup table over [start, end) of a non-null left key column.

Parameters:
- `pLk`: Left int64 key column pointer.
- `pTab`: Direct i32 lookup table pointer (-1 for absent).
- `minKey`: Minimum right key offset.
- `span`: Table slot count (maxKey - minKey + 1).
- `pRIdx`: Destination int64 matched right-row index array pointer.
- `start`: Inclusive start row.
- `end`: Exclusive end row.

Returns: Number of matched rows in [start, end).

### `joinProbeFlatHashUniqueWorker`

```up
func joinProbeFlatHashUniqueWorker(pLk: Ptr, pHashKeys: Ptr, pHashVals: Ptr, mask: int, pRIdx: Ptr, start: int, end: int) -> int
```

Worker helper probing a flat open-addressing unique int64 hash table over [start, end).

Parameters:
- `pLk`: Left int64 key column pointer.
- `pHashKeys`: Hash table i64 keys array pointer.
- `pHashVals`: Hash table i32 right-row index pointer (-1 for empty slot).
- `mask`: Power-of-two table mask (cap - 1).
- `pRIdx`: Destination int64 matched right-row index array pointer.
- `start`: Inclusive start row.
- `end`: Exclusive end row.

Returns: Number of matched rows in [start, end).

### `joinNormalizeHow`

```up
func joinNormalizeHow(how: str) -> str
```

Normalize join mode aliases ("full" and "full_outer" map to "outer").

Parameters:
- `how`: User-supplied join mode string.

Returns: Canonical join mode name.

### `joinIntProbeDense`

```up
func joinIntProbeDense(pLk: Ptr, nl: int, pRk: Ptr, nr: int, minKey: int, span: int, pRIdx: Ptr) -> int
```

Build and probe a dense unique int64 lookup table, returning hit count or -1 if right keys contain duplicates.

Parameters:
- `pLk`: Left key pointer.
- `nl`: Left row count.
- `pRk`: Right key pointer.
- `nr`: Right row count.
- `minKey`: Minimum right key.
- `span`: Table span.
- `pRIdx`: Destination right-index array pointer.

Returns: Total matches (>= 0) or -1 on duplicate right key.

### `joinIntProbeHash`

```up
func joinIntProbeHash(pLk: Ptr, nl: int, pRk: Ptr, nr: int, pRIdx: Ptr) -> int
```

Build and probe a flat open-addressing unique int64 hash table, returning hit count or -1 on duplicate right key.

Parameters:
- `pLk`: Left key pointer.
- `nl`: Left row count.
- `pRk`: Right key pointer.
- `nr`: Right row count.
- `pRIdx`: Destination right-index array pointer.

Returns: Total matches (>= 0) or -1 on duplicate right key.

### `dfJoinIntUniqueFast`

```up
func dfJoinIntUniqueFast(left: DataFrame, right: DataFrame, leftKey: str, rightKey: str, how: str, handled: Ptr) -> DataFrame
```

Fast parallel int64 inner/left join path for unique right-side keys (sets handled=1 when fast path succeeded).

Parameters:
- `left`: Left DataFrame.
- `right`: Right DataFrame.
- `leftKey`: Join key column in left.
- `rightKey`: Join key column in right.
- `how`: Join mode ("inner" or "left").
- `handled`: Out flag pointer (writeI64(0, 1) when fast path succeeded).

Returns: Joined DataFrame when handled == 1.

### `joinCoalesceKeySeries`

```up
func joinCoalesceKeySeries(lk: Series, rk: Series, lIdx: List<int>, rIdx: List<int>) -> Series
```

Coalesce a shared join key column from left and right rows while preserving original dtype and temporal metadata.

Parameters:
- `lk`: Left key Series.
- `rk`: Right key Series.
- `lIdx`: Left row indices (-1 for unmatched right rows).
- `rIdx`: Right row indices (-1 for unmatched left rows).

Returns: Coalesced Series preserving dtype.

### `dfJoinCross`

```up
func dfJoinCross(left: DataFrame, right: DataFrame) -> DataFrame
```

Perform a Cartesian cross join between left and right DataFrames.

Parameters:
- `left`: Left DataFrame.
- `right`: Right DataFrame.

Returns: Cross-joined DataFrame with left.nrows() * right.nrows() rows.

### `joinCompositeKey`

```up
func joinCompositeKey(cols: List<Series>, r: int, okOut: List<bool>) -> str
```

Build a composite join key string across keyCols for row r (returns empty string and ok=false when any key is null).

Parameters:
- `cols`: Ordered key Series list.
- `r`: Row index.
- `okOut`: Single-element bool list receiving true iff all key columns are valid at row r.

Returns: Encoded composite key string.

### `joinAssembleOutput`

```up
func joinAssembleOutput(left: DataFrame, right: DataFrame, leftKeys: List<str>, rightKeys: List<str>, how: str, lIdx: List<int>, rIdx: List<int>) -> DataFrame
```

Materialize joined output columns from aligned (lIdx, rIdx) pairs, coalescing shared keys on right/outer joins.

Parameters:
- `left`: Left DataFrame.
- `right`: Right DataFrame.
- `leftKeys`: Left join key column names.
- `rightKeys`: Right join key column names.
- `how`: Canonical join mode.
- `lIdx`: Left row indices.
- `rIdx`: Right row indices.

Returns: Materialized joined DataFrame.

### `dfJoinMulti`

```up
func dfJoinMulti(left: DataFrame, right: DataFrame, leftKeys: List<str>, rightKeys: List<str>, how: str) -> DataFrame
```

Perform a multi-key relational hash join supporting all 7 modes (inner, left, right, outer/full, semi, anti, cross).

Parameters:
- `left`: Left DataFrame.
- `right`: Right DataFrame.
- `leftKeys`: Left join key column names.
- `rightKeys`: Right join key column names (must match leftKeys length).
- `how`: Join mode ("inner", "left", "right", "outer", "full", "semi", "anti", or "cross").

Returns: Joined DataFrame with SQL/Polars null-join semantics (NULL != NULL) and exact 1:N / M:N cardinality.

### `dfJoinOn`

```up
func dfJoinOn(left: DataFrame, right: DataFrame, leftKey: str, rightKey: str, how: str) -> DataFrame
```

Perform a relational hash join between two DataFrames on distinct left and right key columns.

Parameters:
- `left`: Left DataFrame.
- `right`: Right DataFrame.
- `leftKey`: Join key column in left.
- `rightKey`: Join key column in right.
- `how`: Join mode: "inner", "left", "right", "outer"/"full", "semi", "anti", or "cross".

Returns: Joined DataFrame with "_right" suffix on colliding non-key column names.

### `dfJoin`

```up
func dfJoin(left: DataFrame, right: DataFrame, keyCol: str, how: str) -> DataFrame
```

Perform a relational hash join between two DataFrames sharing the same key column name.

Parameters:
- `left`: Left DataFrame.
- `right`: Right DataFrame.
- `keyCol`: Shared join key column name.
- `how`: Join mode: "inner", "left", "right", "outer"/"full", "semi", "anti", or "cross".

Returns: Joined DataFrame.

### `joinAsofMatchBucket`

```up
func joinAsofMatchBucket(lk: Series, lRows: List<int>, rk: Series, rRows: List<int>, direction: str, tolerance: float, outRIdx: List<int>) -> nil
```

Core two-pointer as-of matcher mapping sorted left row indices to closest sorted right row indices with tolerance.

Parameters:
- `lk`: Left key Series.
- `lRows`: Ordered left row indices (sorted ascending by lk).
- `rk`: Right key Series.
- `rRows`: Ordered right row indices (sorted ascending by rk).
- `direction`: Match direction: "backward" (<= left), "forward" (>= left), or "nearest".
- `tolerance`: Maximum allowed absolute difference (<= 0 disables tolerance check).
- `outRIdx`: Output right row indices array indexed by original left row index.

### `dfJoinAsofBy`

```up
func dfJoinAsofBy(left: DataFrame, right: DataFrame, keyCol: str, byCols: List<str>, direction: str, tolerance: float) -> DataFrame
```

Perform an ordered as-of join partitioned by exact equality on `byCols` with optional tolerance.

Parameters:
- `left`: Left DataFrame containing numeric or temporal keyCol.
- `right`: Right DataFrame containing numeric or temporal keyCol.
- `keyCol`: Shared numeric/Date/Timestamp ordering key column.
- `byCols`: Exact-match grouping columns (empty for unpartitioned as-of join).
- `direction`: Match direction: "backward" (<= left), "forward" (>= left), or "nearest".
- `tolerance`: Maximum allowed absolute key difference (<= 0 disables tolerance).

Returns: Left-aligned DataFrame (sorted by keyCol) enriched with matched right columns.

### `dfJoinAsofTolerance`

```up
func dfJoinAsofTolerance(left: DataFrame, right: DataFrame, keyCol: str, direction: str, tolerance: float) -> DataFrame
```

Perform an ordered as-of join with maximum distance tolerance (unlimited when tolerance <= 0).

Parameters:
- `left`: Left DataFrame containing numeric or temporal keyCol.
- `right`: Right DataFrame containing numeric or temporal keyCol.
- `keyCol`: Shared numeric/Date/Timestamp ordering key column.
- `direction`: Match direction: "backward" (<= left), "forward" (>= left), or "nearest".
- `tolerance`: Maximum allowed absolute key difference (<= 0 disables tolerance).

Returns: Left-aligned DataFrame enriched with matched right columns.

### `dfJoinAsof`

```up
func dfJoinAsof(left: DataFrame, right: DataFrame, keyCol: str, direction: str) -> DataFrame
```

Perform an ordered as-of join matching each numeric/temporal left key to the closest right key.

Parameters:
- `left`: Left DataFrame containing numeric or temporal keyCol.
- `right`: Right DataFrame containing numeric or temporal keyCol.
- `keyCol`: Shared numeric/Date/Timestamp ordering key column.
- `direction`: Match direction: "backward" (<= left), "forward" (>= left), or "nearest".

Returns: Left-aligned DataFrame enriched with matched right columns.

<a id="codec-schema"></a>
## Shared Schema Inference & Delimited Writer

Shared type inference, auto-promotion diagnostics, UTF-8 sanitization, BOM stripping, and RFC 4180 CSV/TSV formatting.

### `dataStripBom`

```up
func dataStripBom(text: str) -> str
```

Strip a leading UTF-8 Byte Order Mark (BOM, 0xEF 0xBB 0xBF) from a text string if present.

Parameters:
- `text`: Input UTF-8 string.

Returns: String without leading UTF-8 BOM.

### `dataSanitizeUtf8`

```up
func dataSanitizeUtf8(raw: str) -> str
```

Replace invalid UTF-8 byte sequences with the Unicode replacement character U+FFFD so malformed inputs never panic.

Parameters:
- `raw`: Input byte string.

Returns: Valid UTF-8 string.

### `dataFastTrim`

```up
func dataFastTrim(s: str) -> str
```

Trim surrounding ASCII whitespace only when leading or trailing whitespace is present.

Parameters:
- `s`: Input string.

Returns: Trimmed string (returns input unchanged when no outer whitespace exists).

### `dataIsNullToken`

```up
func dataIsNullToken(tok: str) -> bool
```

Check whether a raw cell token represents a missing/null value.

Parameters:
- `tok`: Raw cell string.

Returns: True when empty or a recognized null sentinel.

### `dataLooksInt`

```up
func dataLooksInt(s: str) -> bool
```

Check whether a trimmed string can be parsed as a base-10 integer.

Parameters:
- `s`: Trimmed candidate string.

Returns: True if valid signed integer syntax.

### `dataLooksFloat`

```up
func dataLooksFloat(s: str) -> bool
```

Check whether a trimmed string can be parsed as a decimal or scientific float.

Parameters:
- `s`: Trimmed candidate string.

Returns: True if valid floating-point syntax.

### `csvSliceIsNull`

```up
func csvSliceIsNull(p: Ptr, s: int, e: int) -> bool
```

Check whether a raw byte slice [s, e) represents a null token (empty or NA/NaN/null/None).

Parameters:
- `p`: Raw byte buffer pointer.
- `s`: Inclusive start byte offset.
- `e`: Exclusive end byte offset.

Returns: True if null sentinel.

### `csvSliceLooksInt`

```up
func csvSliceLooksInt(p: Ptr, s: int, e: int) -> bool
```

Check whether a raw byte slice [s, e) is a valid signed base-10 integer.

Parameters:
- `p`: Raw byte buffer pointer.
- `s`: Inclusive start offset.
- `e`: Exclusive end offset.

Returns: True if valid integer syntax.

### `csvSliceLooksFloat`

```up
func csvSliceLooksFloat(p: Ptr, s: int, e: int) -> bool
```

Check whether a raw byte slice [s, e) is a valid decimal or scientific float.

Parameters:
- `p`: Raw byte buffer pointer.
- `s`: Inclusive start offset.
- `e`: Exclusive end offset.

Returns: True if valid float syntax.

### `csvSliceLooksBool`

```up
func csvSliceLooksBool(p: Ptr, s: int, e: int) -> bool
```

Check whether a raw byte slice [s, e) is a boolean literal ("true" or "false", case-insensitive).

Parameters:
- `p`: Raw byte buffer pointer.
- `s`: Inclusive start offset.
- `e`: Exclusive end offset.

Returns: True if boolean literal.

### `csvSliceEq`

```up
func csvSliceEq(p: Ptr, s1: int, n1: int, s2: int, n2: int) -> bool
```

Compare two raw byte slices for exact byte equality.

Parameters:
- `p`: Raw byte buffer pointer.
- `s1`: Start of first slice.
- `n1`: Length of first slice.
- `s2`: Start of second slice.
- `n2`: Length of second slice.

Returns: True when byte sequences are identical.

### `buildInferredSeries`

```up
func buildInferredSeries(name: str, cells: List<str>) -> Series
```

Infer the narrowest dtype for a column of raw cell strings (automatic promotion: bool -> int -> float -> str; UTF-8 sanitized).

Parameters:
- `name`: Column header name.
- `cells`: Raw cell strings for each row.

Returns: Typed Series (bool, int, float, or str).

### `inferColumnDiagnostic`

```up
func inferColumnDiagnostic(cells: List<str>) -> str
```

Diagnose type-promotion decisions for a column of raw string cells (returns "null", "bool", "i64", "f64", or "str (mixed: ...)").

Parameters:
- `cells`: Raw cell strings.

Returns: Human-readable schema inference diagnostic string.

### `escapeDelimitedField`

```up
func escapeDelimitedField(field: str, sep: str) -> str
```

Escape a single field for RFC 4180 CSV/TSV output.

Parameters:
- `field`: Raw field string.
- `sep`: Field delimiter.

Returns: Escaped field string.

### `formatDelimited`

```up
func formatDelimited(df: DataFrame, sep: str) -> str
```

Serialize a DataFrame into delimited CSV or TSV text.

Parameters:
- `df`: Input DataFrame.
- `sep`: Field delimiter ("," or "\t").

Returns: Delimited string with trailing newline.

### `dfToCsv`

```up
func dfToCsv(df: DataFrame) -> str
```

Serialize a DataFrame to CSV text.

Parameters:
- `df`: Input DataFrame.

Returns: CSV string.

### `writeCsv`

```up
func writeCsv(path: str, df: DataFrame) -> nil
```

Write a DataFrame to a CSV file on disk.

Parameters:
- `path`: Output .csv path.
- `df`: DataFrame to write.

### `dfToTsv`

```up
func dfToTsv(df: DataFrame) -> str
```

Serialize a DataFrame to TSV text.

Parameters:
- `df`: Input DataFrame.

Returns: TSV string.

### `writeTsv`

```up
func writeTsv(path: str, df: DataFrame) -> nil
```

Write a DataFrame to a TSV file on disk.

Parameters:
- `path`: Output .tsv path.
- `df`: DataFrame to write.

<a id="codec-csv-rfc4180"></a>
## RFC 4180 Fallback & Streaming Readers

Quoted/multiline CSV parser plus bounded-memory streaming chunked CSV/JSONL readers with scan-level predicate pushdown.

### `splitDelimitedRecords`

```up
func splitDelimitedRecords(text: str) -> List<str>
```

Split RFC 4180 delimited text into logical records while preserving newlines inside double-quoted fields.

Parameters:
- `text`: Raw delimited text (leading UTF-8 BOM is stripped automatically).

Returns: Non-empty logical CSV/TSV record strings.

### `parseDelimitedLine`

```up
func parseDelimitedLine(line: str, sep: str) -> List<str>
```

Parse a single delimited RFC 4180 record line into fields (gracefully tolerates unclosed trailing quotes).

Parameters:
- `line`: Single text line without trailing newline.
- `sep`: Field delimiter character (for example "," or "\t").

Returns: List of unescaped field strings.

### `parseDelimitedRecordsWithHeaders`

```up
func parseDelimitedRecordsWithHeaders(headers: List<str>, records: List<str>, sep: str, keepCols: List<str>) -> DataFrame
```

Build a DataFrame from a list of pre-parsed header names and logical record strings using shared schema inference.

Parameters:
- `headers`: Ordered column header names.
- `records`: Logical data record lines (excluding header).
- `sep`: Field delimiter.
- `keepCols`: Optional subset of columns to materialize (empty means all).

Returns: Parsed DataFrame.

### `parseDelimitedLegacy`

```up
func parseDelimitedLegacy(text: str, sep: str) -> DataFrame
```

RFC 4180 fallback parser handling quoted fields, embedded newlines/delimiters, UTF-8 BOM, malformed quotes, and mixed types.

Parameters:
- `text`: Full delimited text payload.
- `sep`: Field separator ("," for CSV, "\t" for TSV).

Returns: Parsed DataFrame.

### `parseCsvOptions`

```up
func parseCsvOptions(text: str, sep: str, hasHeader: bool, skipRows: int) -> DataFrame
```

Parse delimited text with custom delimiter, optional header toggle, and leading row skipping.

Parameters:
- `text`: Raw delimited text payload.
- `sep`: Field delimiter string (for example "," or ";" or "\t").
- `hasHeader`: Treat the first unskipped row as column headers when true, otherwise generate c0..ck names.
- `skipRows`: Number of initial non-empty lines to skip before reading headers or data.

Returns: Parsed DataFrame.

### `readCsvChunked`

```up
func readCsvChunked(path: str, chunkRows: int, onChunk: (DataFrame) -> nil) -> int
```

Stream a CSV file in bounded row batches, invoking onChunk for each chunk DataFrame.

Parameters:
- `path`: Filesystem path to a .csv file.
- `chunkRows`: Maximum rows per chunk (>= 1).
- `onChunk`: Callback receiving each chunk DataFrame.

Returns: Total number of rows streamed across all chunks.

### `readJsonlChunked`

```up
func readJsonlChunked(path: str, chunkRows: int, onChunk: (DataFrame) -> nil) -> int
```

Stream a JSONL (NDJSON) file in bounded row batches, invoking onChunk for each chunk DataFrame.

Parameters:
- `path`: Filesystem path to a .jsonl file.
- `chunkRows`: Maximum lines per chunk (>= 1).
- `onChunk`: Callback receiving each chunk DataFrame.

Returns: Total number of rows streamed across all chunks.

### `readCsvScanPushed`

```up
func readCsvScanPushed(path: str, keepCols: List<str>, predOp: int, predCol: str, num1: float, num2: float, strVal: str, chunkRows: int, statsOut: List<int>) -> DataFrame
```

Stream a CSV file with scan-level projection and predicate pushdown in bounded chunks (populates statsOut [totalCols, decodedCols, rowsScanned, rowsKept]).

Parameters:
- `path`: CSV file path.
- `keepCols`: Optional projected column subset (empty means all columns).
- `predOp`: Scan filter kind (0=none, 1=gt, 2=ge, 3=lt, 4=le, 5=eq, 6=eqStr, 7=neStr, 8=notNull, 9=between).
- `predCol`: Target column name for pushed predicate.
- `num1`: First numeric bound.
- `num2`: Upper numeric bound for between.
- `strVal`: Target string value for string predicates.
- `chunkRows`: Bounded chunk size (>= 1).
- `statsOut`: 4-element int list filled with [totalCols, decodedCols, rowsScanned, rowsKept].

Returns: Filtered and projected DataFrame.

<a id="codec-csv-swar"></a>
## 64-Bit SWAR Parallel CSV/TSV Engine

Multi-threaded parallel range I/O and zero-copy 64-bit SWAR byte-slice CSV/TSV parsing with column projection pushdown.

### `csvCountLinesWorker`

```up
func csvCountLinesWorker(p: Ptr, start: int, end: int) -> int
```

Worker helper counting lines in a byte chunk [start, end) using pure branchless 64-bit SWAR (returns -1 if any quote byte '"' is seen).

Parameters:
- `p`: Raw CSV bytes pointer.
- `start`: Inclusive byte offset.
- `end`: Exclusive byte offset.

Returns: Newline/line count, or -1 if a quote byte is encountered.

### `csvPackKey64`

```up
func csvPackKey64(p: Ptr, s: int, n: int) -> int
```

Pack up to 8 bytes of a raw byte slice in little-endian order into a single int64 key matching readI64().

Parameters:
- `p`: Raw byte buffer pointer.
- `s`: Inclusive start offset.
- `n`: Byte length (1..8).

Returns: Packed little-endian 64-bit key.

### `csvHashKey64`

```up
func csvHashKey64(key64: int) -> int
```

Compute a fast 64-bit hash for a string slice using its packed 8-byte little-endian prefix key64.

Parameters:
- `key64`: Packed first min(sLen, 8) bytes of the string.

Returns: Mixed 64-bit hash value.

### `csvAdvanceDelim`

```up
func csvAdvanceDelim(p: Ptr, pos: int, end: int, ch: int, sepByte: int, isLast: bool) -> int
```

Advance past field delimiter or CRLF/LF line terminator, returning next byte position or -1 on format mismatch.

Parameters:
- `p`: Raw CSV bytes pointer.
- `pos`: Current byte offset at terminator byte ch.
- `end`: Exclusive chunk end offset.
- `ch`: Current terminator byte.
- `sepByte`: Delimiter byte.
- `isLast`: True when parsing the final column of a row.

Returns: Next byte offset, or -1 on error.

### `csvParseIntSlow`

```up
func csvParseIntSlow(p: Ptr, pos: int, end: int, sepByte: int, isLast: bool, row: int, dstPtr: Ptr) -> int
```

Slow fallback for integer CSV fields (negative, leading/trailing whitespace, >=8 digits, or EOF tail).

Parameters:
- `p`: Raw CSV bytes pointer.
- `pos`: Start byte offset.
- `end`: Exclusive chunk end offset.
- `sepByte`: Delimiter byte.
- `isLast`: True when final column of row.
- `row`: Output row index.
- `dstPtr`: Destination i64 array pointer.

Returns: Next byte offset or -1 on parse failure.

### `csvParseFloatSlow`

```up
func csvParseFloatSlow(p: Ptr, pos: int, end: int, sepByte: int, isLast: bool, row: int, dstPtr: Ptr) -> int
```

Slow fallback for float64 CSV fields (negative, scientific notation, >7 chars, whitespace, or EOF tail).

Parameters:
- `p`: Raw CSV bytes pointer.
- `pos`: Start byte offset.
- `end`: Exclusive chunk end offset.
- `sepByte`: Delimiter byte.
- `isLast`: True when final column of row.
- `row`: Output row index.
- `dstPtr`: Destination f64 array pointer.

Returns: Next byte offset or -1 on parse failure.

### `csvParseDictSlow`

```up
func csvParseDictSlow(p: Ptr, pos: int, end: int, sepByte: int, isLast: bool, row: int, dstPtr: Ptr, dTab: Ptr, dictMask: int) -> int
```

Slow fallback for dictionary string fields (>= 8 bytes or EOF tail).

Parameters:
- `p`: Raw CSV bytes pointer.
- `pos`: Start byte offset.
- `end`: Exclusive chunk end offset.
- `sepByte`: Delimiter byte.
- `isLast`: True when final column of row.
- `row`: Output row index.
- `dstPtr`: Destination u8 dictionary code pointer.
- `dTab`: Dictionary hash table pointer.
- `dictMask`: Hash table mask.

Returns: Next byte offset, -1 on parse failure, or -2 on unseen dictionary string.

### `csvParseChunkWorker`

```up
func csvParseChunkWorker(p: Ptr, start: int, end: int, safeEnd8: int, sepByte: int, nc: int, rowStart: int, pColDesc: Ptr, dictMask: int) -> int
```

Worker helper parsing an unquoted byte chunk [start, end) with zero-call inline 64-bit SWAR fast paths for int, float, and dict strings.

Parameters:
- `p`: Raw CSV bytes pointer.
- `start`: Inclusive chunk byte offset.
- `end`: Exclusive chunk byte offset.
- `safeEnd8`: Highest byte offset safe for readI64.
- `sepByte`: Delimiter ASCII byte.
- `nc`: Total column count.
- `rowStart`: Starting output row index for this chunk.
- `pColDesc`: Contiguous column descriptor array (nc * 24 bytes: [dtype:i64, dstPtr:Ptr, dTab:Ptr]).
- `dictMask`: Dictionary hash table capacity mask.

Returns: Number of rows parsed, or negative error code (-1=parse fail, -2=unseen dict string).

### `csvScanHeaderFast`

```up
func csvScanHeaderFast(p: Ptr, totalLen: int, sepByte: int, headersOut: List<str>) -> int
```

Scan the header row of an unquoted CSV/TSV buffer (returns dataStart offset, or -1 if quoted/empty).

Parameters:
- `p`: Raw bytes pointer.
- `totalLen`: Buffer length in bytes.
- `sepByte`: Delimiter byte.
- `headersOut`: Output list populated with trimmed header names.

Returns: Byte offset of first data row, or -1 to trigger RFC 4180 fallback.

### `csvSampleSchemaFast`

```up
func csvSampleSchemaFast(p: Ptr, dataStart: int, totalLen: int, sepByte: int, keepMask: List<bool>, dictTables: List<CMem>, dictPools: List<List<str>>, dictMask: int, colTypesOut: List<int>) -> bool
```

Sample up to 512 rows to infer dense column dtypes and seed low-cardinality string dictionaries.

Parameters:
- `p`: Raw CSV bytes pointer.
- `dataStart`: Byte offset of first data row.
- `totalLen`: Total buffer length.
- `sepByte`: Delimiter byte.
- `keepMask`: Column keep mask.
- `dictTables`: Pre-allocated dictionary hash tables.
- `dictPools`: Per-column string pools.
- `dictMask`: Dictionary hash table mask.
- `colTypesOut`: Output inferred dtype codes (-1 for skipped columns).

Returns: True when sample qualifies for zero-copy SWAR fast path.

### `parseDelimitedBytesFast`

```up
func parseDelimitedBytesFast(raw: Bytes, sep: str, keepCols: List<str>) -> DataFrame
```

Parallel zero-copy byte-slice delimited parser with optional column projection pushdown.

Parameters:
- `raw`: Raw CSV/TSV file bytes.
- `sep`: Field delimiter string ("," or "\t").
- `keepCols`: Optional subset of column names to materialize (empty means all columns).

Returns: Parsed DataFrame.

### `csvMaterializeFast`

```up
func csvMaterializeFast(raw: Bytes, sep: str, headers: List<str>, keepCols: List<str>, colTypes: List<int>, dictTables: List<CMem>, dictPools: List<List<str>>, dictMask: int, cStarts: List<int>, cEnds: List<int>, rowOffs: List<int>, totalRows: int) -> DataFrame
```

Allocate final typed column buffers, execute parallel SWAR chunk workers, and assemble the DataFrame.

Parameters:
- `raw`: Raw CSV/TSV bytes.
- `sep`: Field separator (used only on rare fallback).
- `headers`: Parsed column header names.
- `keepCols`: Optional projected column order.
- `colTypes`: Per-column inferred dtypes (-1 for skipped).
- `dictTables`: Per-column dictionary hash tables.
- `dictPools`: Per-column string pools.
- `dictMask`: Dictionary hash mask.
- `cStarts`: Chunk start offsets.
- `cEnds`: Chunk end offsets.
- `rowOffs`: Starting row index per chunk.
- `totalRows`: Exact total data row count.

Returns: Materialized DataFrame.

### `parseDelimited`

```up
func parseDelimited(text: str, sep: str) -> DataFrame
```

Parse delimited text (CSV or TSV) with a header row and automatic column type inference.

Parameters:
- `text`: Full delimited text payload.
- `sep`: Field separator ("," for CSV, "\t" for TSV).

Returns: Parsed DataFrame.

### `parseCsv`

```up
func parseCsv(text: str) -> DataFrame
```

Parse RFC 4180 CSV text into a typed DataFrame.

Parameters:
- `text`: CSV string with header row.

Returns: Parsed DataFrame.

### `csvReadRangeWorker`

```up
func csvReadRangeWorker(path: str, off: int, length: int, pDst: Ptr) -> int
```

Worker helper reading a byte range [off, off + length) from disk in parallel into a shared destination buffer.

Parameters:
- `path`: Filesystem path to read.
- `off`: Starting byte offset in file.
- `length`: Number of bytes to read.
- `pDst`: Destination buffer pointer.

Returns: Number of bytes read.

### `readFileBytesParallel`

```up
func readFileBytesParallel(path: str) -> Bytes
```

Read a file from disk into a Bytes buffer using parallel range reads across worker threads for large files.

Parameters:
- `path`: Filesystem path to read.

Returns: Full file contents as Bytes.

### `readCsv`

```up
func readCsv(path: str) -> DataFrame
```

Read and parse a CSV file from disk into a typed DataFrame using parallel I/O and 64-bit SWAR byte-slice parsing.

Parameters:
- `path`: Filesystem path to a .csv file.

Returns: Parsed DataFrame.

### `readCsvProjected`

```up
func readCsvProjected(path: str, columns: List<str>) -> DataFrame
```

Read and parse only a projected subset of columns from a CSV file (projection pushdown).

Parameters:
- `path`: Filesystem path to a .csv file.
- `columns`: Ordered list of column names to parse and materialize.

Returns: Projected DataFrame.

### `dfParseTsv`

```up
func dfParseTsv(text: str) -> DataFrame
```

Parse TSV (tab-separated) text into a typed DataFrame.

Parameters:
- `text`: TSV string with header row.

Returns: Parsed DataFrame.

### `readTsv`

```up
func readTsv(path: str) -> DataFrame
```

Read and parse a TSV file from disk into a typed DataFrame.

Parameters:
- `path`: Filesystem path to a .tsv file.

Returns: Parsed DataFrame.

<a id="codec-structured"></a>
## JSON, JSONL, TOML, YAML & XLSX Codecs

Structured document and spreadsheet codecs with BOM stripping, malformed-line tolerance, and ZIP magic guards.

### `dataEscapeJson`

```up
func dataEscapeJson(s: str) -> str
```

Escape a string for safe JSON output.

Parameters:
- `s`: Raw string.

Returns: JSON-escaped inner string (without surrounding quotes).

### `dataJsonScalarCell`

```up
func dataJsonScalarCell(v: Json) -> str
```

Convert a single scalar Json value into a string cell suitable for type inference.

Parameters:
- `v`: Parsed Json value.

Returns: Normalized cell string (empty string for null or unsupported composite values).

### `dfFromJsonObjects`

```up
func dfFromJsonObjects(rows: List<Json>) -> DataFrame
```

Materialize a list of JSON row objects into a typed DataFrame with unified column discovery.

Parameters:
- `rows`: List of Json values (non-object entries are skipped safely).

Returns: Typed DataFrame (or empty DataFrame when no valid object rows exist).

### `dfToJsonNode`

```up
func dfToJsonNode(df: DataFrame) -> Json
```

Convert a DataFrame into a Json array of row objects for structured serialization.

Parameters:
- `df`: Input DataFrame.

Returns: Json array containing one object per row.

### `dfFromStructuredDoc`

```up
func dfFromStructuredDoc(root: Json) -> DataFrame
```

Extract tabular rows from a parsed structured document (array of objects, table-keyed object, or single flat object).

Parameters:
- `root`: Root parsed Json node (from JSON, TOML, or YAML).

Returns: Typed DataFrame.

### `parseJson`

```up
func parseJson(text: str) -> DataFrame
```

Parse a JSON array of row objects (or single object) into a typed DataFrame.

Parameters:
- `text`: JSON text containing an array of JSON objects (UTF-8 BOM is stripped automatically).

Returns: Parsed DataFrame (empty DataFrame on empty or invalid JSON).

### `readJson`

```up
func readJson(path: str) -> DataFrame
```

Read and parse a JSON array file from disk into a typed DataFrame.

Parameters:
- `path`: Filesystem path to a .json file.

Returns: Parsed DataFrame.

### `dfToJson`

```up
func dfToJson(df: DataFrame) -> str
```

Serialize a DataFrame to a JSON array of row objects.

Parameters:
- `df`: Input DataFrame.

Returns: JSON string.

### `writeJson`

```up
func writeJson(path: str, df: DataFrame) -> nil
```

Write a DataFrame to disk as a JSON array of row objects.

Parameters:
- `path`: Destination .json file path.
- `df`: DataFrame to write.

### `dfToJsonl`

```up
func dfToJsonl(df: DataFrame) -> str
```

Serialize a DataFrame to newline-delimited JSON (JSONL / NDJSON).

Parameters:
- `df`: Input DataFrame.

Returns: JSONL string.

### `parseJsonl`

```up
func parseJsonl(text: str) -> DataFrame
```

Parse a JSONL (newline-delimited JSON objects) payload into a typed DataFrame, safely skipping blank or malformed lines.

Parameters:
- `text`: JSONL text with one JSON object per line (UTF-8 BOM is stripped automatically).

Returns: Parsed DataFrame.

### `readJsonl`

```up
func readJsonl(path: str) -> DataFrame
```

Read a JSONL file from disk into a typed DataFrame.

Parameters:
- `path`: Filesystem path to a .jsonl file.

Returns: Parsed DataFrame.

### `writeJsonl`

```up
func writeJsonl(path: str, df: DataFrame) -> nil
```

Write a DataFrame to a JSONL file on disk.

Parameters:
- `path`: Output .jsonl path.
- `df`: DataFrame to write.

### `parseToml`

```up
func parseToml(text: str) -> DataFrame
```

Parse TOML tabular data (`[[rows]]` array-of-tables, first array-of-tables key, or flat document) into a typed DataFrame.

Parameters:
- `text`: TOML document string.

Returns: Parsed DataFrame (empty DataFrame on empty or malformed TOML).

### `readToml`

```up
func readToml(path: str) -> DataFrame
```

Read and parse a TOML file from disk into a typed DataFrame.

Parameters:
- `path`: Filesystem path to a .toml file.

Returns: Parsed DataFrame.

### `dfToToml`

```up
func dfToToml(df: DataFrame) -> str
```

Serialize a DataFrame into TOML format as a `[[rows]]` array-of-tables document.

Parameters:
- `df`: Input DataFrame.

Returns: TOML string.

### `writeToml`

```up
func writeToml(path: str, df: DataFrame) -> nil
```

Write a DataFrame to a TOML file on disk.

Parameters:
- `path`: Output .toml file path.
- `df`: DataFrame to write.

### `parseYaml`

```up
func parseYaml(text: str) -> DataFrame
```

Parse YAML tabular data (top-level sequence of mappings, `rows:` sequence, or flat mapping) into a typed DataFrame.

Parameters:
- `text`: YAML document string.

Returns: Parsed DataFrame (empty DataFrame on empty or malformed YAML).

### `readYaml`

```up
func readYaml(path: str) -> DataFrame
```

Read and parse a YAML file from disk into a typed DataFrame.

Parameters:
- `path`: Filesystem path to a .yaml or .yml file.

Returns: Parsed DataFrame.

### `dfToYaml`

```up
func dfToYaml(df: DataFrame) -> str
```

Serialize a DataFrame into YAML format as a sequence of row mappings.

Parameters:
- `df`: Input DataFrame.

Returns: YAML string.

### `writeYaml`

```up
func writeYaml(path: str, df: DataFrame) -> nil
```

Write a DataFrame to a YAML file on disk.

Parameters:
- `path`: Output .yaml file path.
- `df`: DataFrame to write.

### `dataHasZipMagic`

```up
func dataHasZipMagic(data: Bytes) -> bool
```

Check whether raw bytes start with a valid ZIP/XLSX local file header signature ("PK\x03\x04").

Parameters:
- `data`: Candidate binary payload.

Returns: True when payload starts with ZIP signature bytes.

### `xlsxSheetNames`

```up
func xlsxSheetNames(data: Bytes) -> List<str>
```

List worksheet names in an XLSX binary payload (returns an empty list on invalid or empty bytes).

Parameters:
- `data`: Raw .xlsx file Bytes.

Returns: Ordered list of worksheet names.

### `parseXlsx`

```up
func parseXlsx(data: Bytes, sheetName: str) -> DataFrame
```

Parse a worksheet from XLSX binary bytes into a typed DataFrame (uses first sheet when sheetName is empty).

Parameters:
- `data`: Raw .xlsx file Bytes.
- `sheetName`: Target worksheet name ("" selects the first available sheet).

Returns: Parsed DataFrame (empty DataFrame on invalid bytes, missing sheet, or empty sheet).

### `readXlsx`

```up
func readXlsx(path: str, sheetName: str) -> DataFrame
```

Read and parse a worksheet from an .xlsx file on disk into a typed DataFrame.

Parameters:
- `path`: Filesystem path to an .xlsx file.
- `sheetName`: Target worksheet name ("" selects the first sheet).

Returns: Parsed DataFrame.

### `encodeXlsx`

```up
func encodeXlsx(df: DataFrame, sheetName: str) -> Bytes
```

Encode a DataFrame into an XLSX binary workbook containing a single worksheet.

Parameters:
- `df`: Input DataFrame.
- `sheetName`: Output worksheet name (defaults to "Sheet1" when empty).

Returns: Encoded .xlsx Bytes payload.

### `writeXlsx`

```up
func writeXlsx(path: str, df: DataFrame, sheetName: str) -> nil
```

Write a DataFrame to an .xlsx spreadsheet file on disk.

Parameters:
- `path`: Destination .xlsx file path.
- `df`: DataFrame to write.
- `sheetName`: Worksheet name (defaults to "Sheet1" when empty).

<a id="codec-updf"></a>
## UPDF Binary Columnar Codec

Parallel row-group striped LZ4 + xxhash64 `.updf` v3/v2 containers with temporal types, projection pushdown, and v1 compatibility.

### `updfWriteBitmap`

```up
func updfWriteBitmap(pb: Ptr, col: Series, nr: int, bitmapBytes: int) -> nil
```

Pack a Series validity bitmap into the first bitmapBytes bytes of pb.

Parameters:
- `pb`: Destination byte buffer pointer.
- `col`: Source Series with !allValid.
- `nr`: Row count.
- `bitmapBytes`: Number of bitmap bytes ((nr + 7) / 8).

### `updfReadBitmap`

```up
func updfReadBitmap(pr: Ptr, nr: int, pNullDst: Ptr) -> int
```

Unpack a validity bitmap from pr into a List<bool> pointer.

Parameters:
- `pr`: Source byte pointer.
- `nr`: Row count.
- `pNullDst`: Destination List<bool> pointer.

Returns: Number of bitmap bytes consumed.

### `updfDecodeNumericWorker`

```up
func updfDecodeNumericWorker(pFile: Ptr, colOff: int, compLen: int, expectedHash: int, kind: int, hasNulls: int, codeWidth: int, nr: int, pValDst: Ptr, pNullDst: Ptr, pExtraOut: Ptr) -> int
```

Worker helper verifying xxhash64, LZ4-decompressing, and unpacking a single UPDF v2 numeric/bool/temporal column block.

Parameters:
- `pFile`: Raw file pointer.
- `colOff`: Byte offset of compressed column block.
- `compLen`: Compressed byte length.
- `expectedHash`: Expected xxhash64 of compressed block.
- `kind`: Column storage tag (0=f64, 1=i64, 3=bool, 4=str_dict, 5=i32_packed, 6=date, 7=timestamp, 8=duration).
- `hasNulls`: 1 when validity bitmap precedes values, 0 otherwise.
- `codeWidth`: Code width (1 or 4) for str_dict columns.
- `nr`: Row count.
- `pValDst`: Destination buffer pointer for column values (or codes).
- `pNullDst`: Destination List<bool> pointer when hasNulls == 1.
- `pExtraOut`: Optional single-i64 pointer receiving tzOffsetSec for timestamp columns.

Returns: 1 on success, negative error code on hash mismatch or corruption.

### `updfPackColumn`

```up
func updfPackColumn(col: Series, outMeta: Ptr) -> Bytes
```

Encode a single Series column into an uncompressed UPDF v2 column block.

Parameters:
- `col`: Source Series.
- `outMeta`: Pointer to 3 int64 metadata slots: [0]=kind, [1]=hasNulls, [2]=codeWidth.

Returns: Uncompressed column block Bytes.

### `updfDecodeStripeWorker`

```up
func updfDecodeStripeWorker(pFile: Ptr, stripeOff: int, stripeLen: int, expectedHash: int, rowStart: int, rowCount: int, nc: int, pColDesc: Ptr) -> int
```

Worker helper verifying xxhash64, LZ4-decompressing a single stripe payload, and unpacking selected columns.

Parameters:
- `pFile`: Raw file pointer.
- `stripeOff`: Byte offset of stripe payload in file.
- `stripeLen`: Total byte length of stripe payload.
- `expectedHash`: Expected xxhash64 of stripe payload.
- `rowStart`: Starting global row index of this stripe.
- `rowCount`: Number of rows in this stripe.
- `nc`: Column count.
- `pColDesc`: Column descriptor array (nc * 24 bytes: [kind:i64, codeWidth:i64, pDst:Ptr]; negative kind skips column).

Returns: 1 on success, negative on checksum mismatch.

### `updfPackStripe`

```up
func updfPackStripe(df: DataFrame, kinds: List<int>, codeWs: List<int>, r0: int, cnt: int) -> Bytes
```

Pack a single row-group stripe [r0, r0+cnt) of a dense DataFrame and LZ4-compress it.

Parameters:
- `df`: Input dense DataFrame.
- `kinds`: Per-column UPDF v3 storage kind tags.
- `codeWs`: Per-column dict code widths.
- `r0`: Starting row index.
- `cnt`: Number of rows in stripe.

Returns: LZ4-compressed stripe payload Bytes.

### `encodeUpdfStriped`

```up
func encodeUpdfStriped(df: DataFrame) -> Bytes
```

Encode a large dense DataFrame into UPDF v3 striped parallel columnar format ("UPD3").

Parameters:
- `df`: Input DataFrame (nr >= 32768, all dense non-null basic columns).

Returns: Encoded UPDF v3 Bytes.

### `decodeUpdfStripedProjected`

```up
func decodeUpdfStripedProjected(data: Bytes, keepCols: List<str>) -> DataFrame
```

Decode a UPDF v3 ("UPD3") striped parallel columnar container with optional column projection pushdown.

Parameters:
- `data`: Binary .updf payload starting with "UPD3".
- `keepCols`: Optional subset of column names to materialize (empty means all columns).

Returns: Decoded DataFrame.

### `updfDecodeStrCol`

```up
func updfDecodeStrCol(name: str, p: Ptr, colOff: int, compLen: int, expectedHash: int, kind: int, hasNulls: int, codeW: int, nr: int) -> Series
```

Decode a single UPDF v2 string or dictionary-string column block with checksum verification.

Parameters:
- `name`: Column name.
- `p`: Raw file pointer.
- `colOff`: Block offset.
- `compLen`: Compressed length.
- `expectedHash`: Expected xxhash64 checksum.
- `kind`: 2 for raw string, 4 for dict string.
- `hasNulls`: 1 if validity bitmap present.
- `codeW`: Dictionary code width (1 or 4).
- `nr`: Row count.

Returns: Decoded string Series.

### `decodeUpdfV2Projected`

```up
func decodeUpdfV2Projected(data: Bytes, keepCols: List<str>) -> DataFrame
```

Decode a UPDF v2 ("UPD2") container with true column projection pushdown (skips LZ4 decompression of skipped columns).

Parameters:
- `data`: Binary .updf v2 payload.
- `keepCols`: Optional column names to decode (empty decodes all columns).

Returns: Decoded DataFrame.

### `encodeUpdf`

```up
func encodeUpdf(df: DataFrame) -> Bytes
```

Encode a DataFrame into a native binary columnar .updf container (uses striped parallel UPDF v3 for large dense tables, UPDF v2 otherwise).

Parameters:
- `df`: Input DataFrame.

Returns: Binary .updf payload as Bytes.

### `decodeUpdfProjected`

```up
func decodeUpdfProjected(data: Bytes, columns: List<str>) -> DataFrame
```

Decode a UPDF v1/v2/v3 binary container with optional column projection pushdown.

Parameters:
- `data`: Binary .updf payload.
- `columns`: Optional list of column names to decode (empty decodes all columns).

Returns: Decoded DataFrame.

### `decodeUpdf`

```up
func decodeUpdf(data: Bytes) -> DataFrame
```

Decode a UPDF v1/v2/v3 binary container back into a typed DataFrame with integrity verification.

Parameters:
- `data`: Binary .updf payload.

Returns: Decoded DataFrame.

### `writeUpdf`

```up
func writeUpdf(path: str, df: DataFrame) -> nil
```

Write a DataFrame to a compressed UPDF file on disk.

Parameters:
- `path`: Output .updf file path.
- `df`: DataFrame to persist.

### `readUpdf`

```up
func readUpdf(path: str) -> DataFrame
```

Read and verify a compressed .updf file from disk.

Parameters:
- `path`: Input .updf file path.

Returns: Decoded DataFrame.

### `readUpdfProjected`

```up
func readUpdfProjected(path: str, columns: List<str>) -> DataFrame
```

Read and verify only a projected subset of columns from a .updf file on disk (projection pushdown).

Parameters:
- `path`: Input .updf file path.
- `columns`: Ordered list of column names to materialize.

Returns: Projected DataFrame.

<a id="codec-parquet-thrift"></a>
## Parquet Thrift Compact & RLE Codec

Apache Thrift Compact Protocol wire encoder/decoder, RLE/BitPacked hybrid codec, and Snappy/Zstd/Gzip page compression.

### `PqBuf`

```up
class PqBuf
```

Growable little-endian byte buffer for Thrift Compact Protocol and Parquet page encoding, backed by native `ByteBuf`.

Fields:
- `buf: ByteBuf`

### `PqBuf.init`

```up
func PqBuf.init(initCap: int) -> PqBuf
```

Initialize a growable PqBuf with an initial byte capacity.

Parameters:
- `initCap`: Initial allocation size in bytes.

### `PqBuf.len`

```up
func PqBuf.len() -> int
```

Return the current number of written bytes.

Returns: Written byte length.

### `PqBuf.writeU8`

```up
func PqBuf.writeU8(b: int) -> nil
```

Append a single unsigned byte.

Parameters:
- `b`: Byte value in [0, 255].

### `PqBuf.writeI32Le`

```up
func PqBuf.writeI32Le(v: int) -> nil
```

Append a 32-bit little-endian integer.

Parameters:
- `v`: 32-bit integer.

### `PqBuf.writeI64Le`

```up
func PqBuf.writeI64Le(v: int) -> nil
```

Append a 64-bit little-endian integer.

Parameters:
- `v`: 64-bit integer.

### `PqBuf.writeF64Le`

```up
func PqBuf.writeF64Le(v: float) -> nil
```

Append a 64-bit IEEE-754 little-endian float.

Parameters:
- `v`: Float64 value.

### `PqBuf.writeBytes`

```up
func PqBuf.writeBytes(src: Bytes) -> nil
```

Append raw bytes from src.

Parameters:
- `src`: Source Bytes buffer.

### `PqBuf.writeStrRaw`

```up
func PqBuf.writeStrRaw(s: str) -> nil
```

Append raw UTF-8 string bytes without length prefix.

Parameters:
- `s`: Source string.

### `PqBuf.writeUVarint`

```up
func PqBuf.writeUVarint(v: int) -> nil
```

Append an unsigned LEB128 varint (supports non-negative 64-bit integers).

Parameters:
- `v`: Non-negative integer.

### `PqBuf.writeZigZag`

```up
func PqBuf.writeZigZag(v: int) -> nil
```

Append a ZigZag-encoded signed varint (Thrift Compact i32/i64).

Parameters:
- `v`: Signed integer.

### `PqBuf.writeFieldHeader`

```up
func PqBuf.writeFieldHeader(lastId: int, fieldId: int, typeTag: int) -> int
```

Write a Thrift Compact Protocol field header and return the new fieldId.

Parameters:
- `lastId`: Previous field ID in this struct (0 at struct start).
- `fieldId`: Target field ID (> lastId).
- `typeTag`: Compact type nibble (1..12).

Returns: Updated lastId (fieldId).

### `PqBuf.writeListHeader`

```up
func PqBuf.writeListHeader(elemType: int, count: int) -> nil
```

Write a Thrift Compact list header (elemType nibble and element count).

Parameters:
- `elemType`: Compact type nibble of list elements.
- `count`: Number of elements in the list.

### `PqBuf.writeTString`

```up
func PqBuf.writeTString(s: str) -> nil
```

Write a Thrift Compact length-prefixed UTF-8 string/binary payload.

Parameters:
- `s`: String value.

### `PqBuf.toBytes`

```up
func PqBuf.toBytes() -> Bytes
```

Finalize and trim to exact written byte length.

Returns: Exact-sized Bytes slice.

### `TCompReader`

```up
class TCompReader
```

Cursor reader for Apache Thrift Compact Protocol over a raw Bytes pointer.

Fields:
- `p: Ptr`
- `end: int`
- `pos: int`

### `TCompReader.init`

```up
func TCompReader.init(p: Ptr, start: int, end: int) -> TCompReader
```

Create a Thrift Compact Protocol reader over [start, end) of p.

Parameters:
- `p`: Raw byte buffer pointer.
- `start`: Start byte offset.
- `end`: Exclusive end byte offset.

### `TCompReader.readU8`

```up
func TCompReader.readU8() -> int
```

Read a single unsigned byte.

Returns: Byte value in [0, 255].

### `TCompReader.readUVarint`

```up
func TCompReader.readUVarint() -> int
```

Read an unsigned LEB128 varint.

Returns: Decoded integer value.

### `TCompReader.readZigZag`

```up
func TCompReader.readZigZag() -> int
```

Read a ZigZag-encoded signed varint.

Returns: Decoded signed integer.

### `TCompReader.readTString`

```up
func TCompReader.readTString() -> str
```

Read a length-prefixed UTF-8 string.

Returns: Decoded string.

### `TCompReader.readFieldHeader`

```up
func TCompReader.readFieldHeader(lastId: int) -> List<int>
```

Read the next field header in a Thrift Compact struct; returns [fieldId, typeTag] ([0, 0] on STOP byte).

Parameters:
- `lastId`: Previous field ID in the current struct.

Returns: 2-element list [fieldId, typeTag].

### `TCompReader.readListHeader`

```up
func TCompReader.readListHeader() -> List<int>
```

Read a Thrift Compact list header, returning [elemTypeTag, count].

Returns: 2-element list [elemTypeTag, count].

### `TCompReader.skipValue`

```up
func TCompReader.skipValue(typeTag: int) -> nil
```

Skip any Thrift Compact value of the given typeTag recursively so unknown metadata fields are safely ignored.

Parameters:
- `typeTag`: Compact type nibble (1..12).

### `pqEncodeRleBoolLevels`

```up
func pqEncodeRleBoolLevels(valid: List<bool>) -> Bytes
```

Encode a sequence of 1-bit definition levels (0 or 1) using Parquet RLE/BitPacked hybrid encoding (returns payload without 4-byte length prefix).

Parameters:
- `valid`: Validity bitmap (true=1, false=0).

Returns: RLE-encoded definition level bytes.

### `pqDecodeRleHybrid`

```up
func pqDecodeRleHybrid(p: Ptr, start: int, end: int, bitWidth: int, count: int) -> List<int>
```

Decode count integers from a Parquet RLE/BitPacked hybrid stream of bitWidth bits starting at [start, end) of p.

Parameters:
- `p`: Raw byte pointer.
- `start`: Start byte offset of hybrid stream.
- `end`: Exclusive end byte offset.
- `bitWidth`: Bit width per value (0..32).
- `count`: Exact number of values to decode.

Returns: Decoded integer list of length count.

### `pqCompressPage`

```up
func pqCompressPage(raw: Bytes, codec: int) -> Bytes
```

Compress a Parquet page payload using codec code (0=UNCOMPRESSED, 1=SNAPPY, 2=GZIP, 6=ZSTD).

Parameters:
- `raw`: Uncompressed page bytes.
- `codec`: Parquet CompressionCodec enum value.

Returns: Compressed page bytes.

### `pqDecompressPage`

```up
func pqDecompressPage(comp: Bytes, codec: int, maxUncompressed: int = 0) -> Bytes
```

Decompress a Parquet page payload using codec code (0=UNCOMPRESSED, 1=SNAPPY, 2=GZIP, 6=ZSTD).

Parameters:
- `comp`: Compressed page bytes.
- `codec`: Parquet CompressionCodec enum value.
- `maxUncompressed`: Optional maximum decompressed byte cap (0 defaults to a bounded 256 MiB ceiling).

Returns: Uncompressed page bytes.

<a id="codec-parquet"></a>
## Apache Parquet Reader & Writer

Interoperable Apache Parquet v1/v2 reader & writer (Uncompressed/Snappy/Gzip/Zstd, PLAIN/RLE_DICTIONARY, column pruning).

### `PqSchemaCol`

```up
class PqSchemaCol
```

Parsed Parquet schema element describing one leaf column.

Fields:
- `name: str`
- `physType: int`
- `repType: int`
- `convType: int`

### `PqSchemaCol.init`

```up
func PqSchemaCol.init(name: str, physType: int, repType: int, convType: int) -> PqSchemaCol
```

Construct a Parquet leaf column descriptor.

Parameters:
- `name`: Column name.
- `physType`: Parquet Physical Type (0=BOOL, 1=INT32, 2=INT64, 4=FLOAT, 5=DOUBLE, 6=BYTE_ARRAY).
- `repType`: FieldRepetitionType (0=REQUIRED, 1=OPTIONAL, 2=REPEATED).
- `convType`: ConvertedType (-1=none, 0=UTF8, 6=DATE, 9=TIMESTAMP_MILLIS, 10=TIMESTAMP_MICROS).

### `PqColChunk`

```up
class PqColChunk
```

Parsed Parquet ColumnChunk metadata from FileMetaData.

Fields:
- `colName: str`
- `physType: int`
- `codec: int`
- `numValues: int`
- `totalCompSize: int`
- `dataPageOff: int`
- `dictPageOff: int`

### `PqColChunk.init`

```up
func PqColChunk.init(colName: str, physType: int, codec: int, numValues: int, totalCompSize: int, dataPageOff: int, dictPageOff: int) -> PqColChunk
```

Construct a Parquet column chunk descriptor.

Parameters:
- `colName`: Leaf column name.
- `physType`: Physical type code.
- `codec`: Compression codec code.
- `numValues`: Total value count in chunk.
- `totalCompSize`: Compressed chunk size in bytes.
- `dataPageOff`: Byte offset of first data page.
- `dictPageOff`: Byte offset of dictionary page (-1 if absent).

### `pqCodecFromName`

```up
func pqCodecFromName(compression: str) -> int
```

Resolve Parquet CompressionCodec integer code from a user string ("uncompressed", "snappy", "gzip", "zstd").

Parameters:
- `compression`: Compression codec name.

Returns: Parquet enum integer code.

### `pqEncodePlainValues`

```up
func pqEncodePlainValues(col: Series) -> Bytes
```

Encode non-null values of a Series into a Parquet PLAIN-encoded value buffer.

Parameters:
- `col`: Source Series.

Returns: Uncompressed PLAIN value bytes.

### `pqEncodeDataPageHeader`

```up
func pqEncodeDataPageHeader(numValues: int, uncompSize: int, compSize: int) -> Bytes
```

Encode a Parquet DATA_PAGE v1 PageHeader struct using Thrift Compact Protocol.

Parameters:
- `numValues`: Total value count including nulls.
- `uncompSize`: Uncompressed page payload size in bytes.
- `compSize`: Compressed page payload size in bytes.

Returns: Serialized Thrift Compact PageHeader bytes.

### `pqEncodeFooter`

```up
func pqEncodeFooter(df: DataFrame, codec: int, colOffsets: List<int>, colUncompSizes: List<int>, colCompSizes: List<int>) -> Bytes
```

Serialize a complete Parquet FileMetaData footer struct using Thrift Compact Protocol.

Parameters:
- `df`: Source DataFrame.
- `codec`: Parquet CompressionCodec enum value.
- `colOffsets`: Starting byte offset of each ColumnChunk page.
- `colUncompSizes`: Uncompressed total size of each ColumnChunk.
- `colCompSizes`: Compressed total size of each ColumnChunk.

Returns: Serialized FileMetaData Thrift bytes.

### `encodeParquet`

```up
func encodeParquet(df: DataFrame, compression: str) -> Bytes
```

Encode a DataFrame into standard Apache Parquet binary format interoperable with Polars, PyArrow, and DuckDB.

Parameters:
- `df`: Input DataFrame.
- `compression`: Compression codec: "uncompressed", "snappy" (default), "gzip", or "zstd".

Returns: Encoded Apache Parquet Bytes.

### `pqReadSchemaElem`

```up
func pqReadSchemaElem(r: TCompReader) -> PqSchemaCol
```

Parse a Parquet SchemaElement struct from TCompReader (handles both ConvertedType and Parquet 2.x LogicalType).

Parameters:
- `r`: Thrift Compact reader positioned at struct start.

Returns: Parsed PqSchemaCol (physType == -1 for non-leaf group nodes).

### `pqReadColChunk`

```up
func pqReadColChunk(r: TCompReader) -> PqColChunk
```

Parse a Parquet ColumnChunk struct from TCompReader.

Parameters:
- `r`: Thrift Compact reader positioned at struct start.

Returns: Parsed PqColChunk descriptor.

### `pqReadPageHeader`

```up
func pqReadPageHeader(p: Ptr, pos: int, end: int) -> List<int>
```

Decode a single Parquet PageHeader at offset pos in p, returning [pageType, uncompSz, compSz, numVals, encoding, defByteLen, repByteLen, isComp, bodyPos].

Parameters:
- `p`: Raw file bytes pointer.
- `pos`: Start offset of PageHeader.
- `end`: Exclusive buffer end.

Returns: 9-element list of parsed header metadata and page body start offset.

### `pqDecodePlainChunk`

```up
func pqDecodePlainChunk(p: Ptr, pos: int, end: int, physType: int, nValid: int, fOut: List<float>, iOut: List<int>, sOut: List<str>, bOut: List<bool>) -> nil
```

Decode PLAIN physical values from [pos, end) into typed lists (appends nValid entries).

Parameters:
- `p`: Uncompressed value pointer.
- `pos`: Start byte offset.
- `end`: Exclusive byte end.
- `physType`: Parquet physical type code.
- `nValid`: Number of non-null values to read.
- `fOut`: Output float list.
- `iOut`: Output int list.
- `sOut`: Output string list.
- `bOut`: Output bool list.

### `pqDecodeColumnChunk`

```up
func pqDecodeColumnChunk(pFile: Ptr, fileLen: int, sc: PqSchemaCol, chunk: PqColChunk, fVals: List<float>, iVals: List<int>, sVals: List<str>, bVals: List<bool>, validOut: List<bool>) -> nil
```

Decode all pages of one Parquet ColumnChunk across a single row group into typed output buffers.

Parameters:
- `pFile`: Raw file pointer.
- `fileLen`: Total file length.
- `sc`: Schema column descriptor.
- `chunk`: ColumnChunk metadata.
- `fVals`: Destination float list (aligned with rows).
- `iVals`: Destination int list.
- `sVals`: Destination string list.
- `bVals`: Destination bool list.
- `validOut`: Destination validity mask list.

### `decodeParquetProjected`

```up
func decodeParquetProjected(raw: Bytes, columns: List<str>) -> DataFrame
```

Decode an Apache Parquet file payload with true column projection pushdown (skips decoding/decompressing unrequested columns).

Parameters:
- `raw`: Raw Apache Parquet file bytes.
- `columns`: Optional list of column names to materialize (empty decodes all columns).

Returns: Decoded DataFrame preserving int64, float64, bool, UTF-8 string, Date, and Timestamp types.

### `decodeParquet`

```up
func decodeParquet(raw: Bytes) -> DataFrame
```

Decode an Apache Parquet binary buffer into a typed DataFrame.

Parameters:
- `raw`: Raw Apache Parquet file bytes.

Returns: Decoded DataFrame.

### `writeParquet`

```up
func writeParquet(path: str, df: DataFrame, compression: str) -> nil
```

Write a DataFrame to an Apache Parquet file on disk.

Parameters:
- `path`: Output .parquet path.
- `df`: DataFrame to persist.
- `compression`: Compression codec ("uncompressed", "snappy", "gzip", or "zstd").

### `readParquet`

```up
func readParquet(path: str) -> DataFrame
```

Read an Apache Parquet file from disk into a typed DataFrame.

Parameters:
- `path`: Input .parquet path.

Returns: Decoded DataFrame.

### `readParquetProjected`

```up
func readParquetProjected(path: str, columns: List<str>) -> DataFrame
```

Read only a projected subset of columns from an Apache Parquet file on disk (column pruning).

Parameters:
- `path`: Input .parquet path.
- `columns`: Ordered column names to decode.

Returns: Projected DataFrame.

<a id="codec-arrow"></a>
## Apache Arrow IPC Reader & Writer

Interoperable Apache Arrow IPC File Format (.arrow / .feather v2) FlatBuffers reader & writer with Utf8/LargeUtf8/Utf8View and pruning.

### `FbWriter`

```up
class FbWriter
```

Minimal right-to-left FlatBuffers binary builder for Apache Arrow IPC messages and footers.

Fields:
- `buf: Bytes`
- `head: int`
- `vtableSlots: List<int>`
- `objStart: int`

### `FbWriter.init`

```up
func FbWriter.init(initCap: int) -> FbWriter
```

Initialize a right-to-left FlatBuffers builder with initial capacity.

Parameters:
- `initCap`: Initial buffer size in bytes.

### `FbWriter.offset`

```up
func FbWriter.offset() -> int
```

Return total bytes written so far from the right end of buf.

Returns: Current FlatBuffer offset from end.

### `FbWriter.growIfNeeded`

```up
func FbWriter.growIfNeeded(need: int) -> nil
```

Ensure at least need bytes of free space exist before head, growing to the left if needed.

Parameters:
- `need`: Required bytes.

### `FbWriter.prep`

```up
func FbWriter.prep(align: int, extra: int) -> nil
```

Align the buffer so offset() + extra is a multiple of align.

Parameters:
- `align`: Power-of-two alignment (1, 2, 4, or 8).
- `extra`: Additional bytes about to be prepended.

### `FbWriter.putU8`

```up
func FbWriter.putU8(v: int) -> nil
```

Prepend a single unsigned byte.

Parameters:
- `v`: Byte value.

### `FbWriter.putI16`

```up
func FbWriter.putI16(v: int) -> nil
```

Prepend a 16-bit little-endian integer.

Parameters:
- `v`: Int16 value.

### `FbWriter.putI32`

```up
func FbWriter.putI32(v: int) -> nil
```

Prepend a 32-bit little-endian integer.

Parameters:
- `v`: Int32 value.

### `FbWriter.putI64`

```up
func FbWriter.putI64(v: int) -> nil
```

Prepend a 64-bit little-endian integer.

Parameters:
- `v`: Int64 value.

### `FbWriter.putOffset`

```up
func FbWriter.putOffset(targetOff: int) -> nil
```

Prepend a 32-bit relative forward offset pointing to targetOff.

Parameters:
- `targetOff`: Target offset from end of buffer.

### `FbWriter.createString`

```up
func FbWriter.createString(s: str) -> int
```

Create a NUL-terminated FlatBuffers UTF-8 string and return its offset.

Parameters:
- `s`: String value.

Returns: Offset to the created string.

### `FbWriter.createOffsetVector`

```up
func FbWriter.createOffsetVector(offs: List<int>) -> int
```

Create a FlatBuffers vector of table/string offsets and return its offset.

Parameters:
- `offs`: Ordered list of element offsets.

Returns: Vector offset.

### `FbWriter.startTable`

```up
func FbWriter.startTable(numFields: int) -> nil
```

Begin building a FlatBuffers table with numFields slots.

Parameters:
- `numFields`: Total number of schema fields in the table.

### `FbWriter.addU8`

```up
func FbWriter.addU8(slot: int, v: int) -> nil
```

Record a byte field in the active table.

Parameters:
- `slot`: Zero-based field slot.
- `v`: Byte value.

### `FbWriter.addI16`

```up
func FbWriter.addI16(slot: int, v: int) -> nil
```

Record a 16-bit integer field in the active table.

Parameters:
- `slot`: Zero-based field slot.
- `v`: Int16 value.

### `FbWriter.addI32`

```up
func FbWriter.addI32(slot: int, v: int) -> nil
```

Record a 32-bit integer field in the active table.

Parameters:
- `slot`: Zero-based field slot.
- `v`: Int32 value.

### `FbWriter.addI64`

```up
func FbWriter.addI64(slot: int, v: int) -> nil
```

Record a 64-bit integer field in the active table.

Parameters:
- `slot`: Zero-based field slot.
- `v`: Int64 value.

### `FbWriter.addOffset`

```up
func FbWriter.addOffset(slot: int, targetOff: int) -> nil
```

Record a table/string/vector offset field in the active table.

Parameters:
- `slot`: Zero-based field slot.
- `targetOff`: Target offset (skipped when 0).

### `FbWriter.endTable`

```up
func FbWriter.endTable() -> int
```

Finish the active table, emit its vtable, and return the table offset.

Returns: Offset to the finished table.

### `FbWriter.finish`

```up
func FbWriter.finish(rootOff: int) -> Bytes
```

Finish the FlatBuffer with root table offset and return exact 8-byte-aligned Bytes.

Parameters:
- `rootOff`: Root table offset.

Returns: Finalized FlatBuffer bytes.

### `fbReadU16`

```up
func fbReadU16(p: Ptr, pos: int) -> int
```

Read a 16-bit unsigned little-endian integer from p at offset pos.

Parameters:
- `p`: Raw bytes pointer.
- `pos`: Byte offset.

Returns: Unsigned 16-bit integer.

### `fbFieldPos`

```up
func fbFieldPos(p: Ptr, tablePos: int, slot: int) -> int
```

Resolve the byte position of field slot inside a FlatBuffer table at tablePos (returns 0 if field absent).

Parameters:
- `p`: Raw FlatBuffer pointer.
- `tablePos`: Byte offset of table start within p.
- `slot`: Zero-based field index.

Returns: Byte offset of field payload within p, or 0 if absent.

### `fbReadString`

```up
func fbReadString(p: Ptr, fieldPos: int) -> str
```

Read a FlatBuffers UTF-8 string referenced by a uoffset at fieldPos.

Parameters:
- `p`: Raw FlatBuffer pointer.
- `fieldPos`: Byte offset of the uoffset slot.

Returns: Decoded string.

### `ArrowFieldMeta`

```up
class ArrowFieldMeta
```

Parsed Arrow IPC schema column metadata.

Fields:
- `name: str`
- `typeTag: int`
- `bitWidth: int`
- `precision: int`
- `timeUnit: int`
- `tzOffsetSec: int`

### `ArrowFieldMeta.init`

```up
func ArrowFieldMeta.init(name: str, typeTag: int, bitWidth: int, precision: int, timeUnit: int, tzOffsetSec: int) -> ArrowFieldMeta
```

Construct an Arrow schema field descriptor.

Parameters:
- `name`: Column name.
- `typeTag`: Arrow Type union tag (2=Int, 3=Float, 5=Utf8, 6=Bool, 8=Date, 10=Timestamp, 18=Duration, 20=LargeUtf8).
- `bitWidth`: Integer bit width (32 or 64).
- `precision`: Float precision enum (1=SINGLE, 2=DOUBLE).
- `timeUnit`: TimeUnit enum (0=S, 1=MS, 2=US, 3=NS) or DateUnit (0=DAY, 1=MS).
- `tzOffsetSec`: Fixed timezone offset in seconds.

### `arrowBuildSchema`

```up
func arrowBuildSchema(fb: FbWriter, df: DataFrame) -> int
```

Build an Arrow FlatBuffer Schema table for df inside fb and return its table offset.

Parameters:
- `fb`: Active FbWriter.
- `df`: Source DataFrame.

Returns: Offset to the encoded Schema table.

### `arrowAppendBodyBuffer`

```up
func arrowAppendBodyBuffer(bodyBuf: ByteBuf, raw: Bytes, bufOffs: List<int>, bufLens: List<int>) -> nil
```

Append an 8-byte aligned raw buffer into bodyBuf and record its [offset, length] into bufOffs/bufLens.

Parameters:
- `bodyBuf`: Accumulating RecordBatch body buffer.
- `raw`: Raw bytes to append.
- `bufOffs`: Output list of buffer offsets.
- `bufLens`: Output list of buffer byte lengths.

### `arrowPackValidity`

```up
func arrowPackValidity(col: Series) -> Bytes
```

Pack a Series validity bitmap into an Arrow IPC bitmap Bytes buffer (empty Bytes when allValid).

Parameters:
- `col`: Source Series.

Returns: Validity bitmap Bytes (0 length if allValid).

### `arrowWriteEncapsulatedMsg`

```up
func arrowWriteEncapsulatedMsg(out: ByteBuf, fbBytes: Bytes) -> int
```

Write an encapsulated Arrow IPC message (continuation 0xFFFFFFFF + padded metaLen + flatbuf + zero padding).

Parameters:
- `out`: Destination file buffer.
- `fbBytes`: Raw FlatBuffer Message bytes.

Returns: Total encapsulated metadata length written (including 8-byte prefix and padding).

### `encodeArrowIpc`

```up
func encodeArrowIpc(df: DataFrame) -> Bytes
```

Encode a DataFrame into standard Apache Arrow IPC File Format (.arrow / .feather v2) interoperable with PyArrow and Polars.

Parameters:
- `df`: Input DataFrame.

Returns: Encoded Arrow IPC file Bytes.

### `arrowParseSchema`

```up
func arrowParseSchema(p: Ptr, schemaPos: int) -> List<ArrowFieldMeta>
```

Parse an Arrow FlatBuffer Schema table at schemaPos into ordered ArrowFieldMeta descriptors.

Parameters:
- `p`: Raw FlatBuffer pointer.
- `schemaPos`: Byte offset of Schema table.

Returns: List of parsed ArrowFieldMeta descriptors.

### `arrowDecodeBatchCol`

```up
func arrowDecodeBatchCol(p: Ptr, bodyBase: int, fm: ArrowFieldMeta, nr: int, bOffs: List<int>, bLens: List<int>, bIdx: int, variadicBufCount: int, fOut: List<float>, iOut: List<int>, sOut: List<str>, bOut: List<bool>, vOut: List<bool>) -> int
```

Decode one column from a RecordBatch body at bodyBase using Arrow buffer descriptors (supports Utf8, LargeUtf8, and Utf8View).

Parameters:
- `p`: Raw Arrow file pointer.
- `bodyBase`: Starting byte offset of the RecordBatch body.
- `fm`: ArrowFieldMeta descriptor.
- `nr`: Batch row count.
- `bOffs`: Buffer offsets relative to bodyBase.
- `bLens`: Buffer byte lengths.
- `bIdx`: Starting buffer index for this column.
- `variadicBufCount`: Number of variadic data buffers for Utf8View (0 for non-view types).
- `fOut`: Output float list.
- `iOut`: Output int list.
- `sOut`: Output string list.
- `bOut`: Output bool list.
- `vOut`: Output validity mask list.

Returns: Number of Arrow buffers consumed by this column.

### `decodeArrowIpcProjected`

```up
func decodeArrowIpcProjected(raw: Bytes, columns: List<str>) -> DataFrame
```

Decode an Apache Arrow IPC File Format (.arrow / .feather v2) buffer with column projection pushdown.

Parameters:
- `raw`: Raw Arrow IPC file bytes.
- `columns`: Optional column names to decode (empty decodes all columns).

Returns: Decoded DataFrame.

### `decodeArrowIpc`

```up
func decodeArrowIpc(raw: Bytes) -> DataFrame
```

Decode an Apache Arrow IPC File Format (.arrow / .feather v2) buffer into a DataFrame.

Parameters:
- `raw`: Raw Arrow IPC file bytes.

Returns: Decoded DataFrame.

### `writeArrowIpc`

```up
func writeArrowIpc(path: str, df: DataFrame) -> nil
```

Write a DataFrame to an Apache Arrow IPC (.arrow / .feather) file on disk.

Parameters:
- `path`: Output file path.
- `df`: DataFrame to persist.

### `readArrowIpc`

```up
func readArrowIpc(path: str) -> DataFrame
```

Read an Apache Arrow IPC (.arrow / .feather) file from disk.

Parameters:
- `path`: Input file path.

Returns: Decoded DataFrame.

### `readArrowIpcProjected`

```up
func readArrowIpcProjected(path: str, columns: List<str>) -> DataFrame
```

Read only a projected subset of columns from an Apache Arrow IPC file on disk.

Parameters:
- `path`: Input file path.
- `columns`: Ordered column names to decode.

Returns: Projected DataFrame.

<a id="lazy-plan"></a>
## LazyFrame Query Optimizer

Deferred query planner with Predicate Pushdown, Projection Pushdown, Common Subplan Elimination (CSE), explain(), and telemetry.

### `LAZY_SRC_DF`

```up
const LAZY_SRC_DF: int = 0
```

Lazy scan source kind: in-memory eager DataFrame.

### `LAZY_SRC_CSV`

```up
const LAZY_SRC_CSV: int = 1
```

Lazy scan source kind: CSV file on disk.

### `LAZY_SRC_JSONL`

```up
const LAZY_SRC_JSONL: int = 2
```

Lazy scan source kind: JSONL file on disk.

### `LAZY_SRC_UPDF`

```up
const LAZY_SRC_UPDF: int = 3
```

Lazy scan source kind: UPDF columnar file on disk.

### `LAZY_SRC_PARQUET`

```up
const LAZY_SRC_PARQUET: int = 4
```

Lazy scan source kind: Apache Parquet file on disk.

### `LAZY_SRC_ARROW`

```up
const LAZY_SRC_ARROW: int = 5
```

Lazy scan source kind: Apache Arrow IPC file on disk.

### `LAZY_FILTER_GT`

```up
const LAZY_FILTER_GT: int = 1
```

Lazy plan operation: filter numeric column greater than threshold.

### `LAZY_FILTER_GE`

```up
const LAZY_FILTER_GE: int = 2
```

Lazy plan operation: filter numeric column greater than or equal to threshold.

### `LAZY_FILTER_LT`

```up
const LAZY_FILTER_LT: int = 3
```

Lazy plan operation: filter numeric column less than threshold.

### `LAZY_FILTER_EQ_STR`

```up
const LAZY_FILTER_EQ_STR: int = 4
```

Lazy plan operation: filter string column equal to value.

### `LAZY_SELECT`

```up
const LAZY_SELECT: int = 5
```

Lazy plan operation: project a subset of columns.

### `LAZY_DROP`

```up
const LAZY_DROP: int = 6
```

Lazy plan operation: drop specified columns.

### `LAZY_SORT`

```up
const LAZY_SORT: int = 7
```

Lazy plan operation: sort by a column.

### `LAZY_LIMIT`

```up
const LAZY_LIMIT: int = 8
```

Lazy plan operation: cap row count to leading k rows.

### `LAZY_FILTER_BETWEEN`

```up
const LAZY_FILTER_BETWEEN: int = 9
```

Lazy plan operation: filter numeric column within inclusive [lo, hi].

### `LAZY_SORT_MULTI`

```up
const LAZY_SORT_MULTI: int = 10
```

Lazy plan operation: multi-key sort.

### `LAZY_GROUPBY_AGG`

```up
const LAZY_GROUPBY_AGG: int = 11
```

Lazy plan operation: GroupBy multi-metric aggregation.

### `LAZY_QUERY`

```up
const LAZY_QUERY: int = 12
```

Lazy plan operation: declarative query expression filter.

### `LAZY_ASSIGN_EXPR`

```up
const LAZY_ASSIGN_EXPR: int = 13
```

Lazy plan operation: assign a computed column via expression.

### `LAZY_EVAL`

```up
const LAZY_EVAL: int = 14
```

Lazy plan operation: evaluate a multi-assignment expression script.

### `LAZY_FILTER_LE`

```up
const LAZY_FILTER_LE: int = 15
```

Lazy plan operation: filter numeric column less than or equal to threshold.

### `LAZY_FILTER_EQ`

```up
const LAZY_FILTER_EQ: int = 16
```

Lazy plan operation: filter numeric column equal to threshold.

### `LAZY_FILTER_NE_STR`

```up
const LAZY_FILTER_NE_STR: int = 17
```

Lazy plan operation: filter string column not equal to value.

### `LAZY_FILTER_NOT_NULL`

```up
const LAZY_FILTER_NOT_NULL: int = 18
```

Lazy plan operation: filter non-null rows on a column.

### `LAZY_RENAME`

```up
const LAZY_RENAME: int = 19
```

Lazy plan operation: rename a column.

### `LAZY_DROPNA`

```up
const LAZY_DROPNA: int = 20
```

Lazy plan operation: drop rows with nulls.

### `LAZY_DROP_DUPS`

```up
const LAZY_DROP_DUPS: int = 21
```

Lazy plan operation: drop duplicate rows on subset columns.

### `LAZY_SKIP`

```up
const LAZY_SKIP: int = 22
```

Lazy plan operation: skip leading k rows.

### `LAZY_JOIN`

```up
const LAZY_JOIN: int = 23
```

Lazy plan operation: relational hash join with a right-hand DataFrame.

### `LazyExecStats`

```up
class LazyExecStats
```

Execution telemetry recorded during LazyFrame.collectWithStats() to verify pushdown and CSE savings.

Fields:
- `colsAvailable: int`
- `colsDecoded: int`
- `rowsScanned: int`
- `rowsAfterScan: int`
- `predicatesPushed: int`
- `cseEliminated: int`

### `LazyExecStats.init`

```up
func LazyExecStats.init(colsAvailable: int, colsDecoded: int, rowsScanned: int, rowsAfterScan: int, predicatesPushed: int, cseEliminated: int) -> LazyExecStats
```

Construct a LazyExecStats telemetry snapshot.

Parameters:
- `colsAvailable`: Total columns present in source.
- `colsDecoded`: Columns actually decoded after projection pushdown.
- `rowsScanned`: Total rows scanned from source.
- `rowsAfterScan`: Rows retained immediately after scan-level predicate pushdown.
- `predicatesPushed`: Count of predicates pushed ahead of sorts/projections or into scan.
- `cseEliminated`: Count of redundant/duplicate operators eliminated by CSE.

### `LazyExecResult`

```up
class LazyExecResult
```

Combined DataFrame result and execution telemetry returned by LazyFrame.collectWithStats().

Fields:
- `df: DataFrame`
- `stats: LazyExecStats`

### `LazyExecResult.init`

```up
func LazyExecResult.init(df: DataFrame, stats: LazyExecStats) -> LazyExecResult
```

Construct a LazyExecResult bundle.

Parameters:
- `df`: Materialized output DataFrame.
- `stats`: Execution telemetry.

### `LazyOp`

```up
class LazyOp
```

Single logical operator node stored inside a LazyFrame execution plan.

Fields:
- `kind: int`
- `col: str`
- `numVal: float`
- `numVal2: float`
- `strVal: str`
- `colList: List<str>`
- `asc: bool`
- `ascList: List<bool>`
- `limitN: int`
- `rightDf: DataFrame`

### `LazyOp.init`

```up
func LazyOp.init(kind: int, col: str, numVal: float, strVal: str, colList: List<str>, asc: bool, limitN: int) -> LazyOp
```

Construct a logical plan operator node.

Parameters:
- `kind`: Operator tag (LAZY_*).
- `col`: Target column name when applicable.
- `numVal`: Numeric predicate threshold when applicable.
- `strVal`: String predicate value, expression text, or secondary column name.
- `colList`: Column projection, drop, sort, or metric list when applicable.
- `asc`: Sort direction flag for LAZY_SORT.
- `limitN`: Row limit or skip offset when applicable.

### `LazyOp.signature`

```up
func LazyOp.signature() -> str
```

Return a structural canonical key identifying this operator for Common Subplan Elimination (CSE).

Returns: Canonical operator signature string.

### `LazyOp.isScanPushablePred`

```up
func LazyOp.isScanPushablePred() -> bool
```

Return true when this operator is a simple single-column scan-pushable predicate.

Returns: True if pushable into streaming scan.

### `LazyOp.scanPredOpcode`

```up
func LazyOp.scanPredOpcode() -> int
```

Convert a scan-pushable LazyOp kind into the readCsvScanPushed opcode (0 if non-pushable).

Returns: Scan filter opcode (1..9) or 0.

### `LazyOp.describe`

```up
func LazyOp.describe() -> str
```

Format a single-line human-readable plan description for explain().

Returns: Operator description string.

### `lazyJoinNames`

```up
func lazyJoinNames(items: List<str>) -> str
```

Format a comma-separated list of column or metric names.

Parameters:
- `items`: String items.

Returns: Joined string.

### `lazyApplyOp`

```up
func lazyApplyOp(cur: DataFrame, op: LazyOp) -> DataFrame
```

Apply a single LazyOp onto cur and return the resulting DataFrame.

Parameters:
- `cur`: Current DataFrame.
- `op`: Logical operator to execute.

Returns: Resulting DataFrame.

### `LazyFrame`

```up
class LazyFrame
```

Deferred tabular query plan supporting Predicate Pushdown, Projection Pushdown, Common Subplan Elimination, and multi-format scanning.

Fields:
- `sourceDf: DataFrame`
- `sourcePath: str`
- `sourceKind: int`
- `ops: List<LazyOp>`

### `LazyFrame.init`

```up
func LazyFrame.init(sourceDf: DataFrame, sourcePath: str, sourceKind: int, ops: List<LazyOp>) -> LazyFrame
```

Create a LazyFrame backed by an in-memory DataFrame or external file path (CSV, JSONL, UPDF, Parquet, Arrow IPC).

Parameters:
- `sourceDf`: Backing DataFrame (used when sourceKind == LAZY_SRC_DF).
- `sourcePath`: Backing file path (used when sourceKind != LAZY_SRC_DF).
- `sourceKind`: Source kind tag (LAZY_SRC_*).
- `ops`: Ordered list of deferred logical operators.

### `LazyFrame.appendOp`

```up
func LazyFrame.appendOp(op: LazyOp) -> LazyFrame
```

Clone the current operator list and append one new LazyOp.

Parameters:
- `op`: Operator to append.

Returns: New LazyFrame containing the appended operator.

### `LazyFrame.query`

```up
func LazyFrame.query(expr: str) -> LazyFrame
```

Queue a declarative Pandas-style boolean query expression.

Parameters:
- `expr`: Boolean query string.

Returns: Updated LazyFrame.

### `LazyFrame.assignExpr`

```up
func LazyFrame.assignExpr(colName: str, expr: str) -> LazyFrame
```

Queue a computed column expression assignment.

Parameters:
- `colName`: Destination column name.
- `expr`: Column expression string.

Returns: Updated LazyFrame.

### `LazyFrame.eval`

```up
func LazyFrame.eval(script: str) -> LazyFrame
```

Queue a multi-assignment expression script (`a = ...; b = ...`).

Parameters:
- `script`: Semicolon- or newline-separated assignments.

Returns: Updated LazyFrame.

### `LazyFrame.filterGt`

```up
func LazyFrame.filterGt(colName: str, threshold: float) -> LazyFrame
```

Queue a numeric greater-than predicate.

Parameters:
- `colName`: Target numeric column.
- `threshold`: Strict lower bound.

Returns: Updated LazyFrame.

### `LazyFrame.filterGe`

```up
func LazyFrame.filterGe(colName: str, threshold: float) -> LazyFrame
```

Queue a numeric greater-or-equal predicate.

Parameters:
- `colName`: Target numeric column.
- `threshold`: Inclusive lower bound.

Returns: Updated LazyFrame.

### `LazyFrame.filterLt`

```up
func LazyFrame.filterLt(colName: str, threshold: float) -> LazyFrame
```

Queue a numeric less-than predicate.

Parameters:
- `colName`: Target numeric column.
- `threshold`: Strict upper bound.

Returns: Updated LazyFrame.

### `LazyFrame.filterLe`

```up
func LazyFrame.filterLe(colName: str, threshold: float) -> LazyFrame
```

Queue a numeric less-or-equal predicate.

Parameters:
- `colName`: Target numeric column.
- `threshold`: Inclusive upper bound.

Returns: Updated LazyFrame.

### `LazyFrame.filterEq`

```up
func LazyFrame.filterEq(colName: str, value: float) -> LazyFrame
```

Queue a numeric equality predicate.

Parameters:
- `colName`: Target numeric column.
- `value`: Target numeric value.

Returns: Updated LazyFrame.

### `LazyFrame.filterEqStr`

```up
func LazyFrame.filterEqStr(colName: str, value: str) -> LazyFrame
```

Queue an exact string equality predicate.

Parameters:
- `colName`: Target string column.
- `value`: Exact match string.

Returns: Updated LazyFrame.

### `LazyFrame.filterNeStr`

```up
func LazyFrame.filterNeStr(colName: str, value: str) -> LazyFrame
```

Queue a string inequality predicate.

Parameters:
- `colName`: Target string column.
- `value`: Excluded string value.

Returns: Updated LazyFrame.

### `LazyFrame.filterNotNull`

```up
func LazyFrame.filterNotNull(colName: str) -> LazyFrame
```

Queue a non-null filter on a column.

Parameters:
- `colName`: Target column name.

Returns: Updated LazyFrame.

### `LazyFrame.filterBetween`

```up
func LazyFrame.filterBetween(colName: str, lo: float, hi: float) -> LazyFrame
```

Queue an inclusive range predicate lo <= colName <= hi.

Parameters:
- `colName`: Target numeric column.
- `lo`: Inclusive lower bound.
- `hi`: Inclusive upper bound.

Returns: Updated LazyFrame.

### `LazyFrame.select`

```up
func LazyFrame.select(cols: List<str>) -> LazyFrame
```

Queue a column projection.

Parameters:
- `cols`: Ordered column names to keep.

Returns: Updated LazyFrame.

### `LazyFrame.dropCols`

```up
func LazyFrame.dropCols(cols: List<str>) -> LazyFrame
```

Queue dropping one or more columns.

Parameters:
- `cols`: Column names to exclude.

Returns: Updated LazyFrame.

### `LazyFrame.rename`

```up
func LazyFrame.rename(oldName: str, newName: str) -> LazyFrame
```

Queue renaming a column.

Parameters:
- `oldName`: Existing column name.
- `newName`: Replacement column name.

Returns: Updated LazyFrame.

### `LazyFrame.dropna`

```up
func LazyFrame.dropna() -> LazyFrame
```

Queue dropping rows containing any null value.

Returns: Updated LazyFrame.

### `LazyFrame.dropDuplicates`

```up
func LazyFrame.dropDuplicates(subset: List<str>) -> LazyFrame
```

Queue deduplicating rows across subset columns.

Parameters:
- `subset`: Key columns defining duplicates.

Returns: Updated LazyFrame.

### `LazyFrame.join`

```up
func LazyFrame.join(right: DataFrame, keyCol: str, how: str) -> LazyFrame
```

Queue a relational hash join against a right-hand DataFrame.

Parameters:
- `right`: Right-hand DataFrame.
- `keyCol`: Shared join key column name.
- `how`: Join type ("inner", "left", "right", "outer", "semi", "anti", "cross").

Returns: Updated LazyFrame.

### `LazyFrame.sortBy`

```up
func LazyFrame.sortBy(colName: str, ascending: bool) -> LazyFrame
```

Queue a single-column sort.

Parameters:
- `colName`: Column to sort by.
- `ascending`: Sort ascending when true, descending when false.

Returns: Updated LazyFrame.

### `LazyFrame.sortAsc`

```up
func LazyFrame.sortAsc(colName: str) -> LazyFrame
```

Queue an ascending sort on colName.

Parameters:
- `colName`: Column to sort ascending.

Returns: Updated LazyFrame.

### `LazyFrame.sortDesc`

```up
func LazyFrame.sortDesc(colName: str) -> LazyFrame
```

Queue a descending sort on colName.

Parameters:
- `colName`: Column to sort descending.

Returns: Updated LazyFrame.

### `LazyFrame.sortByMulti`

```up
func LazyFrame.sortByMulti(colNames: List<str>, ascendingList: List<bool>) -> LazyFrame
```

Queue a multi-key sort.

Parameters:
- `colNames`: Ordered list of sort key column names.
- `ascendingList`: Per-column ascending flags.

Returns: Updated LazyFrame.

### `LazyFrame.groupByAgg`

```up
func LazyFrame.groupByAgg(keyCol: str, valCol: str, metrics: List<str>) -> LazyFrame
```

Queue a GroupBy multi-metric aggregation (enables automatic projection pushdown of unused columns).

Parameters:
- `keyCol`: Grouping key column.
- `valCol`: Numeric value column to aggregate.
- `metrics`: Metric names ("count", "sum", "mean", "min", "max", "std", "median").

Returns: Updated LazyFrame.

### `LazyFrame.limit`

```up
func LazyFrame.limit(k: int) -> LazyFrame
```

Queue a row limit cap.

Parameters:
- `k`: Maximum rows to retain.

Returns: Updated LazyFrame.

### `LazyFrame.head`

```up
func LazyFrame.head(k: int) -> LazyFrame
```

Queue taking the leading k rows (fluent alias for limit).

Parameters:
- `k`: Maximum rows to retain.

Returns: Updated LazyFrame.

### `LazyFrame.skip`

```up
func LazyFrame.skip(k: int) -> LazyFrame
```

Queue skipping the leading k rows.

Parameters:
- `k`: Number of rows to skip.

Returns: Updated LazyFrame.

### `LazyFrame.pipe`

```up
func LazyFrame.pipe(fn: (LazyFrame) -> LazyFrame) -> LazyFrame
```

Apply a reusable LazyFrame transformation closure inside a fluent chain.

Parameters:
- `fn`: Transformation closure taking LazyFrame and returning LazyFrame.

Returns: Transformed LazyFrame.

### `LazyFrame.pushedProjection`

```up
func LazyFrame.pushedProjection() -> List<str>
```

Compute minimal source columns required by the optimized query plan (returns empty list when all columns are needed).

Returns: List of required source column names for projection pushdown, or empty list if full scan required.

### `LazyFrame.optimizedOpsWithCounts`

```up
func LazyFrame.optimizedOpsWithCounts(countsOut: List<int>) -> List<LazyOp>
```

Optimize the operator queue with Predicate Pushdown and Common Subplan Elimination (populates countsOut [pushed, cseElim]).

Parameters:
- `countsOut`: Optional 2-element int list receiving [predicatesPushed, cseEliminated].

Returns: Optimized operator list.

### `LazyFrame.optimizedOps`

```up
func LazyFrame.optimizedOps() -> List<LazyOp>
```

Optimize the operator queue by pushing pre-barrier filter predicates ahead of sorts and projections with CSE.

Returns: Optimized operator list.

### `LazyFrame.describeScan`

```up
func LazyFrame.describeScan() -> str
```

Return a human-readable label for the scan source node.

Returns: Scan header string.

### `LazyFrame.explainOpt`

```up
func LazyFrame.explainOpt(optimized: bool) -> str
```

Visualize either the raw logical plan (optimized=false) or the optimized physical plan (optimized=true).

Parameters:
- `optimized`: Show optimized physical plan when true, raw logical plan when false.

Returns: Multi-line query plan string.

### `LazyFrame.explain`

```up
func LazyFrame.explain() -> str
```

Format the optimized logical query plan for inspection and debugging.

Returns: Multi-line query plan string.

### `LazyFrame.collectWithStatsOpt`

```up
func LazyFrame.collectWithStatsOpt(optimized: bool) -> LazyExecResult
```

Materialize the query plan (with optimization ON or OFF) and return both the result DataFrame and execution telemetry.

Parameters:
- `optimized`: Enable projection pushdown, predicate pushdown, and CSE when true.

Returns: LazyExecResult containing DataFrame and LazyExecStats.

### `LazyFrame.collectWithStats`

```up
func LazyFrame.collectWithStats() -> LazyExecResult
```

Materialize the optimized query plan and return both the result DataFrame and pushdown/CSE telemetry.

Returns: LazyExecResult containing DataFrame and LazyExecStats.

### `LazyFrame.collectOpt`

```up
func LazyFrame.collectOpt(optimized: bool) -> DataFrame
```

Materialize the query plan with optimizer explicitly enabled (true) or disabled (false).

Parameters:
- `optimized`: Enable optimizer passes when true.

Returns: Executed DataFrame result.

### `LazyFrame.collect`

```up
func LazyFrame.collect() -> DataFrame
```

Materialize the optimized query plan into a concrete DataFrame (applies projection, predicate pushdown, and CSE).

Returns: Executed DataFrame result.

### `LazyFrame.rows`

```up
func LazyFrame.rows() -> List<DataRow>
```

Materialize the optimized query plan and return rows directly for native upquery (`from r in lf.rows()`).

Returns: List of DataRow views over the collected DataFrame.

### `LazyFrame.queryRows`

```up
func LazyFrame.queryRows(fn: (List<DataRow>) -> List<DataRow>) -> DataFrame
```

Materialize the optimized query plan and apply an inline native upquery closure.

Parameters:
- `fn`: Closure mapping List<DataRow> -> List<DataRow>.

Returns: Resulting DataFrame.

### `LazyFrame.collectToPartitioned`

```up
func LazyFrame.collectToPartitioned(npartitions: int) -> PartitionedFrame
```

Materialize the optimized query plan and split into a Dask-style PartitionedFrame.

Parameters:
- `npartitions`: Desired partition count.

Returns: PartitionedFrame over the collected result.

### `scanFrame`

```up
func scanFrame(df: DataFrame) -> LazyFrame
```

Wrap an eager DataFrame as a LazyFrame for deferred optimization and execution.

Parameters:
- `df`: Input DataFrame.

Returns: LazyFrame handle.

### `scanCsv`

```up
func scanCsv(path: str) -> LazyFrame
```

Create a LazyFrame that scans a CSV file from disk upon collect() with projection & predicate pushdown.

Parameters:
- `path`: Filesystem path to a .csv file.

Returns: LazyFrame handle.

### `scanJsonl`

```up
func scanJsonl(path: str) -> LazyFrame
```

Create a LazyFrame that scans a JSONL file from disk upon collect().

Parameters:
- `path`: Filesystem path to a .jsonl file.

Returns: LazyFrame handle.

### `scanUpdf`

```up
func scanUpdf(path: str) -> LazyFrame
```

Create a LazyFrame that scans a UPDF file from disk upon collect() with projection pushdown.

Parameters:
- `path`: Filesystem path to a .updf file.

Returns: LazyFrame handle.

### `scanParquet`

```up
func scanParquet(path: str) -> LazyFrame
```

Create a LazyFrame that scans an Apache Parquet file from disk upon collect() with column pruning.

Parameters:
- `path`: Filesystem path to a .parquet file.

Returns: LazyFrame handle.

### `scanArrowIpc`

```up
func scanArrowIpc(path: str) -> LazyFrame
```

Create a LazyFrame that scans an Apache Arrow IPC file from disk upon collect() with column pruning.

Parameters:
- `path`: Filesystem path to a .arrow / .feather file.

Returns: LazyFrame handle.

<a id="lazy-partitioned"></a>
## PartitionedFrame Parallel Shards

Dask-style shard-partitioned DataFrames executing map-reduce filters, sums, and GroupBy aggregations in parallel via upflow.

### `partPtrSum`

```up
func partPtrSum(pv: Ptr, start: int, end: int) -> float
```

Sendable worker computing the sum over [start, end) of a packed float64 buffer.

Parameters:
- `pv`: Raw pointer to float64 column values (nulls encoded as 0.0).
- `start`: Inclusive start index.
- `end`: Exclusive end index.

Returns: Partial sum for the range.

### `partCsvFilterGt`

```up
func partCsvFilterGt(csvPayload: str, colName: str, threshold: float) -> str
```

Sendable worker filtering a serialized CSV partition where colName > threshold.

Parameters:
- `csvPayload`: Partition CSV text.
- `colName`: Target numeric column name.
- `threshold`: Strict lower bound.

Returns: Filtered partition CSV text.

### `partCsvGroupSum`

```up
func partCsvGroupSum(csvPayload: str, keyCol: str, valCol: str) -> str
```

Sendable worker computing per-partition GroupBy sum and returning CSV output.

Parameters:
- `csvPayload`: Partition CSV text.
- `keyCol`: Grouping key column.
- `valCol`: Numeric column to sum.

Returns: Partial group sum CSV text.

### `PartitionedFrame`

```up
class PartitionedFrame
```

Dask-style chunked DataFrame partitioned into independent shards executed in parallel via upflow.

Fields:
- `partitions: List<DataFrame>`

### `PartitionedFrame.init`

```up
func PartitionedFrame.init(partitions: List<DataFrame>) -> PartitionedFrame
```

Initialize a PartitionedFrame from an ordered list of DataFrame partitions.

Parameters:
- `partitions`: List of partition DataFrames sharing a schema.

### `PartitionedFrame.npartitions`

```up
func PartitionedFrame.npartitions() -> int
```

Return the number of partitions.

Returns: Partition count.

### `PartitionedFrame.partition`

```up
func PartitionedFrame.partition(idx: int) -> DataFrame
```

Return the partition at index idx.

Parameters:
- `idx`: Zero-based partition index.

Returns: Partition DataFrame.

### `PartitionedFrame.nrows`

```up
func PartitionedFrame.nrows() -> int
```

Return total row count across all partitions.

Returns: Combined row count.

### `PartitionedFrame.mapPartitions`

```up
func PartitionedFrame.mapPartitions(fn: (DataFrame) -> DataFrame) -> PartitionedFrame
```

Apply a DataFrame transformation closure to every partition (Dask `map_partitions` equivalent).

Parameters:
- `fn`: Transformation closure taking a partition DataFrame and returning a DataFrame.

Returns: Transformed PartitionedFrame.

### `PartitionedFrame.query`

```up
func PartitionedFrame.query(expr: str) -> PartitionedFrame
```

Filter every partition using a declarative Pandas-style query expression.

Parameters:
- `expr`: Boolean query expression.

Returns: Filtered PartitionedFrame.

### `PartitionedFrame.filter`

```up
func PartitionedFrame.filter(pred: (DataRow) -> bool) -> PartitionedFrame
```

Filter every partition using a row predicate closure.

Parameters:
- `pred`: Row predicate closure.

Returns: Filtered PartitionedFrame.

### `PartitionedFrame.assignExpr`

```up
func PartitionedFrame.assignExpr(colName: str, expr: str) -> PartitionedFrame
```

Attach a computed expression column across all partitions.

Parameters:
- `colName`: Destination column name.
- `expr`: Column expression string.

Returns: Updated PartitionedFrame.

### `PartitionedFrame.eval`

```up
func PartitionedFrame.eval(script: str) -> PartitionedFrame
```

Evaluate a multi-assignment expression script across all partitions.

Parameters:
- `script`: Semicolon- or newline-separated assignments.

Returns: Updated PartitionedFrame.

### `PartitionedFrame.select`

```up
func PartitionedFrame.select(cols: List<str>) -> PartitionedFrame
```

Project a subset of columns across all partitions.

Parameters:
- `cols`: Ordered column names to keep.

Returns: Projected PartitionedFrame.

### `PartitionedFrame.dropCols`

```up
func PartitionedFrame.dropCols(cols: List<str>) -> PartitionedFrame
```

Drop specified columns across all partitions.

Parameters:
- `cols`: Column names to exclude.

Returns: Updated PartitionedFrame.

### `PartitionedFrame.dropna`

```up
func PartitionedFrame.dropna() -> PartitionedFrame
```

Drop rows with nulls across all partitions.

Returns: Cleaned PartitionedFrame.

### `PartitionedFrame.filterGtPar`

```up
func PartitionedFrame.filterGtPar(colName: str, threshold: float) -> PartitionedFrame
```

Filter all partitions in parallel where numeric column colName > threshold.

Parameters:
- `colName`: Target numeric column name.
- `threshold`: Strict lower bound.

Returns: Filtered PartitionedFrame.

### `PartitionedFrame.sumPar`

```up
func PartitionedFrame.sumPar(colName: str) -> float
```

Compute the exact global sum of a numeric column across all partitions in parallel.

Parameters:
- `colName`: Target numeric column name.

Returns: Global sum.

### `PartitionedFrame.meanPar`

```up
func PartitionedFrame.meanPar(colName: str) -> float
```

Compute the exact global mean of a numeric column across all partitions in parallel.

Parameters:
- `colName`: Target numeric column name.

Returns: Global arithmetic mean (0.0 when no valid entries exist).

### `PartitionedFrame.countPar`

```up
func PartitionedFrame.countPar(colName: str) -> int
```

Count non-null values in colName across all partitions.

Parameters:
- `colName`: Target column name.

Returns: Total non-null entry count.

### `PartitionedFrame.minPar`

```up
func PartitionedFrame.minPar(colName: str) -> float
```

Compute the global minimum of a numeric column across all partitions.

Parameters:
- `colName`: Target numeric column name.

Returns: Global minimum (0.0 when empty).

### `PartitionedFrame.maxPar`

```up
func PartitionedFrame.maxPar(colName: str) -> float
```

Compute the global maximum of a numeric column across all partitions.

Parameters:
- `colName`: Target numeric column name.

Returns: Global maximum (0.0 when empty).

### `PartitionedFrame.groupBySumPar`

```up
func PartitionedFrame.groupBySumPar(keyCol: str, valCol: str) -> DataFrame
```

Compute a two-stage map-reduce GroupBy sum across all partitions in parallel.

Parameters:
- `keyCol`: Grouping key column name.
- `valCol`: Numeric column name to sum.

Returns: Combined DataFrame with one row per global key.

### `PartitionedFrame.groupByAggPar`

```up
func PartitionedFrame.groupByAggPar(keyCol: str, valCol: str, metrics: List<str>) -> DataFrame
```

Compute multi-metric GroupBy aggregations across all partitions.

Parameters:
- `keyCol`: Grouping key column name.
- `valCol`: Numeric column name to aggregate.
- `metrics`: Metrics list ("count", "sum", "mean", "min", "max", "std", "median").

Returns: Combined aggregated DataFrame.

### `PartitionedFrame.sortByPar`

```up
func PartitionedFrame.sortByPar(colName: str, ascending: bool) -> DataFrame
```

Sort all partitions globally by colName.

Parameters:
- `colName`: Column to sort by.
- `ascending`: Sort ascending when true, descending when false.

Returns: Globally sorted DataFrame.

### `PartitionedFrame.head`

```up
func PartitionedFrame.head(k: int) -> DataFrame
```

Take up to the first k rows scanning only leading partitions until satisfied (Dask `ddf.head(k)`).

Parameters:
- `k`: Maximum rows to return.

Returns: Leading rows DataFrame.

### `PartitionedFrame.repartition`

```up
func PartitionedFrame.repartition(newN: int) -> PartitionedFrame
```

Rebalance all rows into a new partition count (Dask `ddf.repartition(n)`).

Parameters:
- `newN`: Target partition count (>= 1).

Returns: Repartitioned PartitionedFrame.

### `PartitionedFrame.compute`

```up
func PartitionedFrame.compute() -> DataFrame
```

Concatenate all partitions back into a single concrete DataFrame.

Returns: Materialized DataFrame.

### `PartitionedFrame.rows`

```up
func PartitionedFrame.rows() -> List<DataRow>
```

Compute and expose rows for native upquery (`from r in pf.rows()`).

Returns: List of DataRow views.

### `PartitionedFrame.queryRows`

```up
func PartitionedFrame.queryRows(fn: (List<DataRow>) -> List<DataRow>) -> DataFrame
```

Compute and apply an inline native upquery closure.

Parameters:
- `fn`: Closure mapping List<DataRow> -> List<DataRow>.

Returns: Resulting DataFrame.

### `PartitionedFrame.lazy`

```up
func PartitionedFrame.lazy() -> LazyFrame
```

Convert the partitioned frame into a deferred LazyFrame.

Returns: LazyFrame backed by the computed DataFrame.

### `dfPartitionSlice`

```up
func dfPartitionSlice(df: DataFrame, start: int, end: int) -> DataFrame
```

Extract a contiguous partition slice [start, end) from a DataFrame.

Parameters:
- `df`: Input DataFrame.
- `start`: Inclusive start row index.
- `end`: Exclusive end row index.

Returns: Partition DataFrame slice.

### `dfPartition`

```up
func dfPartition(df: DataFrame, npartitions: int) -> PartitionedFrame
```

Split an eager DataFrame into npartitions contiguous slices for parallel processing.

Parameters:
- `df`: Input DataFrame.
- `npartitions`: Desired partition count (>= 1).

Returns: PartitionedFrame ready for parallel reductions and map-reduce aggregations.

<a id="terminal"></a>
## Terminal & upnote Display

UTF-8/CJK width-aligned Unicode box-drawing terminal table renderer and upnote structured MIME serializer.

### `dataIsWideCodepoint`

```up
func dataIsWideCodepoint(cp: int) -> bool
```

Check whether a Unicode codepoint occupies two terminal cells (Hangul, CJK, Fullwidth, or wide Emoji).

Parameters:
- `cp`: Unicode scalar codepoint value.

Returns: True when the character renders double-width in monospace terminals.

### `dataIsZeroWidthCodepoint`

```up
func dataIsZeroWidthCodepoint(cp: int) -> bool
```

Check whether a Unicode codepoint is zero-width (combining diacritical marks, variation selectors, zero-width joiners, or BOM).

Parameters:
- `cp`: Unicode scalar codepoint value.

Returns: True when the character occupies zero terminal columns.

### `dataDisplayWidth`

```up
func dataDisplayWidth(text: str) -> int
```

Compute the terminal monospace display width of a UTF-8 string (accounting for Hangul/CJK wide glyphs and zero-width marks).

Parameters:
- `text`: Input UTF-8 string.

Returns: Visual column width in monospace cells.

### `dataSanitizeCell`

```up
func dataSanitizeCell(text: str, maxWidth: int) -> str
```

Sanitize a table cell for single-line rendering and optionally truncate at UTF-8 codepoint boundaries to maxWidth visual columns.

Parameters:
- `text`: Raw cell text.
- `maxWidth`: Maximum visual column width (<= 0 disables truncation).

Returns: Clean single-line cell text fitting within maxWidth.

### `dataPadCell`

```up
func dataPadCell(text: str, width: int, rightAlign: bool) -> str
```

Pad a cell string on the left or right with spaces to reach a target monospace visual width.

Parameters:
- `text`: Cell text.
- `width`: Target visual column width.
- `rightAlign`: Align text to the right when true, left when false.

Returns: Space-padded string aligned by UTF-8 display width.

### `dataRepeatChar`

```up
func dataRepeatChar(ch: str, count: int) -> str
```

Repeat a single Unicode box-drawing glyph count times.

Parameters:
- `ch`: Character string to repeat.
- `count`: Repetition count.

Returns: Repeated string.

### `terminalAppendBorder`

```up
func terminalAppendBorder(sb: StrBuf, widths: List<int>, leftEdge: str, midEdge: str, rightEdge: str) -> nil
```

Append a Unicode horizontal box border line into sb.

Parameters:
- `sb`: Output StrBuf.
- `widths`: Column display widths.
- `leftEdge`: Left border glyph.
- `midEdge`: Column junction glyph.
- `rightEdge`: Right border glyph.

### `terminalAppendDataRow`

```up
func terminalAppendDataRow(sb: StrBuf, df: DataFrame, r: int, widths: List<int>, alignRight: List<bool>, maxCellWidth: int, ansi: bool) -> nil
```

Append a formatted data row r from df into sb.

Parameters:
- `sb`: Output StrBuf.
- `df`: Source DataFrame.
- `r`: Row index.
- `widths`: Column display widths.
- `alignRight`: Per-column right-alignment flags.
- `maxCellWidth`: Maximum visible cell width before ellipsis.
- `ansi`: Enable ANSI dimming for nulls when true.

### `renderTerminalTable`

```up
func renderTerminalTable(df: DataFrame, maxRows: int, ansi: bool) -> str
```

Render a DataFrame as a UTF-8/CJK width-aligned Unicode box-drawing table with numeric right-alignment, head/tail ellipsis for large tables, and a `(rows x cols)` summary.

Parameters:
- `df`: Input DataFrame.
- `maxRows`: Maximum data rows to display before inserting a head/tail `...` ellipsis (<= 0 shows all).
- `ansi`: Enable subtle ANSI styling when true, plain text when false.

Returns: Formatted multi-line terminal table string.

### `toUpnoteTableJson`

```up
func toUpnoteTableJson(df: DataFrame) -> str
```

Serialize a DataFrame into the structured MIME envelope consumed by upnote and upterm.

Parameters:
- `df`: Input DataFrame.

Returns: JSON string representing an application/vnd.up.table+json payload.
