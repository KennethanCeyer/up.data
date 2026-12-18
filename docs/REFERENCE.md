# up.data API Reference

Complete API reference for `up.data` covering 568 exported symbols across 11 modules.

## Modules

| Module | Source | Symbols | Description |
| --- | --- | ---: | --- |
| [Package Entry Point](#mod) | `src/mod.up` | 1 | Unified re-export of all up.data subsystems and package version metadata. |
| [Typed Series](#series) | `src/series.up` | 151 | Columnar vectors with null masks, arithmetic, statistics, string ops, rolling windows, and sorting. |
| [DataFrame & DataRow](#dataframe) | `src/dataframe.up` | 169 | Fluent chainable tabular container, DataRow upquery views, filtering, sorting, reshaping, stats, joins, I/O, and parallel reductions. |
| [Declarative Query & Eval Engine](#query) | `src/query.up` | 37 | Vectorized Pandas-style boolean query filtering (`df.query`), computed column expressions (`df.assignExpr`), and multi-statement scripts (`df.eval`). |
| [GroupBy Aggregations](#groupby) | `src/groupby.up` | 28 | Hash-partitioned group aggregations (count, sum, mean, min, max, std, median, and multi-metric summary). |
| [Relational Hash Joins](#join) | `src/join.up` | 6 | Inner, left, right, outer, semi, anti, and cross joins with automatic column collision suffixes. |
| [CSV & TSV Parallel Codec](#codec) | `src/codec.up` | 34 | Multi-threaded 64-bit SWAR CSV/TSV parser, RFC 4180 multi-line/BOM fallback, projection pushdown, and type inference. |
| [JSON, JSONL, TOML, YAML & XLSX Codecs](#codec-structured) | `src/codec_structured.up` | 27 | Structured document and spreadsheet codecs with BOM stripping, malformed-line tolerance, and ZIP magic guards. |
| [UPDF Binary Columnar Codec](#codec-updf) | `src/codec_updf.up` | 9 | Parallel row-group striped LZ4 + xxhash64 `.updf` v3/v2 containers with legacy v1 zlib compatibility. |
| [Lazy Query Planner and Partitioned Frames](#lazy) | `src/lazy.up` | 98 | Deferred LazyFrame optimization with predicate pushdown plus Dask-style PartitionedFrame parallel reductions via upflow. |
| [Terminal & upnote Display](#terminal) | `src/terminal.up` | 8 | Unicode box-drawing terminal table renderer and upnote structured MIME serializer. |

<a id="mod"></a>
## Package Entry Point

Unified re-export of all up.data subsystems and package version metadata.

### `upDataVersion`

```up
func upDataVersion() -> str
```

Return the current semantic version string of the up.data package.

Returns: Package version string (for example "0.2.0").

<a id="series"></a>
## Typed Series

Columnar vectors with null masks, arithmetic, statistics, string ops, rolling windows, and sorting.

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

### `dataThreadCount`

```up
func dataThreadCount() -> int
```

Return the configured worker thread count for parallel columnar kernels (UPDATA_THREADS or default 8).

Returns: Number of worker threads (>= 1, capped at 16).

### `dtypeName`

```up
func dtypeName(dtype: int) -> str
```

Return a human-readable label for a column dtype code.

Parameters:
- `dtype`: Integer dtype tag (DTYPE_FLOAT, DTYPE_INT, DTYPE_STR, or DTYPE_BOOL).

Returns: Short dtype name ("f64", "i64", "str", or "bool").

### `dataFormatFloat`

```up
func dataFormatFloat(v: float, decimals: int) -> str
```

Format a float64 with compact decimal precision, trimming trailing zeros.

Parameters:
- `v`: Floating-point value to format.
- `decimals`: Maximum number of decimal places.

Returns: Formatted string representation.

### `dataFloatBitsToSortKey`

```up
func dataFloatBitsToSortKey(bits: int, ascending: bool) -> int
```

Convert raw IEEE-754 float64 bit pattern into a total-order signed int64 sort key.

Parameters:
- `bits`: Raw 64-bit IEEE-754 representation read as signed int64.
- `ascending`: Sort ascending when true, descending when false.

Returns: Order-preserving signed int64 key.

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

Direct in-place mergesort of row indices using string keys and null-last ordering.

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

In-place argsort of row indices using string keys and null-last ordering (uses dictionary rank acceleration for low-cardinality columns).

Parameters:
- `vals`: String sort keys.
- `valid`: Validity mask aligned with vals (empty means all valid).
- `ascending`: Sort ascending when true, descending when false.

Returns: Permutation list of row indices.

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

Typed columnar vector with null validity bitmap, optional dictionary string encoding, arithmetic ops, string ops, and window functions.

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

### `Series.init`

```up
func Series.init(name: str, dtype: int, fvals: List<float>, ivals: List<int>, svals: List<str>, bvals: List<bool>, valid: List<bool>) -> Series
```

Construct a Series from explicit typed backing buffers and validity mask.

Parameters:
- `name`: Column name.
- `dtype`: Column dtype tag (DTYPE_FLOAT, DTYPE_INT, DTYPE_STR, or DTYPE_BOOL).
- `fvals`: Float64 backing buffer (used when dtype == DTYPE_FLOAT).
- `ivals`: Int64 backing buffer (used when dtype == DTYPE_INT).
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

Read element i as float64 (converts int and bool cleanly).

Parameters:
- `i`: Zero-based element index.

Returns: Numeric float64 value.

### `Series.atInt`

```up
func Series.atInt(i: int) -> int
```

Read element i as int64.

Parameters:
- `i`: Zero-based element index.

Returns: Integer value.

### `Series.atStr`

```up
func Series.atStr(i: int) -> str
```

Read element i as string ("null" when missing).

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

### `Series.takePtr`

```up
func Series.takePtr(pIdx: Ptr, n: int, allNonNeg: bool) -> Series
```

Gather elements using a raw int64 row index pointer (supports parallel fast paths for dense non-null columns).

Parameters:
- `pIdx`: Raw pointer to n int64 row indices.
- `n`: Number of rows to gather.
- `allNonNeg`: True when caller guarantees every index in pIdx is in [0, this.nrows).

Returns: Gathered Series preserving name, dtype, and dictionary encoding.

### `Series.take`

```up
func Series.take(indices: List<int>) -> Series
```

Gather elements at the given row indices into a new Series.

Parameters:
- `indices`: Row indices to select (negative index yields a null entry).

Returns: Gathered Series preserving name and dtype.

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

### `Series.astypeFloat`

```up
func Series.astypeFloat() -> Series
```

Cast the Series to float64 while preserving nulls.

Returns: Float64 Series.

### `Series.astypeStr`

```up
func Series.astypeStr() -> Series
```

Cast the Series to string while preserving nulls.

Returns: String Series.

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

### `Series.ewmMean`

```up
func Series.ewmMean(alpha: float) -> Series
```

Compute exponentially weighted moving average (EWMA) with smoothing factor alpha.

Parameters:
- `alpha`: Smoothing weight in (0, 1].

Returns: Float64 EWMA Series.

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

### `Series.ewmStd`

```up
func Series.ewmStd(alpha: float) -> Series
```

Compute exponentially weighted moving standard deviation with smoothing factor alpha.

Parameters:
- `alpha`: Smoothing weight in (0, 1].

Returns: Exponentially weighted moving standard deviation Series.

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

### `Series.isin`

```up
func Series.isin(targets: List<str>) -> List<bool>
```

Test membership of each entry against a list of allowed string values.

Parameters:
- `targets`: Allowed string values.

Returns: Boolean mask indicating membership.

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

### `Series.astypeInt`

```up
func Series.astypeInt() -> Series
```

Cast Series values to 64-bit signed integer preserving null positions.

Returns: Converted int64 Series.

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

### `Series.mapFloat`

```up
func Series.mapFloat(fn: (float) -> float) -> Series
```

Transform every valid numeric entry with a user closure while preserving nulls.

Parameters:
- `fn`: Transformation closure taking float and returning float.

Returns: Transformed float64 Series.

### `Series.mapStr`

```up
func Series.mapStr(fn: (str) -> str) -> Series
```

Transform every valid string entry with a user closure while preserving nulls.

Parameters:
- `fn`: Transformation closure taking str and returning str.

Returns: Transformed string Series.

### `Series.filterFloat`

```up
func Series.filterFloat(pred: (float) -> bool) -> Series
```

Filter Series entries using a numeric predicate closure.

Parameters:
- `pred`: Predicate closure taking float and returning bool.

Returns: Filtered Series containing only matching non-null entries.

### `Series.filterStr`

```up
func Series.filterStr(pred: (str) -> bool) -> Series
```

Filter Series entries using a string predicate closure.

Parameters:
- `pred`: Predicate closure taking str and returning bool.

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

### `seriesFloat`

```up
func seriesFloat(name: str, vals: List<float>) -> Series
```

Create a float64 Series (zero-overhead omitted validity bitmap when no NaN values exist; IEEE-754 NaN entries are marked null).

Parameters:
- `name`: Column name.
- `vals`: Float64 data values.

Returns: Constructed float64 Series.

### `seriesNullableFloat`

```up
func seriesNullableFloat(name: str, vals: List<float>, valid: List<bool>) -> Series
```

Create a nullable float64 Series with an explicit validity bitmap (IEEE-754 NaN entries are also normalized to null).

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

<a id="dataframe"></a>
## DataFrame & DataRow

Fluent chainable tabular container, DataRow upquery views, filtering, sorting, reshaping, stats, joins, I/O, and parallel reductions.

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

Read a column value at this row as float64.

Parameters:
- `colName`: Column name.

Returns: Float64 cell value.

### `DataRow.f`

```up
func DataRow.f(colName: str) -> float
```

Short alias for float(colName) for concise upquery and lambda expressions.

Parameters:
- `colName`: Column name.

Returns: Float64 cell value.

### `DataRow.int`

```up
func DataRow.int(colName: str) -> int
```

Read a column value at this row as int64.

Parameters:
- `colName`: Column name.

Returns: Int64 cell value.

### `DataRow.i`

```up
func DataRow.i(colName: str) -> int
```

Short alias for int(colName) for concise upquery and lambda expressions.

Parameters:
- `colName`: Column name.

Returns: Int64 cell value.

### `DataRow.str`

```up
func DataRow.str(colName: str) -> str
```

Read a column value at this row as string.

Parameters:
- `colName`: Column name.

Returns: String cell representation.

### `DataRow.s`

```up
func DataRow.s(colName: str) -> str
```

Short alias for str(colName) for concise upquery and lambda expressions.

Parameters:
- `colName`: Column name.

Returns: String cell representation.

### `DataRow.bool`

```up
func DataRow.bool(colName: str) -> bool
```

Read a column value at this row as boolean.

Parameters:
- `colName`: Column name.

Returns: Boolean cell value.

### `DataRow.b`

```up
func DataRow.b(colName: str) -> bool
```

Short alias for bool(colName) for concise upquery and lambda expressions.

Parameters:
- `colName`: Column name.

Returns: Boolean cell value.

### `DataRow.isNull`

```up
func DataRow.isNull(colName: str) -> bool
```

Return true when the specified column cell at this row is null.

Parameters:
- `colName`: Column name.

Returns: True when null.

### `DataRow.has`

```up
func DataRow.has(colName: str) -> bool
```

Check whether a column exists on the parent DataFrame.

Parameters:
- `colName`: Column name.

Returns: True when present.

### `DataRow.columns`

```up
func DataRow.columns() -> List<str>
```

Return ordered column names available on this row.

Returns: List of column names.

### `DataRow.toMap`

```up
func DataRow.toMap() -> Map<str,
```

Materialize this row as a Map<str, str> of column names to string values.

Returns: Column-to-value string map.

### `DataRow.toStr`

```up
func DataRow.toStr() -> str
```

Format this row as a compact key-value summary string.

Returns: Human-readable row string.

### `dfSliceCol`

```up
func dfSliceCol(col: Series, start: int, end: int) -> Series
```

Slice a single Series column over [start, end).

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

### `DataFrame.columns`

```up
func DataFrame.columns() -> List<str>
```

Return the ordered list of column names.

Returns: Column name list.

### `DataFrame.dtypes`

```up
func DataFrame.dtypes() -> List<str>
```

Return the ordered list of column dtype labels ("f64", "i64", "str", "bool").

Returns: List of dtype strings.

### `DataFrame.hasCol`

```up
func DataFrame.hasCol(name: str) -> bool
```

Check whether a column with the given name exists.

Parameters:
- `name`: Column name to look up.

Returns: True if present.

### `DataFrame.colIndex`

```up
func DataFrame.colIndex(name: str) -> int
```

Return the zero-based index of a column, or -1 if missing.

Parameters:
- `name`: Column name.

Returns: Column index or -1.

### `DataFrame.col`

```up
func DataFrame.col(name: str) -> Series
```

Retrieve a column Series by name (throws when absent).

Parameters:
- `name`: Column name.

Returns: Matching Series.

### `DataFrame.info`

```up
func DataFrame.info() -> str
```

Return a human-readable schema and null summary string.

Returns: Multi-line schema summary.

### `DataFrame.select`

```up
func DataFrame.select(names: List<str>) -> DataFrame
```

Select a subset of columns in the requested order.

Parameters:
- `names`: Ordered column names to keep.

Returns: Projected DataFrame.

### `DataFrame.dropCols`

```up
func DataFrame.dropCols(names: List<str>) -> DataFrame
```

Drop one or more columns by name.

Parameters:
- `names`: Column names to exclude.

Returns: DataFrame without the specified columns.

### `DataFrame.rename`

```up
func DataFrame.rename(oldName: str, newName: str) -> DataFrame
```

Rename a single column from oldName to newName.

Parameters:
- `oldName`: Existing column name.
- `newName`: Replacement column name.

Returns: DataFrame with renamed column.

### `DataFrame.withCol`

```up
func DataFrame.withCol(s: Series) -> DataFrame
```

Add a new column or replace an existing column with the same name.

Parameters:
- `s`: Series to insert or overwrite.

Returns: Updated DataFrame.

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

### `DataFrame.sortByMulti`

```up
func DataFrame.sortByMulti(colNames: List<str>, ascendingList: List<bool>) -> DataFrame
```

Sort rows by multiple columns in priority order (parallel bucket + radix sort for dictionary/numeric keys).

Parameters:
- `colNames`: Ordered list of sort key column names.
- `ascendingList`: Per-column ascending flags (defaults to ascending when shorter than colNames).

Returns: Multi-key sorted DataFrame.

### `DataFrame.sample`

```up
func DataFrame.sample(k: int, seed: int) -> DataFrame
```

Deterministically draw up to k rows without replacement using a seeded linear congruential generator.

Parameters:
- `k`: Number of rows to sample.
- `seed`: Deterministic RNG seed.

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

### `DataFrame.valueCounts`

```up
func DataFrame.valueCounts(colName: str) -> DataFrame
```

Compute a frequency table DataFrame (value, count, proportion) for a single column.

Parameters:
- `colName`: Target column name.

Returns: Frequency summary DataFrame sorted descending by count.

### `DataFrame.explode`

```up
func DataFrame.explode(colName: str, sep: str) -> DataFrame
```

Split delimited string entries in colName into multiple rows while duplicating other columns.

Parameters:
- `colName`: Column containing delimited tokens.
- `sep`: Token separator (for example "," or "|").

Returns: Exploded DataFrame.

### `DataFrame.dropna`

```up
func DataFrame.dropna() -> DataFrame
```

Drop any row containing at least one null value across all columns.

Returns: DataFrame with complete rows only.

### `DataFrame.dropDuplicates`

```up
func DataFrame.dropDuplicates(subset: List<str>) -> DataFrame
```

Drop duplicate rows based on a subset of key columns (all columns when subset is empty).

Parameters:
- `subset`: Key column names to deduplicate on (empty means all columns).

Returns: Deduplicated DataFrame preserving first occurrence.

### `DataFrame.sortBy`

```up
func DataFrame.sortBy(colName: str, ascending: bool) -> DataFrame
```

Sort all rows by a single column (nulls always placed last).

Parameters:
- `colName`: Column name to sort by.
- `ascending`: Sort ascending when true, descending when false.

Returns: Sorted DataFrame.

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

Export all rows as List<DataRow> for native `upquery` (`from r in df.rows() where ... orderby ... select r`).

Returns: List of DataRow views over this DataFrame.

### `DataFrame.takeRows`

```up
func DataFrame.takeRows(picked: List<DataRow>) -> DataFrame
```

Materialize a new DataFrame by taking row indices from a `List<DataRow>` produced by `upquery` on this frame.

Parameters:
- `picked`: List of DataRow views originating from this DataFrame.

Returns: DataFrame containing the selected rows in order.

### `DataFrame.queryRows`

```up
func DataFrame.queryRows(fn: (List<DataRow>) -> List<DataRow>) -> DataFrame
```

Embed a native `upquery` expression directly inside a fluent DataFrame chain without breaking the pipeline.

Parameters:
- `fn`: Closure mapping `List<DataRow>` to `List<DataRow>` (e.g. `rows => from r in rows where ... select r`).

Returns: Resulting DataFrame ready for further chaining.

### `DataFrame.toRecords`

```up
func DataFrame.toRecords() -> List<Map<str,
```

Export all rows as a list of column-to-string maps (Pandas `df.to_dict("records")` equivalent).

Returns: List of row maps.

### `DataFrame.query`

```up
func DataFrame.query(expr: str) -> DataFrame
```

Filter rows using a Pandas-style declarative boolean query expression (e.g. "revenue > 250 and region == 'apac'").

Parameters:
- `expr`: Boolean query expression.

Returns: Filtered DataFrame.

### `DataFrame.assignExpr`

```up
func DataFrame.assignExpr(colName: str, expr: str) -> DataFrame
```

Compute and attach a column using a vectorized arithmetic/function expression.

Parameters:
- `colName`: Destination column name.
- `expr`: Column expression (e.g. "revenue - cost").

Returns: New DataFrame with colName attached.

### `DataFrame.eval`

```up
func DataFrame.eval(script: str) -> DataFrame
```

Evaluate one or more semicolon/newline-separated `col = expr` assignments sequentially (Pandas `df.eval`).

Parameters:
- `script`: Assignment script (e.g. "margin = revenue - cost; pct = margin / revenue * 100").

Returns: New DataFrame with all computed columns attached.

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

### `DataFrame.assignFloat`

```up
func DataFrame.assignFloat(colName: str, fn: (DataRow) -> float) -> DataFrame
```

Compute and attach a float64 column from a row closure (`df.assignFloat("net", r => r.f("rev") - r.f("cost"))`).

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

### `DataFrame.withCols`

```up
func DataFrame.withCols(seriesList: List<Series>) -> DataFrame
```

Attach or replace multiple Series columns in a single fluent step.

Parameters:
- `seriesList`: Ordered list of Series to add or replace.

Returns: Updated DataFrame.

### `DataFrame.renameCols`

```up
func DataFrame.renameCols(mapping: Map<str, str>) -> DataFrame
```

Rename multiple columns simultaneously via a mapping (Pandas `df.rename(columns={...})`).

Parameters:
- `mapping`: Map from old column names to new column names.

Returns: DataFrame with renamed columns.

### `DataFrame.exclude`

```up
func DataFrame.exclude(names: List<str>) -> DataFrame
```

Concise alias for dropCols(names) excluding the specified columns.

Parameters:
- `names`: Column names to exclude.

Returns: DataFrame excluding the specified columns.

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

### `DataFrame.dropnaCols`

```up
func DataFrame.dropnaCols(subset: List<str>) -> DataFrame
```

Drop rows where any column in subset is null (Pandas `df.dropna(subset=[...])`).

Parameters:
- `subset`: Column names to inspect for nulls.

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

### `DataFrame.duplicated`

```up
func DataFrame.duplicated(subset: List<str>) -> List<bool>
```

Return a boolean mask marking duplicate rows (true for second and subsequent occurrences) on subset columns.

Parameters:
- `subset`: Key columns (all columns when empty).

Returns: Boolean duplicate indicator list.

### `DataFrame.distinct`

```up
func DataFrame.distinct() -> DataFrame
```

Deduplicate rows across all columns.

Returns: Deduplicated DataFrame.

### `DataFrame.sampleFrac`

```up
func DataFrame.sampleFrac(frac: float, seed: int) -> DataFrame
```

Sample a fraction frac in (0, 1] of rows deterministically using seed (Pandas/Dask `sample(frac=...)`).

Parameters:
- `frac`: Sampling fraction in [0.0, 1.0].
- `seed`: Deterministic PRNG seed.

Returns: Sampled DataFrame.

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

### `DataFrame.groupBy`

```up
func DataFrame.groupBy(keyCol: str) -> GroupBy
```

Partition this DataFrame into groups by keyCol for fluent GroupBy chaining (`df.groupBy("region").sum("rev")`).

Parameters:
- `keyCol`: Grouping key column name.

Returns: GroupBy handle.

### `DataFrame.groupByMulti`

```up
func DataFrame.groupByMulti(keyCols: List<str>) -> GroupBy
```

Partition this DataFrame into groups by multiple key columns joined with "|".

Parameters:
- `keyCols`: Ordered list of grouping column names.

Returns: GroupBy handle.

### `DataFrame.join`

```up
func DataFrame.join(right: DataFrame, keyCol: str, how: str) -> DataFrame
```

Perform a fluent relational hash join on a shared key column (`df.join(other, "id", "inner")`).

Parameters:
- `right`: Right-hand DataFrame.
- `keyCol`: Shared join key column name.
- `how`: Join type ("inner", "left", "right", "outer", "semi", "anti", "cross").

Returns: Joined DataFrame.

### `DataFrame.joinOn`

```up
func DataFrame.joinOn(right: DataFrame, leftKey: str, rightKey: str, how: str) -> DataFrame
```

Perform a fluent relational hash join on differently named left and right key columns.

Parameters:
- `right`: Right-hand DataFrame.
- `leftKey`: Join key column in this DataFrame.
- `rightKey`: Join key column in right DataFrame.
- `how`: Join type ("inner", "left", "right", "outer", "semi", "anti", "cross").

Returns: Joined DataFrame.

### `DataFrame.merge`

```up
func DataFrame.merge(right: DataFrame, leftKey: str, rightKey: str, how: str) -> DataFrame
```

Pandas-style alias for joinOn(right, leftKey, rightKey, how).

Parameters:
- `right`: Right-hand DataFrame.
- `leftKey`: Left join key column name.
- `rightKey`: Right join key column name.
- `how`: Join type ("inner", "left", "right", "outer", "semi", "anti", "cross").

Returns: Joined DataFrame.

### `DataFrame.joinAsof`

```up
func DataFrame.joinAsof(right: DataFrame, keyCol: str, direction: str) -> DataFrame
```

Perform a fluent nearest-key as-of join against right on keyCol.

Parameters:
- `right`: Sorted right-hand DataFrame.
- `keyCol`: Numeric timestamp/order key column name.
- `direction`: Match direction ("backward", "forward", "nearest").

Returns: As-of joined DataFrame.

### `DataFrame.concat`

```up
func DataFrame.concat(other: DataFrame) -> DataFrame
```

Vertically concatenate another DataFrame with matching schema.

Parameters:
- `other`: Bottom DataFrame to append.

Returns: Combined DataFrame.

### `DataFrame.concatCols`

```up
func DataFrame.concatCols(other: DataFrame) -> DataFrame
```

Horizontally concatenate another DataFrame with equal row count.

Parameters:
- `other`: Right-hand DataFrame columns to append.

Returns: Combined DataFrame.

### `DataFrame.melt`

```up
func DataFrame.melt(idCols: List<str>, valueCols: List<str>) -> DataFrame
```

Unpivot wide value columns into long format (`variable`, `value`).

Parameters:
- `idCols`: Identifier columns preserved verbatim.
- `valueCols`: Value columns stacked into long rows.

Returns: Melted DataFrame.

### `DataFrame.pivot`

```up
func DataFrame.pivot(indexCol: str, pivotCol: str, valueCol: str) -> DataFrame
```

Pivot long rows into wide format using sum aggregation.

Parameters:
- `indexCol`: Row key column name.
- `pivotCol`: Category column whose distinct values become output columns.
- `valueCol`: Numeric column to aggregate.

Returns: Pivoted DataFrame.

### `DataFrame.pivotTable`

```up
func DataFrame.pivotTable(indexCol: str, pivotCol: str, valueCol: str, agg: str) -> DataFrame
```

Pivot long rows into wide format using a configurable aggregation ("sum", "mean", "min", "max", "count").

Parameters:
- `indexCol`: Row key column name.
- `pivotCol`: Category column whose distinct values become output columns.
- `valueCol`: Numeric column to aggregate.
- `agg`: Aggregation method ("sum", "mean", "min", "max", "count").

Returns: Pivoted DataFrame.

### `DataFrame.crosstab`

```up
func DataFrame.crosstab(rowCol: str, colCol: str) -> DataFrame
```

Compute a contingency frequency crosstab between rowCol and colCol.

Parameters:
- `rowCol`: Row category column.
- `colCol`: Column category column.

Returns: Frequency crosstab DataFrame.

### `DataFrame.aggCol`

```up
func DataFrame.aggCol(colName: str, metrics: List<str>) -> DataFrame
```

Compute whole-frame summary aggregations for a numeric column as a 1-row DataFrame.

Parameters:
- `colName`: Numeric column name.
- `metrics`: Metric names ("count", "sum", "mean", "min", "max", "std", "median").

Returns: Single-row DataFrame with one column per metric.

### `DataFrame.lazy`

```up
func DataFrame.lazy() -> LazyFrame
```

Enter a deferred Polars-style LazyFrame pipeline (`df.lazy().query(...).collect()`).

Returns: LazyFrame wrapping this DataFrame.

### `DataFrame.repartition`

```up
func DataFrame.repartition(npartitions: int) -> PartitionedFrame
```

Split this DataFrame into a Dask-style parallel PartitionedFrame (`df.repartition(4).sumPar("rev")`).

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

### `DataFrame.toCsv`

```up
func DataFrame.toCsv() -> str
```

Serialize this DataFrame to an RFC 4180 CSV string.

Returns: CSV text.

### `DataFrame.toTsv`

```up
func DataFrame.toTsv() -> str
```

Serialize this DataFrame to a tab-separated TSV string.

Returns: TSV text.

### `DataFrame.toJson`

```up
func DataFrame.toJson() -> str
```

Serialize this DataFrame to a JSON array of row objects.

Returns: JSON text.

### `DataFrame.toJsonl`

```up
func DataFrame.toJsonl() -> str
```

Serialize this DataFrame to newline-delimited JSON (JSONL).

Returns: JSONL text.

### `DataFrame.toUpdf`

```up
func DataFrame.toUpdf() -> Bytes
```

Encode this DataFrame into the compact parallel-striped `.updf` binary format.

Returns: Encoded UPDF Bytes.

### `DataFrame.writeCsv`

```up
func DataFrame.writeCsv(path: str) -> DataFrame
```

Write this DataFrame as a CSV file and return `this` for continued fluent chaining.

Parameters:
- `path`: Destination .csv path.

Returns: This DataFrame.

### `DataFrame.writeTsv`

```up
func DataFrame.writeTsv(path: str) -> DataFrame
```

Write this DataFrame as a TSV file and return `this` for continued fluent chaining.

Parameters:
- `path`: Destination .tsv path.

Returns: This DataFrame.

### `DataFrame.writeJson`

```up
func DataFrame.writeJson(path: str) -> DataFrame
```

Write this DataFrame as a JSON file and return `this` for continued fluent chaining.

Parameters:
- `path`: Destination .json path.

Returns: This DataFrame.

### `DataFrame.writeJsonl`

```up
func DataFrame.writeJsonl(path: str) -> DataFrame
```

Write this DataFrame as a JSONL file and return `this` for continued fluent chaining.

Parameters:
- `path`: Destination .jsonl path.

Returns: This DataFrame.

### `DataFrame.writeUpdf`

```up
func DataFrame.writeUpdf(path: str) -> DataFrame
```

Write this DataFrame as a binary `.updf` file and return `this` for continued fluent chaining.

Parameters:
- `path`: Destination .updf path.

Returns: This DataFrame.

### `DataFrame.toToml`

```up
func DataFrame.toToml() -> str
```

Serialize this DataFrame to TOML format (`[[rows]]` array-of-tables).

Returns: TOML string.

### `DataFrame.writeToml`

```up
func DataFrame.writeToml(path: str) -> DataFrame
```

Write this DataFrame as a TOML file and return `this` for continued fluent chaining.

Parameters:
- `path`: Destination .toml path.

Returns: This DataFrame.

### `DataFrame.toYaml`

```up
func DataFrame.toYaml() -> str
```

Serialize this DataFrame to YAML format (sequence of row mappings).

Returns: YAML string.

### `DataFrame.writeYaml`

```up
func DataFrame.writeYaml(path: str) -> DataFrame
```

Write this DataFrame as a YAML file and return `this` for continued fluent chaining.

Parameters:
- `path`: Destination .yaml path.

Returns: This DataFrame.

### `DataFrame.toXlsx`

```up
func DataFrame.toXlsx(sheetName: str) -> Bytes
```

Encode this DataFrame as a single-sheet `.xlsx` spreadsheet payload.

Parameters:
- `sheetName`: Output worksheet name (defaults to "Sheet1" when empty).

Returns: Encoded .xlsx Bytes.

### `DataFrame.writeXlsx`

```up
func DataFrame.writeXlsx(path: str, sheetName: str) -> DataFrame
```

Write this DataFrame as an `.xlsx` file and return `this` for continued fluent chaining.

Parameters:
- `path`: Destination .xlsx path.
- `sheetName`: Output worksheet name (defaults to "Sheet1" when empty).

Returns: This DataFrame.

### `DataFrame.toTable`

```up
func DataFrame.toTable(maxRows: int, ansi: bool) -> str
```

Render this DataFrame as a Unicode box-drawing terminal table.

Parameters:
- `maxRows`: Maximum rows to display.
- `ansi`: Enable ANSI color highlighting when true.

Returns: Rendered terminal table string.

### `DataFrame.toUpnoteTableJson`

```up
func DataFrame.toUpnoteTableJson() -> str
```

Serialize this DataFrame into the upnote structured table MIME JSON payload.

Returns: JSON payload string.

### `DataFrame.show`

```up
func DataFrame.show(maxRows: int) -> DataFrame
```

Print a formatted terminal preview of up to maxRows and return `this` for mid-chain debugging.

Parameters:
- `maxRows`: Maximum rows to display.

Returns: This DataFrame.

### `dfFromRows`

```up
func dfFromRows(rows: List<DataRow>) -> DataFrame
```

Construct a DataFrame from a `List<DataRow>` produced by native `upquery` (`from r in df.rows() where ... select r`).

Parameters:
- `rows`: Ordered list of DataRow views.

Returns: Materialized DataFrame preserving column dtypes and null masks.

### `dfFromRecords`

```up
func dfFromRecords(records: List<Map<str, str>>) -> DataFrame
```

Construct a typed DataFrame from a list of string-valued record maps (e.g. from `upquery` map projections).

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

### `dfConcatRows`

```up
func dfConcatRows(a: DataFrame, b: DataFrame) -> DataFrame
```

Vertically concatenate two DataFrames with identical schemas.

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

### `dfMelt`

```up
func dfMelt(df: DataFrame, idCols: List<str>, valueCols: List<str>) -> DataFrame
```

Unpivot a wide DataFrame into long format (idCols + variable + value).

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

Hash-partitioned group aggregations (count, sum, mean, min, max, std, median, and multi-metric summary).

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
## Relational Hash Joins

Inner, left, right, outer, semi, anti, and cross joins with automatic column collision suffixes.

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

### `dfJoinIntUniqueFast`

```up
func dfJoinIntUniqueFast(left: DataFrame, right: DataFrame, leftKey: str, rightKey: str, how: str, handled: Ptr) -> DataFrame
```

Fast parallel int64 inner/left join path for unique right-side keys (returns empty DataFrame sentinel when fallback is needed).

Parameters:
- `left`: Left DataFrame.
- `right`: Right DataFrame.
- `leftKey`: Join key column in left.
- `rightKey`: Join key column in right.
- `how`: Join mode ("inner" or "left").
- `handled`: Out flag pointer (writeI64(0, 1) when fast path succeeded).

Returns: Joined DataFrame when handled == 1.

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
- `how`: Join mode: "inner", "left", "right", "outer", "semi", "anti", or "cross".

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
- `how`: Join mode: "inner", "left", "right", "outer", "semi", "anti", or "cross".

Returns: Joined DataFrame.

### `dfJoinAsof`

```up
func dfJoinAsof(left: DataFrame, right: DataFrame, keyCol: str, direction: str) -> DataFrame
```

Perform an ordered as-of join matching each numeric left key to the closest right key.

Parameters:
- `left`: Left DataFrame containing numeric keyCol.
- `right`: Right DataFrame containing numeric keyCol.
- `keyCol`: Shared numeric ordering key column (such as timestamp).
- `direction`: Match direction: "backward" (<= left), "forward" (>= left), or "nearest".

Returns: Left-aligned DataFrame enriched with matched right columns.

<a id="codec"></a>
## CSV & TSV Parallel Codec

Multi-threaded 64-bit SWAR CSV/TSV parser, RFC 4180 multi-line/BOM fallback, projection pushdown, and type inference.

### `dataStripBom`

```up
func dataStripBom(text: str) -> str
```

Strip a leading UTF-8 Byte Order Mark (BOM, 0xEF 0xBB 0xBF) from a text string if present.

Parameters:
- `text`: Input UTF-8 string.

Returns: String without leading UTF-8 BOM.

### `splitDelimitedRecords`

```up
func splitDelimitedRecords(text: str) -> List<str>
```

Split RFC 4180 delimited text into logical records while preserving newlines inside double-quoted fields.

Parameters:
- `text`: Raw delimited text (leading UTF-8 BOM is stripped automatically).

Returns: Non-empty logical CSV/TSV record strings.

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

### `parseDelimitedLine`

```up
func parseDelimitedLine(line: str, sep: str) -> List<str>
```

Parse a single delimited RFC 4180 record line into fields.

Parameters:
- `line`: Single text line without trailing newline.
- `sep`: Field delimiter character (for example "," or "\t").

Returns: List of unescaped field strings.

### `dataFastTrim`

```up
func dataFastTrim(s: str) -> str
```

Trim surrounding ASCII whitespace only when leading or trailing whitespace is present.

Parameters:
- `s`: Input string.

Returns: Trimmed string (returns input unchanged when no outer whitespace exists).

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

### `csvParseChunkWorker`

```up
func csvParseChunkWorker(p: Ptr, start: int, end: int, safeEnd8: int, sepByte: int, nc: int, rowStart: int, pColDesc: Ptr, dictMask: int) -> int
```

Worker helper parsing an unquoted byte chunk [start, end) directly into pre-allocated typed column buffers using 64-bit SWAR fast paths.

Parameters:
- `p`: Raw CSV bytes pointer (guaranteed NUL-terminated at file end).
- `start`: Inclusive chunk byte offset.
- `end`: Exclusive chunk byte offset.
- `safeEnd8`: Highest byte offset where readI64(pos) stays strictly inside the allocated buffer (totalLen - 8).
- `sepByte`: Delimiter ASCII byte.
- `nc`: Total column count.
- `rowStart`: Starting output row index for this chunk.
- `pColDesc`: Contiguous column descriptor array (nc * 24 bytes: [dtype:i64, dstPtr:Ptr, dTab:Ptr]).
- `dictMask`: Hash table mask (cap - 1, where each slot is 32 bytes: [off:i64, len:i64, code:i64, key64:i64]).

Returns: Number of rows parsed, or negative error code (-1=null/parse fail, -2=unseen dict string).

### `buildInferredSeries`

```up
func buildInferredSeries(name: str, cells: List<str>) -> Series
```

Infer the narrowest dtype for a column of raw cell strings and build a typed Series (dictionary-encodes low-cardinality strings).

Parameters:
- `name`: Column header name.
- `cells`: Raw cell strings for each row.

Returns: Typed Series (bool, int, float, or str).

### `parseDelimitedLegacy`

```up
func parseDelimitedLegacy(text: str, sep: str) -> DataFrame
```

RFC 4180 fallback parser handling quoted fields, embedded newlines/delimiters, UTF-8 BOM, and arbitrary null/widening edge cases.

Parameters:
- `text`: Full delimited text payload.
- `sep`: Field separator ("," for CSV, "\t" for TSV).

Returns: Parsed DataFrame.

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
- `pDst`: Destination buffer pointer (at offset 0 of full file buffer).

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

Parallel row-group striped LZ4 + xxhash64 `.updf` v3/v2 containers with legacy v1 zlib compatibility.

### `updfDecodeNumericWorker`

```up
func updfDecodeNumericWorker(pFile: Ptr, colOff: int, compLen: int, expectedHash: int, kind: int, hasNulls: int, codeWidth: int, nr: int, pValDst: Ptr, pNullDst: Ptr, dictMetaOff: int) -> int
```

Worker helper verifying xxhash64, LZ4-decompressing, and unpacking a single UPDF v2 numeric/bool/dict-codes column block.

Parameters:
- `pFile`: Raw file pointer.
- `colOff`: Byte offset of compressed column block.
- `compLen`: Compressed byte length.
- `expectedHash`: Expected xxhash64 of compressed block.
- `kind`: Column storage tag (0=f64, 1=i64, 3=bool, 4=str_dict, 5=i32_packed).
- `hasNulls`: 1 when validity bitmap precedes values, 0 otherwise.
- `codeWidth`: Code width (1 or 4) for str_dict columns.
- `nr`: Row count.
- `pValDst`: Destination buffer pointer for column values (or codes).
- `pNullDst`: Destination List<bool> pointer when hasNulls == 1.
- `dictMetaOff`: Output byte offset within decompressed block where dict metadata ends (ignored when kind != 4).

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

Worker helper verifying xxhash64, LZ4-decompressing a single stripe payload, and unpacking all columns into destination buffers.

Parameters:
- `pFile`: Raw file pointer.
- `stripeOff`: Byte offset of stripe payload in file.
- `stripeLen`: Total byte length of stripe payload.
- `expectedHash`: Expected xxhash64 of stripe payload.
- `rowStart`: Starting global row index of this stripe.
- `rowCount`: Number of rows in this stripe.
- `nc`: Column count.
- `pColDesc`: Column descriptor array (nc * 24 bytes: [kind:i64, codeWidth:i64, pDst:Ptr]).

Returns: 1 on success, negative on checksum mismatch.

### `encodeUpdfStriped`

```up
func encodeUpdfStriped(df: DataFrame) -> Bytes
```

Encode a large dense DataFrame into UPDF v3 striped parallel columnar format ("UPD3").

Parameters:
- `df`: Input DataFrame (nr >= 32768, all dense non-null columns).

Returns: Encoded UPDF v3 Bytes.

### `decodeUpdfStriped`

```up
func decodeUpdfStriped(data: Bytes) -> DataFrame
```

Decode a UPDF v3 ("UPD3") striped parallel columnar container with parallel xxhash64 + LZ4 verification.

Parameters:
- `data`: Binary .updf payload starting with "UPD3".

Returns: Decoded DataFrame.

### `encodeUpdf`

```up
func encodeUpdf(df: DataFrame) -> Bytes
```

Encode a DataFrame into a native binary columnar .updf container (uses striped parallel UPDF v3 for large dense tables, UPDF v2 otherwise).

Parameters:
- `df`: Input DataFrame.

Returns: Binary .updf payload as Bytes.

### `decodeUpdf`

```up
func decodeUpdf(data: Bytes) -> DataFrame
```

Decode a UPDF v2 or legacy UPDF v1 binary container back into a typed DataFrame with integrity verification.

Parameters:
- `data`: Binary .updf payload.

Returns: Decoded DataFrame.

### `writeUpdf`

```up
func writeUpdf(path: str, df: DataFrame) -> nil
```

Write a DataFrame to a compressed UPDF v2 file on disk.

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

<a id="lazy"></a>
## Lazy Query Planner and Partitioned Frames

Deferred LazyFrame optimization with predicate pushdown plus Dask-style PartitionedFrame parallel reductions via upflow.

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

### `LazyOp.describe`

```up
func LazyOp.describe() -> str
```

Format a single-line human-readable plan description for explain().

Returns: Operator description string.

### `LazyFrame`

```up
class LazyFrame
```

Deferred tabular query plan supporting predicate pushdown, projection pushdown, expression queries, and collection.

Fields:
- `sourceDf: DataFrame`
- `sourceCsvPath: str`
- `hasSourceDf: bool`
- `ops: List<LazyOp>`

### `LazyFrame.init`

```up
func LazyFrame.init(sourceDf: DataFrame, sourceCsvPath: str, hasSourceDf: bool, ops: List<LazyOp>) -> LazyFrame
```

Create a LazyFrame backed by an in-memory DataFrame or CSV file path.

Parameters:
- `sourceDf`: Backing DataFrame (ignored when hasSourceDf is false).
- `sourceCsvPath`: Backing CSV path (used when hasSourceDf is false).
- `hasSourceDf`: True when backed by an eager DataFrame.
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
- `expr`: Boolean query string (e.g. "revenue > 250 and region == 'apac'").

Returns: Updated LazyFrame.

### `LazyFrame.assignExpr`

```up
func LazyFrame.assignExpr(colName: str, expr: str) -> LazyFrame
```

Queue a computed column expression assignment.

Parameters:
- `colName`: Destination column name.
- `expr`: Column expression string (e.g. "revenue - cost").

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

Compute minimal source columns required by the query plan (returns empty list when all columns are needed).

Returns: List of required source column names for projection pushdown, or empty list if full scan required.

### `LazyFrame.optimizedOps`

```up
func LazyFrame.optimizedOps() -> List<LazyOp>
```

Optimize the operator queue by pushing pre-barrier filter predicates ahead of sorts and projections where safe.

Returns: Optimized operator list.

### `LazyFrame.explain`

```up
func LazyFrame.explain() -> str
```

Format the optimized logical query plan for inspection and debugging.

Returns: Multi-line query plan string.

### `LazyFrame.collect`

```up
func LazyFrame.collect() -> DataFrame
```

Materialize the optimized query plan into a concrete DataFrame (applies projection & predicate pushdown).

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
- `fn`: Closure mapping List<DataRow> -> List<DataRow> (e.g. `rows => from r in rows where ... select r`).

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

Create a LazyFrame that scans a CSV file from disk upon collect() with projection pushdown.

Parameters:
- `path`: Filesystem path to a .csv file.

Returns: LazyFrame handle.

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

Unicode box-drawing terminal table renderer and upnote structured MIME serializer.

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
