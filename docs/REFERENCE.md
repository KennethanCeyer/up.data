# up.data API Reference

Complete API reference for `up.data` covering 254 exported symbols across 8 modules.

## Modules

| Module | Source | Symbols | Description |
| --- | --- | ---: | --- |
| [Package Entry Point](#mod) | `src/mod.up` | 1 | Unified re-export of all up.data subsystems and package version metadata. |
| [Typed Series](#series) | `src/series.up` | 102 | Columnar vectors with null masks, arithmetic, statistics, string ops, rolling windows, and sorting. |
| [DataFrame](#dataframe) | `src/dataframe.up` | 55 | Tabular container supporting selection, filtering, sorting, melting, pivoting, correlation, and parallel upflow reductions. |
| [GroupBy Aggregations](#groupby) | `src/groupby.up` | 17 | Hash-partitioned group aggregations (count, sum, mean, min, max, std, median, and multi-metric summary). |
| [Relational Hash Joins](#join) | `src/join.up` | 3 | Inner, left, right, outer, semi, anti, and cross joins with automatic column collision suffixes. |
| [CSV, TSV, JSON, JSONL, and .updf I/O](#codec) | `src/codec.up` | 30 | RFC 4180 CSV/TSV with type inference, JSON/JSONL codecs, and CRC32-verified zlib .updf binary files. |
| [Lazy Query Planner and Partitioned Frames](#lazy) | `src/lazy.up` | 42 | Deferred LazyFrame optimization with predicate pushdown plus Dask-style PartitionedFrame parallel reductions via upflow. |
| [Terminal & upnote Display](#terminal) | `src/terminal.up` | 4 | Unicode box-drawing terminal table renderer and upnote structured MIME serializer. |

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

### `dataArgsortFloat`

```up
func dataArgsortFloat(vals: List<float>, valid: List<bool>, ascending: bool) -> List<int>
```

In-place mergesort of row indices using float64 keys and null-last ordering.

Parameters:
- `vals`: Float64 sort keys.
- `valid`: Validity mask aligned with vals.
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

In-place mergesort of row indices using integer keys and null-last ordering.

Parameters:
- `vals`: Integer sort keys.
- `valid`: Validity mask aligned with vals.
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

### `dataArgsortStr`

```up
func dataArgsortStr(vals: List<str>, valid: List<bool>, ascending: bool) -> List<int>
```

In-place mergesort of row indices using string keys and null-last ordering (uses dictionary rank acceleration for low-cardinality columns).

Parameters:
- `vals`: String sort keys.
- `valid`: Validity mask aligned with vals.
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

Typed columnar vector with null validity bitmap, arithmetic ops, string ops, and rolling windows.

Fields:
- `name: str`
- `dtype: int`
- `fvals: List<float>`
- `ivals: List<int>`
- `svals: List<str>`
- `bvals: List<bool>`
- `valid: List<bool>`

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

Returns: Renamed Series sharing values cleanly.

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

### `Series.rollingMean`

```up
func Series.rollingMean(window: int) -> Series
```

Compute trailing moving average over a fixed window size. Compute trailing rolling arithmetic mean over a fixed window size in O(n) time.

Parameters:
- `window`: Window width (>= 1).
- `window`: Window width (>= 1).

Returns: Float64 Series of rolling means.

### `Series.rollingSum`

```up
func Series.rollingSum(window: int) -> Series
```

Compute trailing rolling sum over a fixed window size in O(n) time.

Parameters:
- `window`: Window width (>= 1).

Returns: Float64 Series of window sums.

### `Series.rollingStd`

```up
func Series.rollingStd(window: int) -> Series
```

Compute trailing rolling sample standard deviation over a fixed window size.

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

Compute rolling window minimum over a trailing window of size window.

Parameters:
- `window`: Window length (>= 1).

Returns: Rolling minimum float64 Series.

### `Series.rollingMax`

```up
func Series.rollingMax(window: int) -> Series
```

Compute rolling window maximum over a trailing window of size window.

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

### `seriesFloat`

```up
func seriesFloat(name: str, vals: List<float>) -> Series
```

Create a non-null float64 Series.

Parameters:
- `name`: Column name.
- `vals`: Float64 data values.

Returns: Constructed float64 Series.

### `seriesNullableFloat`

```up
func seriesNullableFloat(name: str, vals: List<float>, valid: List<bool>) -> Series
```

Create a nullable float64 Series with an explicit validity bitmap.

Parameters:
- `name`: Column name.
- `vals`: Float64 values.
- `valid`: Validity mask (false marks missing/null entries).

Returns: Nullable float64 Series.

### `seriesInt`

```up
func seriesInt(name: str, vals: List<int>) -> Series
```

Create a non-null int64 Series.

Parameters:
- `name`: Column name.
- `vals`: Int64 data values.

Returns: Constructed int64 Series.

### `seriesStr`

```up
func seriesStr(name: str, vals: List<str>) -> Series
```

Create a non-null string Series.

Parameters:
- `name`: Column name.
- `vals`: String data values.

Returns: Constructed string Series.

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

Create a non-null boolean Series.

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
## DataFrame

Tabular container supporting selection, filtering, sorting, melting, pivoting, correlation, and parallel upflow reductions.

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

Sort rows by multiple columns in priority order (leftmost column has highest precedence).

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

<a id="groupby"></a>
## GroupBy Aggregations

Hash-partitioned group aggregations (count, sum, mean, min, max, std, median, and multi-metric summary).

### `GroupBy`

```up
class GroupBy
```

Hash-grouped DataFrame partition table supporting single- and multi-metric aggregations.

Fields:
- `df: DataFrame`
- `keyCol: str`
- `groupKeys: List<str>`
- `groupRows: List<List<int>>`

### `GroupBy.init`

```up
func GroupBy.init(df: DataFrame, keyCol: str) -> GroupBy
```

Build a GroupBy partition index over a DataFrame column.

Parameters:
- `df`: Input DataFrame.
- `keyCol`: Grouping key column name.

### `GroupBy.ngroups`

```up
func GroupBy.ngroups() -> int
```

Return the number of distinct non-null groups.

Returns: Group count.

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
## CSV, TSV, JSON, JSONL, and .updf I/O

RFC 4180 CSV/TSV with type inference, JSON/JSONL codecs, and CRC32-verified zlib .updf binary files.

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

### `buildInferredSeries`

```up
func buildInferredSeries(name: str, cells: List<str>) -> Series
```

Infer the narrowest dtype for a column of raw cell strings and build a typed Series.

Parameters:
- `name`: Column header name.
- `cells`: Raw cell strings for each row.

Returns: Typed Series (bool, int, float, or str).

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

### `readCsv`

```up
func readCsv(path: str) -> DataFrame
```

Read and parse a CSV file from disk into a typed DataFrame.

Parameters:
- `path`: Filesystem path to a .csv file.

Returns: Parsed DataFrame.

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

### `parseJson`

```up
func parseJson(text: str) -> DataFrame
```

Parse a JSON array of row objects into a typed DataFrame.

Parameters:
- `text`: JSON text containing an array of JSON objects.

Returns: Parsed DataFrame.

### `readJson`

```up
func readJson(path: str) -> DataFrame
```

Read and parse a JSON array file from disk into a typed DataFrame.

Parameters:
- `path`: Filesystem path to a .json file.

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

### `dataEscapeJson`

```up
func dataEscapeJson(s: str) -> str
```

Escape a string for safe JSON output.

Parameters:
- `s`: Raw string.

Returns: JSON-escaped inner string (without surrounding quotes).

### `dfToJson`

```up
func dfToJson(df: DataFrame) -> str
```

Serialize a DataFrame to a JSON array of row objects.

Parameters:
- `df`: Input DataFrame.

Returns: JSON string.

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

Parse a JSONL (newline-delimited JSON objects) payload into a typed DataFrame.

Parameters:
- `text`: JSONL text with one JSON object per non-empty line.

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

### `encodeUpdf`

```up
func encodeUpdf(df: DataFrame) -> Bytes
```

Encode a DataFrame into a compressed binary .updf container (UPDF magic + CRC32 + zlib).

Parameters:
- `df`: Input DataFrame.

Returns: Binary .updf payload as Bytes.

### `decodeUpdf`

```up
func decodeUpdf(data: Bytes) -> DataFrame
```

Decode a compressed binary .updf container back into a typed DataFrame with CRC32 verification.

Parameters:
- `data`: Binary .updf payload.

Returns: Decoded DataFrame.

### `writeUpdf`

```up
func writeUpdf(path: str, df: DataFrame) -> nil
```

Write a DataFrame to a compressed .updf file on disk.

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

### `LazyOp`

```up
class LazyOp
```

Single logical operator node stored inside a LazyFrame execution plan.

Fields:
- `kind: int`
- `col: str`
- `numVal: float`
- `strVal: str`
- `colList: List<str>`
- `asc: bool`
- `limitN: int`

### `LazyOp.init`

```up
func LazyOp.init(kind: int, col: str, numVal: float, strVal: str, colList: List<str>, asc: bool, limitN: int) -> LazyOp
```

Construct a logical plan operator node.

Parameters:
- `kind`: Operator tag (LAZY_FILTER_GT .. LAZY_LIMIT).
- `col`: Target column name when applicable.
- `numVal`: Numeric predicate threshold when applicable.
- `strVal`: String predicate value when applicable.
- `colList`: Column projection or drop list when applicable.
- `asc`: Sort direction flag for LAZY_SORT.
- `limitN`: Row limit for LAZY_LIMIT.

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

Deferred tabular query plan supporting predicate pushdown, plan inspection, and collection.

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

### `LazyFrame.filterEqStr`

```up
func LazyFrame.filterEqStr(colName: str, value: str) -> LazyFrame
```

Queue an exact string equality predicate.

Parameters:
- `colName`: Target string column.
- `value`: Exact match string.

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

### `LazyFrame.sortBy`

```up
func LazyFrame.sortBy(colName: str, ascending: bool) -> LazyFrame
```

Queue a single-column sort.

Parameters:
- `colName`: Column to sort by.
- `ascending`: Sort ascending when true, descending when false.

Returns: Updated LazyFrame.

### `LazyFrame.limit`

```up
func LazyFrame.limit(k: int) -> LazyFrame
```

Queue a row limit cap.

Parameters:
- `k`: Maximum rows to retain.

Returns: Updated LazyFrame.

### `LazyFrame.optimizedOps`

```up
func LazyFrame.optimizedOps() -> List<LazyOp>
```

Optimize the operator queue by pushing filter predicates ahead of sorts and projections where safe.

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

Materialize the optimized query plan into a concrete DataFrame.

Returns: Executed DataFrame result.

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

Create a LazyFrame that scans a CSV file from disk upon collect().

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

### `PartitionedFrame.groupBySumPar`

```up
func PartitionedFrame.groupBySumPar(keyCol: str, valCol: str) -> DataFrame
```

Compute a two-stage map-reduce GroupBy sum across all partitions in parallel.

Parameters:
- `keyCol`: Grouping key column name.
- `valCol`: Numeric column name to sum.

Returns: Combined DataFrame with one row per global key.

### `PartitionedFrame.compute`

```up
func PartitionedFrame.compute() -> DataFrame
```

Concatenate all partitions back into a single concrete DataFrame.

Returns: Materialized DataFrame.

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

### `dataPadCell`

```up
func dataPadCell(text: str, width: int, rightAlign: bool) -> str
```

Pad a cell string on the left or right with spaces to reach width.

Parameters:
- `text`: Cell text.
- `width`: Target character width.
- `rightAlign`: Align text to the right when true, left when false.

Returns: Space-padded string.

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

Render a DataFrame as a crisp Unicode box-drawing table for terminal output.

Parameters:
- `df`: Input DataFrame.
- `maxRows`: Maximum data rows to display before inserting a truncation footer (<= 0 shows all).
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
