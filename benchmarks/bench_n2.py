#!/usr/bin/env python3
"""
Reproducible GCP n2-standard-8 DataFrame Benchmark Harness for up.data (-O3).

Compares up.data (-O3 native LLVM 18 binary) head-to-head against equivalent-tier
DataFrame / OLAP peers: Pandas, Polars, DuckDB, and Dask (never Python stdlib)
on realistic 500,000-row tabular datasets (configurable via BENCH_ROWS).

Workloads (with strict numerical output parity verification):
  1. CSV Parse + Automatic Type Inference (500K rows x 6 cols)
  2. Columnar Binary Read (.updf for up.data, Parquet for Pandas/Polars/DuckDB/Dask)
  3. Filter (revenue > 250.0) + GroupBy Aggregation (count, sum, mean, min, max, std)
  4. Multi-key Sort (region ASC, revenue DESC)
  5. Hash Inner Join (500K facts x 5K dimension table on store_id)
  6. Rolling / Window Stats (20-row trailing rolling mean + rolling sum)
  7. Isolated Process Peak RSS (MiB) & End-to-End Cold Wall Time (ms)
"""
import datetime
import gc
import json
import os
import platform
import statistics
import subprocess
import sys
import time

N_ROWS = int(os.environ.get("BENCH_ROWS", "500000"))
N_DIM = int(os.environ.get("BENCH_DIM_ROWS", "5000"))
REPEATS = int(os.environ.get("BENCH_REPEATS", "5"))

CSV_PATH = os.environ.get("UPDATA_BENCH_CSV", "/tmp/updata_bench_facts.csv")
DIM_PATH = os.environ.get("UPDATA_BENCH_DIM", "/tmp/updata_bench_dim.csv")
PARQUET_PATH = os.environ.get("UPDATA_BENCH_PARQUET", "/tmp/updata_bench_facts.parquet")
UPDF_PATH = os.environ.get("UPDATA_BENCH_UPDF", "/tmp/updata_bench_facts.updf")
UP_BIN_BENCH = os.environ.get("UPDATA_BENCH_BIN", "/tmp/bench_updata_bin")


def generate_dataset():
    """Generate deterministic CSV, Parquet, and .updf tabular fixtures."""
    import polars as pl

    regions = ["north", "south", "east", "west", "central", "apac", "emea", "latam"]
    tiers = ["free", "pro", "team", "enterprise"]

    t0 = time.perf_counter()
    with open(CSV_PATH, "w", encoding="utf-8", buffering=1024 * 1024) as f:
        f.write("id,region,tier,store_id,revenue,units\n")
        chunk = []
        for i in range(N_ROWS):
            reg = regions[i & 7]
            tier = tiers[(i * 7) & 3]
            store = i % N_DIM
            rev = round(25.0 + ((i * 37) % 480) + (i % 13) * 0.25, 2)
            units = 1 + (i % 40)
            chunk.append(f"{i},{reg},{tier},{store},{rev},{units}\n")
            if len(chunk) >= 10000:
                f.write("".join(chunk))
                chunk.clear()
        if chunk:
            f.write("".join(chunk))

    channels = ["direct", "partner", "online", "retail"]
    with open(DIM_PATH, "w", encoding="utf-8") as f:
        f.write("store_id,channel,manager_score\n")
        for s in range(N_DIM):
            f.write(f"{s},{channels[s & 3]},{round(60.0 + (s % 40) * 0.9, 2)}\n")

    # Build Snappy-compressed Parquet fixture via Polars
    pl.read_csv(CSV_PATH).write_parquet(PARQUET_PATH, compression="snappy")

    # Build .updf fixture via up.data binary (outside timed loop)
    env = os.environ.copy()
    env.update({
        "UPDATA_BENCH_MODE": "prep",
        "UPDATA_BENCH_CSV": CSV_PATH,
        "UPDATA_BENCH_DIM": DIM_PATH,
        "UPDATA_BENCH_UPDF": UPDF_PATH,
    })
    prep_out = subprocess.check_output([UP_BIN_BENCH], env=env, text=True)
    if f"UPDATA_PREP_OK={N_ROWS}" not in prep_out:
        raise RuntimeError(f"Failed to prepare .updf fixture: {prep_out}")

    elapsed = round(time.perf_counter() - t0, 2)
    csv_mb = round(os.path.getsize(CSV_PATH) / (1024 * 1024), 2)
    pq_mb = round(os.path.getsize(PARQUET_PATH) / (1024 * 1024), 2)
    updf_mb = round(os.path.getsize(UPDF_PATH) / (1024 * 1024), 2)
    print(
        f"[dataset] generated {N_ROWS:,} fact rows + {N_DIM:,} dim rows in {elapsed}s "
        f"(CSV={csv_mb} MiB, Parquet={pq_mb} MiB, .updf={updf_mb} MiB)",
        flush=True,
    )
    return {
        "rows": N_ROWS,
        "dim_rows": N_DIM,
        "columns": 6,
        "csv_mb": csv_mb,
        "parquet_mb": pq_mb,
        "updf_mb": updf_mb,
    }


def run_pandas():
    import pandas as pd

    t_pq0 = time.perf_counter()
    df_pq = pd.read_parquet(PARQUET_PATH)
    t_pq1 = time.perf_counter()
    pq_rows = len(df_pq)
    del df_pq
    gc.collect()

    t0 = time.perf_counter()
    df = pd.read_csv(CSV_PATH)
    t1 = time.perf_counter()
    dim = pd.read_csv(DIM_PATH)

    t2 = time.perf_counter()
    filtered = df[df["revenue"] > 250.0]
    grouped = filtered.groupby("region", sort=False)["revenue"].agg(
        ["count", "sum", "mean", "min", "max", "std"]
    )
    t3 = time.perf_counter()

    t4 = time.perf_counter()
    sorted_df = df.sort_values(["region", "revenue"], ascending=[True, False])
    t5 = time.perf_counter()

    t6 = time.perf_counter()
    joined = df.merge(dim, on="store_id", how="inner")
    t7 = time.perf_counter()

    t8 = time.perf_counter()
    s = df["revenue"]
    r_mean = s.rolling(20).mean()
    r_sum = s.rolling(20).sum()
    t9 = time.perf_counter()

    return {
        "csv_parse_ms": round((t1 - t0) * 1000, 2),
        "columnar_read_ms": round((t_pq1 - t_pq0) * 1000, 2),
        "filter_groupby_ms": round((t3 - t2) * 1000, 2),
        "multikey_sort_ms": round((t5 - t4) * 1000, 2),
        "hash_join_ms": round((t7 - t6) * 1000, 2),
        "rolling_window_ms": round((t9 - t8) * 1000, 2),
        "parity": {
            "rows": int(len(df)),
            "columnar_rows": int(pq_rows),
            "filtered_groups": int(len(grouped)),
            "filtered_rows": int(grouped["count"].sum()),
            "filtered_revenue_sum": round(float(grouped["sum"].sum()), 2),
            "sort_first_region": str(sorted_df["region"].iloc[0]),
            "sort_first_revenue": round(float(sorted_df["revenue"].iloc[0]), 2),
            "joined_rows": int(len(joined)),
            "joined_mgr_sum": round(float(joined["manager_score"].sum()), 2),
            "rolling_mean_sum": round(float(r_mean.sum()), 2),
            "rolling_sum_sum": round(float(r_sum.sum()), 2),
        },
    }


def run_polars():
    import polars as pl

    t_pq0 = time.perf_counter()
    df_pq = pl.read_parquet(PARQUET_PATH)
    t_pq1 = time.perf_counter()
    pq_rows = df_pq.height
    del df_pq
    gc.collect()

    t0 = time.perf_counter()
    df = pl.read_csv(CSV_PATH)
    t1 = time.perf_counter()
    dim = pl.read_csv(DIM_PATH)

    t2 = time.perf_counter()
    grouped = (
        df.filter(pl.col("revenue") > 250.0)
        .group_by("region")
        .agg(
            [
                pl.col("revenue").count().alias("count"),
                pl.col("revenue").sum().alias("sum"),
                pl.col("revenue").mean().alias("mean"),
                pl.col("revenue").min().alias("min"),
                pl.col("revenue").max().alias("max"),
                pl.col("revenue").std().alias("std"),
            ]
        )
    )
    t3 = time.perf_counter()

    t4 = time.perf_counter()
    sorted_df = df.sort(["region", "revenue"], descending=[False, True])
    t5 = time.perf_counter()

    t6 = time.perf_counter()
    joined = df.join(dim, on="store_id", how="inner")
    t7 = time.perf_counter()

    t8 = time.perf_counter()
    s = df["revenue"]
    r_mean = s.rolling_mean(window_size=20)
    r_sum = s.rolling_sum(window_size=20)
    t9 = time.perf_counter()

    return {
        "csv_parse_ms": round((t1 - t0) * 1000, 2),
        "columnar_read_ms": round((t_pq1 - t_pq0) * 1000, 2),
        "filter_groupby_ms": round((t3 - t2) * 1000, 2),
        "multikey_sort_ms": round((t5 - t4) * 1000, 2),
        "hash_join_ms": round((t7 - t6) * 1000, 2),
        "rolling_window_ms": round((t9 - t8) * 1000, 2),
        "parity": {
            "rows": int(df.height),
            "columnar_rows": int(pq_rows),
            "filtered_groups": int(grouped.height),
            "filtered_rows": int(grouped["count"].sum()),
            "filtered_revenue_sum": round(float(grouped["sum"].sum()), 2),
            "sort_first_region": str(sorted_df["region"][0]),
            "sort_first_revenue": round(float(sorted_df["revenue"][0]), 2),
            "joined_rows": int(joined.height),
            "joined_mgr_sum": round(float(joined["manager_score"].sum()), 2),
            "rolling_mean_sum": round(float(r_mean.sum()), 2),
            "rolling_sum_sum": round(float(r_sum.sum()), 2),
        },
    }


def run_duckdb():
    import duckdb

    con = duckdb.connect()

    t_pq0 = time.perf_counter()
    con.execute(f"CREATE TEMP TABLE facts_pq AS SELECT * FROM read_parquet('{PARQUET_PATH}')")
    t_pq1 = time.perf_counter()
    pq_rows = con.execute("SELECT COUNT(*) FROM facts_pq").fetchone()[0]
    con.execute("DROP TABLE facts_pq")

    t0 = time.perf_counter()
    con.execute(f"CREATE TEMP TABLE facts AS SELECT * FROM read_csv_auto('{CSV_PATH}')")
    t1 = time.perf_counter()
    con.execute(f"CREATE TEMP TABLE dim AS SELECT * FROM read_csv_auto('{DIM_PATH}')")

    t2 = time.perf_counter()
    con.execute(
        "CREATE OR REPLACE TEMP TABLE grouped_facts AS "
        "SELECT region, COUNT(*) AS cnt, SUM(revenue) AS rev_sum, AVG(revenue) AS rev_mean, "
        "MIN(revenue) AS rev_min, MAX(revenue) AS rev_max, STDDEV_SAMP(revenue) AS rev_std "
        "FROM facts WHERE revenue > 250.0 GROUP BY region"
    )
    t3 = time.perf_counter()

    t4 = time.perf_counter()
    con.execute(
        "CREATE OR REPLACE TEMP TABLE sorted_facts AS "
        "SELECT * FROM facts ORDER BY region ASC, revenue DESC"
    )
    t5 = time.perf_counter()

    t6 = time.perf_counter()
    con.execute(
        "CREATE OR REPLACE TEMP TABLE joined_facts AS "
        "SELECT facts.*, dim.channel, dim.manager_score FROM facts JOIN dim USING (store_id)"
    )
    t7 = time.perf_counter()

    t8 = time.perf_counter()
    con.execute(
        "CREATE OR REPLACE TEMP TABLE win_facts AS "
        "SELECT "
        "  CASE WHEN COUNT(revenue) OVER w = 20 THEN AVG(revenue) OVER w ELSE NULL END AS r_mean, "
        "  CASE WHEN COUNT(revenue) OVER w = 20 THEN SUM(revenue) OVER w ELSE NULL END AS r_sum "
        "FROM facts "
        "WINDOW w AS (ORDER BY id ROWS BETWEEN 19 PRECEDING AND CURRENT ROW)"
    )
    t9 = time.perf_counter()

    rows = con.execute("SELECT COUNT(*) FROM facts").fetchone()[0]
    g_groups, g_rows, g_rev = con.execute(
        "SELECT COUNT(*), SUM(cnt), SUM(rev_sum) FROM grouped_facts"
    ).fetchone()
    s_reg, s_rev = con.execute("SELECT region, revenue FROM sorted_facts LIMIT 1").fetchone()
    j_rows, j_mgr = con.execute(
        "SELECT COUNT(*), SUM(manager_score) FROM joined_facts"
    ).fetchone()
    w_mean, w_sum = con.execute("SELECT SUM(r_mean), SUM(r_sum) FROM win_facts").fetchone()

    return {
        "csv_parse_ms": round((t1 - t0) * 1000, 2),
        "columnar_read_ms": round((t_pq1 - t_pq0) * 1000, 2),
        "filter_groupby_ms": round((t3 - t2) * 1000, 2),
        "multikey_sort_ms": round((t5 - t4) * 1000, 2),
        "hash_join_ms": round((t7 - t6) * 1000, 2),
        "rolling_window_ms": round((t9 - t8) * 1000, 2),
        "parity": {
            "rows": int(rows),
            "columnar_rows": int(pq_rows),
            "filtered_groups": int(g_groups),
            "filtered_rows": int(g_rows),
            "filtered_revenue_sum": round(float(g_rev), 2),
            "sort_first_region": str(s_reg),
            "sort_first_revenue": round(float(s_rev), 2),
            "joined_rows": int(j_rows),
            "joined_mgr_sum": round(float(j_mgr), 2),
            "rolling_mean_sum": round(float(w_mean), 2),
            "rolling_sum_sum": round(float(w_sum), 2),
        },
    }


def run_dask():
    import dask.dataframe as dd

    t_pq0 = time.perf_counter()
    df_pq = dd.read_parquet(PARQUET_PATH).compute()
    t_pq1 = time.perf_counter()
    pq_rows = len(df_pq)
    del df_pq
    gc.collect()

    t0 = time.perf_counter()
    ddf = dd.read_csv(CSV_PATH, blocksize="8MB")
    pdf_loaded = ddf.compute()
    t1 = time.perf_counter()
    rows = len(pdf_loaded)
    del pdf_loaded
    dim = dd.read_csv(DIM_PATH)

    t2 = time.perf_counter()
    filtered = ddf[ddf["revenue"] > 250.0]
    grouped = filtered.groupby("region")["revenue"].agg(
        ["count", "sum", "mean", "min", "max", "std"]
    ).compute()
    t3 = time.perf_counter()

    t4 = time.perf_counter()
    try:
        sorted_df = ddf.sort_values(["region", "revenue"], ascending=[True, False]).compute()
    except Exception:
        sorted_df = (
            ddf.repartition(npartitions=1)
            .map_partitions(lambda p: p.sort_values(["region", "revenue"], ascending=[True, False]))
            .compute()
        )
    t5 = time.perf_counter()

    t6 = time.perf_counter()
    joined = ddf.merge(dim, on="store_id", how="inner").compute()
    t7 = time.perf_counter()

    t8 = time.perf_counter()
    r_mean = ddf["revenue"].map_overlap(
        lambda s: s.rolling(20).mean(), before=19, after=0, meta=("revenue", "f8")
    ).compute()
    r_sum = ddf["revenue"].map_overlap(
        lambda s: s.rolling(20).sum(), before=19, after=0, meta=("revenue", "f8")
    ).compute()
    t9 = time.perf_counter()

    return {
        "csv_parse_ms": round((t1 - t0) * 1000, 2),
        "columnar_read_ms": round((t_pq1 - t_pq0) * 1000, 2),
        "filter_groupby_ms": round((t3 - t2) * 1000, 2),
        "multikey_sort_ms": round((t5 - t4) * 1000, 2),
        "hash_join_ms": round((t7 - t6) * 1000, 2),
        "rolling_window_ms": round((t9 - t8) * 1000, 2),
        "parity": {
            "rows": int(rows),
            "columnar_rows": int(pq_rows),
            "filtered_groups": int(len(grouped)),
            "filtered_rows": int(grouped["count"].sum()),
            "filtered_revenue_sum": round(float(grouped["sum"].sum()), 2),
            "sort_first_region": str(sorted_df["region"].iloc[0]),
            "sort_first_revenue": round(float(sorted_df["revenue"].iloc[0]), 2),
            "joined_rows": int(len(joined)),
            "joined_mgr_sum": round(float(joined["manager_score"].sum()), 2),
            "rolling_mean_sum": round(float(r_mean.sum()), 2),
            "rolling_sum_sum": round(float(r_sum.sum()), 2),
        },
    }


def read_cpu_model():
    try:
        with open("/proc/cpuinfo", encoding="utf-8") as f:
            for line in f:
                if line.startswith("model name"):
                    return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or "unknown"


def read_mem_gb():
    try:
        with open("/proc/meminfo", encoding="utf-8") as f:
            for line in f:
                if line.startswith("MemTotal:"):
                    kb = int(line.split()[1])
                    return round(kb / (1024 * 1024), 1)
    except OSError:
        pass
    return 0.0


def load_environment():
    """Load standardized $BENCH_ENV_JSON written by bench-n2-gcp.yml when available."""
    env_path = os.environ.get("BENCH_ENV_JSON", "")
    if env_path and os.path.isfile(env_path):
        with open(env_path, encoding="utf-8") as f:
            doc = json.load(f)
        return doc

    up_ver = "unknown"
    try:
        up_bin = os.environ.get("UP_BIN", "up")
        up_ver = subprocess.check_output([up_bin, "version"], text=True).strip().splitlines()[0]
    except Exception:
        pass

    return {
        "machineType": os.environ.get("BENCH_MACHINE_TYPE", "local"),
        "cpuPlatform": read_cpu_model(),
        "zone": "local",
        "cpu": read_cpu_model(),
        "vcpus": os.cpu_count() or 1,
        "memoryGb": read_mem_gb(),
        "kernel": platform.release(),
        "os": f"{platform.system()} {platform.release()} ({platform.machine()})",
        "upVersion": up_ver,
        "upCommit": "local",
        "runId": os.environ.get("BENCH_RUN_ID", ""),
        "runUrl": os.environ.get("BENCH_RUN_URL", ""),
        "timestampUtc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "methodology": f"Median of {REPEATS} isolated child-process runs with strict numerical output parity verification.",
    }


def measure_isolated(cmd, extra_env=None):
    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)
    wrapper = [
        sys.executable,
        "-c",
        (
            "import resource, subprocess, sys, time, json\n"
            "t0 = time.perf_counter()\n"
            "p = subprocess.run(sys.argv[1:], capture_output=True, text=True)\n"
            "t1 = time.perf_counter()\n"
            "if p.returncode != 0:\n"
            "    sys.stderr.write(p.stdout + '\\n' + p.stderr)\n"
            "    sys.exit(p.returncode)\n"
            "rss_kb = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss\n"
            "print(json.dumps({'wall_ms': round((t1-t0)*1000, 2), 'rss_mb': round(rss_kb/1024.0, 2), 'stdout': p.stdout}))\n"
        ),
        *cmd,
    ]
    return json.loads(subprocess.check_output(wrapper, env=env, text=True))


def verify_parity(engine_name, ref, cand):
    exact_keys = [
        "rows",
        "columnar_rows",
        "filtered_groups",
        "filtered_rows",
        "sort_first_region",
        "joined_rows",
    ]
    for k in exact_keys:
        if cand[k] != ref[k]:
            raise AssertionError(
                f"Parity mismatch for {engine_name}.{k}: {cand[k]!r} != {ref[k]!r}"
            )
    float_keys = [
        ("filtered_revenue_sum", 1.0),
        ("sort_first_revenue", 0.05),
        ("joined_mgr_sum", 1.0),
        ("rolling_mean_sum", 5.0),
        ("rolling_sum_sum", 25.0),
    ]
    for k, tol in float_keys:
        diff = abs(float(cand[k]) - float(ref[k]))
        if diff > tol:
            raise AssertionError(
                f"Float parity mismatch for {engine_name}.{k}: "
                f"{cand[k]} vs {ref[k]} (diff={diff:.4f} > tol={tol})"
            )


METRICS = [
    "csv_parse_ms",
    "columnar_read_ms",
    "filter_groupby_ms",
    "multikey_sort_ms",
    "hash_join_ms",
    "rolling_window_ms",
]


def summarize_runs(runs, rss_list, cold_list):
    out = {}
    for m in METRICS:
        vals = [r[m] for r in runs]
        out[m] = round(statistics.median(vals), 2)
        out[f"{m}_min"] = round(min(vals), 2)
        out[f"{m}_max"] = round(max(vals), 2)
    out["cold_total_ms"] = round(statistics.median(cold_list), 2)
    out["peak_rss_mb"] = round(statistics.median(rss_list), 2)
    out["parity"] = runs[0]["parity"]
    return out


def collect_versions():
    import dask
    import duckdb
    import numpy as np
    import pandas as pd
    import polars as pl

    pyarrow_ver = "N/A"
    try:
        import pyarrow as pa
        pyarrow_ver = pa.__version__
    except Exception:
        pass

    up_ver = "unknown"
    try:
        up_bin = os.environ.get("UP_BIN", "up")
        up_ver = subprocess.check_output([up_bin, "version"], text=True).strip().splitlines()[0]
    except Exception:
        pass
    return {
        "up": up_ver,
        "up_data": "0.2.0",
        "python": platform.python_version(),
        "numpy": np.__version__,
        "pyarrow": pyarrow_ver,
        "pandas": pd.__version__,
        "polars": pl.__version__,
        "duckdb": duckdb.__version__,
        "dask": dask.__version__,
    }


def main():
    dataset_meta = generate_dataset()
    env_doc = load_environment()
    versions = collect_versions()

    bench_env = {
        "UPDATA_BENCH_MODE": "run",
        "UPDATA_BENCH_CSV": CSV_PATH,
        "UPDATA_BENCH_DIM": DIM_PATH,
        "UPDATA_BENCH_UPDF": UPDF_PATH,
        "UPDATA_BENCH_PARQUET": PARQUET_PATH,
        "BENCH_ROWS": str(N_ROWS),
        "BENCH_DIM_ROWS": str(N_DIM),
    }

    print(f"[bench] running up.data (-O3) x{REPEATS} isolated runs...", flush=True)
    up_runs, up_rss, up_cold = [], [], []
    for i in range(REPEATS):
        r = measure_isolated([UP_BIN_BENCH], extra_env=bench_env)
        up_rss.append(r["rss_mb"])
        up_cold.append(r["wall_ms"])
        parsed = None
        for line in r["stdout"].splitlines():
            if line.startswith("UPDATA_JSON="):
                parsed = json.loads(line.split("=", 1)[1])
        if parsed is None:
            raise RuntimeError(f"Missing UPDATA_JSON in stdout:\n{r['stdout']}")
        up_runs.append(parsed)
        print(
            f"  up.data run {i+1}/{REPEATS}: csv={parsed['csv_parse_ms']}ms "
            f"col={parsed['columnar_read_ms']}ms fgb={parsed['filter_groupby_ms']}ms "
            f"sort={parsed['multikey_sort_ms']}ms join={parsed['hash_join_ms']}ms "
            f"roll={parsed['rolling_window_ms']}ms rss={r['rss_mb']}MB",
            flush=True,
        )

    engines = {
        "up.data": summarize_runs(up_runs, up_rss, up_cold),
    }
    ref_parity = engines["up.data"]["parity"]

    py_engines = {
        "pandas": "import sys, json; sys.path.insert(0, 'benchmarks'); import bench_n2 as b; print(json.dumps(b.run_pandas()))",
        "polars": "import sys, json; sys.path.insert(0, 'benchmarks'); import bench_n2 as b; print(json.dumps(b.run_polars()))",
        "duckdb": "import sys, json; sys.path.insert(0, 'benchmarks'); import bench_n2 as b; print(json.dumps(b.run_duckdb()))",
        "dask": "import sys, json; sys.path.insert(0, 'benchmarks'); import bench_n2 as b; print(json.dumps(b.run_dask()))",
    }

    for name, code in py_engines.items():
        print(f"[bench] running {name} x{REPEATS} isolated runs...", flush=True)
        runs, rss_list, cold_list = [], [], []
        for i in range(REPEATS):
            r = measure_isolated([sys.executable, "-c", code], extra_env=bench_env)
            rss_list.append(r["rss_mb"])
            cold_list.append(r["wall_ms"])
            parsed = json.loads(r["stdout"].strip().splitlines()[-1])
            verify_parity(name, ref_parity, parsed["parity"])
            runs.append(parsed)
            print(
                f"  {name} run {i+1}/{REPEATS}: csv={parsed['csv_parse_ms']}ms "
                f"col={parsed['columnar_read_ms']}ms fgb={parsed['filter_groupby_ms']}ms "
                f"sort={parsed['multikey_sort_ms']}ms join={parsed['hash_join_ms']}ms "
                f"roll={parsed['rolling_window_ms']}ms rss={r['rss_mb']}MB",
                flush=True,
            )
        engines[name] = summarize_runs(runs, rss_list, cold_list)

    results = {
        "schemaVersion": 2,
        "environment": env_doc,
        "dataset": dataset_meta,
        "repeats": REPEATS,
        "versions": versions,
        "parityVerified": True,
        "parityReference": ref_parity,
        "engines": engines,
    }

    out_path = os.environ.get("BENCH_OUT_JSON", os.path.join("benchmarks", "results.json"))
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)
    print(f"[bench] wrote verified results to {out_path}", flush=True)
    print(json.dumps(results, indent=2), flush=True)


if __name__ == "__main__":
    main()
