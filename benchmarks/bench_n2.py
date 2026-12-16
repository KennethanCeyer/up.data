#!/usr/bin/env python3
"""GCP n2-standard-8 median-of-5 benchmark for up.data vs Pandas, Polars, DuckDB, and Dask."""
import json
import os
import platform
import statistics
import subprocess
import sys
import time

import dask.dataframe as dd
import duckdb
import pandas as pd
import polars as pl

CSV_PATH = "/tmp/updata_bench_50k.csv"
DIM_PATH = "/tmp/updata_bench_dim.csv"
N_ROWS = 50_000
REPEATS = 5


def generate_dataset():
    regions = ["north", "south", "east", "west", "central", "apac", "emea", "latam"]
    tiers = ["free", "pro", "team", "enterprise"]
    with open(CSV_PATH, "w", encoding="utf-8") as f:
        f.write("id,region,tier,store_id,revenue,units\n")
        for i in range(N_ROWS):
            reg = regions[i % len(regions)]
            tier = tiers[(i * 7) % len(tiers)]
            store = i % 500
            rev = round(25.0 + ((i * 37) % 480) + (i % 13) * 0.25, 2)
            units = 1 + (i % 40)
            f.write(f"{i},{reg},{tier},{store},{rev},{units}\n")
    with open(DIM_PATH, "w", encoding="utf-8") as f:
        f.write("store_id,channel,manager_score\n")
        channels = ["direct", "partner", "online", "retail"]
        for s in range(500):
            f.write(f"{s},{channels[s % 4]},{round(60.0 + (s % 40) * 0.9, 2)}\n")


def run_pandas():
    t0 = time.perf_counter()
    df = pd.read_csv(CSV_PATH)
    t1 = time.perf_counter()
    dim = pd.read_csv(DIM_PATH)

    t2 = time.perf_counter()
    filtered = df[df["revenue"] > 250.0].sort_values("revenue", ascending=False)
    t3 = time.perf_counter()

    t4 = time.perf_counter()
    grouped = df.groupby("region")["revenue"].agg(["count", "sum", "mean", "min", "median", "max", "std"])
    t5 = time.perf_counter()

    t6 = time.perf_counter()
    joined = df.merge(dim, on="store_id", how="inner")
    t7 = time.perf_counter()

    t8 = time.perf_counter()
    roll = df["revenue"].rolling(20).mean()
    tot = float(df["revenue"].sum())
    t9 = time.perf_counter()

    check = len(filtered) + len(grouped) + len(joined) + len(roll) + int(tot > 0)
    return {
        "csv_parse_ms": round((t1 - t0) * 1000, 2),
        "filter_sort_ms": round((t3 - t2) * 1000, 2),
        "groupby_ms": round((t5 - t4) * 1000, 2),
        "join_ms": round((t7 - t6) * 1000, 2),
        "rolling_par_ms": round((t9 - t8) * 1000, 2),
        "check": check,
    }


def run_polars():
    t0 = time.perf_counter()
    df = pl.read_csv(CSV_PATH)
    t1 = time.perf_counter()
    dim = pl.read_csv(DIM_PATH)

    t2 = time.perf_counter()
    filtered = df.filter(pl.col("revenue") > 250.0).sort("revenue", descending=True)
    t3 = time.perf_counter()

    t4 = time.perf_counter()
    grouped = df.group_by("region").agg([
        pl.col("revenue").count().alias("count"),
        pl.col("revenue").sum().alias("sum"),
        pl.col("revenue").mean().alias("mean"),
        pl.col("revenue").min().alias("min"),
        pl.col("revenue").median().alias("median"),
        pl.col("revenue").max().alias("max"),
        pl.col("revenue").std().alias("std"),
    ])
    t5 = time.perf_counter()

    t6 = time.perf_counter()
    joined = df.join(dim, on="store_id", how="inner")
    t7 = time.perf_counter()

    t8 = time.perf_counter()
    roll = df["revenue"].rolling_mean(window_size=20)
    tot = float(df["revenue"].sum())
    t9 = time.perf_counter()

    check = len(filtered) + len(grouped) + len(joined) + len(roll) + int(tot > 0)
    return {
        "csv_parse_ms": round((t1 - t0) * 1000, 2),
        "filter_sort_ms": round((t3 - t2) * 1000, 2),
        "groupby_ms": round((t5 - t4) * 1000, 2),
        "join_ms": round((t7 - t6) * 1000, 2),
        "rolling_par_ms": round((t9 - t8) * 1000, 2),
        "check": check,
    }


def run_duckdb():
    con = duckdb.connect()
    t0 = time.perf_counter()
    con.execute(f"CREATE TABLE facts AS SELECT * FROM read_csv_auto('{CSV_PATH}')")
    t1 = time.perf_counter()
    con.execute(f"CREATE TABLE dim AS SELECT * FROM read_csv_auto('{DIM_PATH}')")

    t2 = time.perf_counter()
    filtered = con.execute("SELECT * FROM facts WHERE revenue > 250.0 ORDER BY revenue DESC").fetchall()
    t3 = time.perf_counter()

    t4 = time.perf_counter()
    grouped = con.execute(
        "SELECT region, COUNT(*), SUM(revenue), AVG(revenue), MIN(revenue), MEDIAN(revenue), MAX(revenue), STDDEV(revenue) "
        "FROM facts GROUP BY region"
    ).fetchall()
    t5 = time.perf_counter()

    t6 = time.perf_counter()
    joined = con.execute("SELECT facts.*, dim.channel, dim.manager_score FROM facts JOIN dim USING(store_id)").fetchall()
    t7 = time.perf_counter()

    t8 = time.perf_counter()
    roll = con.execute("SELECT AVG(revenue) OVER (ORDER BY id ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) FROM facts").fetchall()
    tot = con.execute("SELECT SUM(revenue) FROM facts").fetchone()[0]
    t9 = time.perf_counter()

    check = len(filtered) + len(grouped) + len(joined) + len(roll) + int(tot > 0)
    return {
        "csv_parse_ms": round((t1 - t0) * 1000, 2),
        "filter_sort_ms": round((t3 - t2) * 1000, 2),
        "groupby_ms": round((t5 - t4) * 1000, 2),
        "join_ms": round((t7 - t6) * 1000, 2),
        "rolling_par_ms": round((t9 - t8) * 1000, 2),
        "check": check,
    }


def run_dask():
    t0 = time.perf_counter()
    ddf = dd.read_csv(CSV_PATH, blocksize="1MB")
    _ = ddf.compute()
    t1 = time.perf_counter()
    dim = dd.read_csv(DIM_PATH)

    t2 = time.perf_counter()
    filtered = ddf[ddf["revenue"] > 250.0].sort_values("revenue", ascending=False).compute()
    t3 = time.perf_counter()

    t4 = time.perf_counter()
    grouped = ddf.groupby("region")["revenue"].agg(["count", "sum", "mean", "min", "max", "std"]).compute()
    t5 = time.perf_counter()

    t6 = time.perf_counter()
    joined = ddf.merge(dim, on="store_id", how="inner").compute()
    t7 = time.perf_counter()

    t8 = time.perf_counter()
    pdf = ddf.compute()
    roll = pdf["revenue"].rolling(20).mean()
    tot = float(ddf["revenue"].sum().compute())
    t9 = time.perf_counter()

    check = len(filtered) + len(grouped) + len(joined) + len(roll) + int(tot > 0)
    return {
        "csv_parse_ms": round((t1 - t0) * 1000, 2),
        "filter_sort_ms": round((t3 - t2) * 1000, 2),
        "groupby_ms": round((t5 - t4) * 1000, 2),
        "join_ms": round((t7 - t6) * 1000, 2),
        "rolling_par_ms": round((t9 - t8) * 1000, 2),
        "check": check,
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


def measure_isolated(cmd):
    wrapper = [
        sys.executable,
        "-c",
        (
            "import resource, subprocess, sys, time, json\n"
            "t0 = time.perf_counter()\n"
            "p = subprocess.run(sys.argv[1:], capture_output=True, text=True, check=True)\n"
            "t1 = time.perf_counter()\n"
            "rss_kb = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss\n"
            "print(json.dumps({'wall_ms': round((t1-t0)*1000, 2), 'rss_mb': round(rss_kb/1024.0, 2), 'stdout': p.stdout}))\n"
        ),
        *cmd,
    ]
    return json.loads(subprocess.check_output(wrapper, text=True))


def median_metrics(runs):
    metrics = ["csv_parse_ms", "filter_sort_ms", "groupby_ms", "join_ms", "rolling_par_ms"]
    out = {m: round(statistics.median(r[m] for r in runs), 2) for m in metrics}
    out["check"] = runs[0]["check"]
    return out


def main():
    generate_dataset()
    up_bin = "/tmp/bench_updata_bin"

    up_runs, up_rss, up_cold = [], [], []
    for _ in range(REPEATS):
        r = measure_isolated([up_bin])
        up_rss.append(r["rss_mb"])
        up_cold.append(r["wall_ms"])
        for line in r["stdout"].splitlines():
            if line.startswith("UPDATA_JSON="):
                up_runs.append(json.loads(line.split("=", 1)[1]))

    results = {
        "hardware": {
            "machine_type": os.environ.get("BENCH_MACHINE_TYPE", "n2-standard-8"),
            "cpu_model": read_cpu_model(),
            "cpu_count": os.cpu_count(),
            "os": platform.platform(),
            "rows": N_ROWS,
            "repeats": REPEATS,
            "versions": {
                "pandas": pd.__version__,
                "polars": pl.__version__,
                "duckdb": duckdb.__version__,
                "dask": __import__("dask").__version__,
            },
        },
        "engines": {
            "up.data": {
                **median_metrics(up_runs),
                "cold_total_ms": round(statistics.median(up_cold), 2),
                "peak_rss_mb": round(statistics.median(up_rss), 2),
            }
        },
    }

    py_engines = {
        "pandas": "import sys, json; sys.path.insert(0, 'benchmarks'); import bench_n2 as b; print(json.dumps(b.run_pandas()))",
        "polars": "import sys, json; sys.path.insert(0, 'benchmarks'); import bench_n2 as b; print(json.dumps(b.run_polars()))",
        "duckdb": "import sys, json; sys.path.insert(0, 'benchmarks'); import bench_n2 as b; print(json.dumps(b.run_duckdb()))",
        "dask": "import sys, json; sys.path.insert(0, 'benchmarks'); import bench_n2 as b; print(json.dumps(b.run_dask()))",
    }

    expected_check = results["engines"]["up.data"]["check"]
    for name, code in py_engines.items():
        runs, rss_list, cold_list = [], [], []
        for _ in range(REPEATS):
            r = measure_isolated([sys.executable, "-c", code])
            rss_list.append(r["rss_mb"])
            cold_list.append(r["wall_ms"])
            runs.append(json.loads(r["stdout"].strip().splitlines()[-1]))
        med = median_metrics(runs)
        if med["check"] != expected_check:
            raise AssertionError(f"Output parity mismatch for {name}: {med['check']} != {expected_check}")
        results["engines"][name] = {
            **med,
            "cold_total_ms": round(statistics.median(cold_list), 2),
            "peak_rss_mb": round(statistics.median(rss_list), 2),
        }

    out_path = os.environ.get("BENCH_OUT_JSON", os.path.join("benchmarks", "n2_results.json"))
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
