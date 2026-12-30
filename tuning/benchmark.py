"""Times every version and saves the results.

python -m tuning.benchmark
"""
import argparse
import json
import platform
import shutil
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path

from tuning import data, report_job, skew_job
from tuning.session import get_spark


def read_metrics(log_folder: Path) -> dict[str, dict]:
    """Add up what Spark recorded for each labelled run."""
    stage_run, runs = {}, {}
    [log] = [f for f in log_folder.iterdir() if f.is_file() and not f.name.startswith(".")]
    with log.open(encoding="utf-8") as lines:
        for line in lines:
            event = json.loads(line)
            if event["Event"] == "SparkListenerJobStart":
                label = (event.get("Properties") or {}).get("spark.job.description")
                if label:
                    for stage in event["Stage IDs"]:
                        stage_run.setdefault(stage, label)
            elif event["Event"] == "SparkListenerTaskEnd" and event["Stage ID"] in stage_run:
                metrics = event.get("Task Metrics") or {}
                run = runs.setdefault(
                    stage_run[event["Stage ID"]], {"read": 0, "shuffled": 0, "tasks": 0, "stages": {}}
                )
                run["read"] += metrics.get("Input Metrics", {}).get("Bytes Read", 0)
                run["shuffled"] += metrics.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0)
                run["tasks"] += 1
                run["stages"].setdefault(event["Stage ID"], []).append(
                    {
                        "ms": metrics.get("Executor Run Time", 0),
                        "rows": metrics.get("Shuffle Read Metrics", {}).get("Total Records Read", 0),
                    }
                )
    return runs


def measure(spark, folder: Path, versions: list, repeats: int) -> dict[str, list[float]]:
    times = {v.__name__: [] for v in versions}
    answer = None
    for turn in range(repeats + 1):
        for version in versions:
            # Turn 0 warms up the JVM and isn't counted.
            spark.sparkContext.setJobDescription(f"{version.__name__}:{turn}")
            started = time.perf_counter()
            rows = version(spark, folder).collect()
            elapsed = time.perf_counter() - started
            answer = answer or rows
            if rows != answer:
                raise RuntimeError(f"{version.__name__} returned a different answer")
            if turn:
                times[version.__name__].append(round(elapsed, 2))
    spark.sparkContext.setJobDescription(None)
    return times


def describe(versions: list, times: dict, metrics: dict, repeats: int) -> list[dict]:
    results = []
    for version in versions:
        name = version.__name__
        run = metrics[f"{name}:{repeats}"]
        busiest = max(run["stages"].values(), key=lambda tasks: max(t["rows"] for t in tasks))
        results.append(
            {
                "name": name,
                "what": version.__doc__.strip(),
                "seconds": round(statistics.median(times[name]), 2),
                "all_runs": times[name],
                "mb_read": round(run["read"] / 1e6, 1),
                "mb_shuffled": round(run["shuffled"] / 1e6, 1),
                "tasks": run["tasks"],
                "join_task_rows": sorted((t["rows"] for t in busiest), reverse=True),
                "join_task_ms": sorted((t["ms"] for t in busiest), reverse=True),
            }
        )
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--orders", type=int, default=6_000_000)
    parser.add_argument("--customers", type=int, default=1_000_000)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--out", type=Path, default=Path("results.json"))
    args = parser.parse_args()

    folder, logs = Path("data"), Path("data/event-log")
    shutil.rmtree(folder, ignore_errors=True)
    spark = get_spark(event_log=logs)
    spark.sparkContext.setLogLevel("ERROR")
    try:
        data.generate(spark, folder, args.orders, args.customers)
        report_times = measure(spark, folder, report_job.VERSIONS, args.repeats)
        skew_times = measure(spark, folder, skew_job.VERSIONS, args.repeats)
        version = spark.version
    finally:
        spark.stop()

    metrics = read_metrics(logs)
    results = {
        "measured": datetime.now(timezone.utc).strftime("%d %b %Y"),
        "machine": f"2 CPU cores, Python {platform.python_version()}, Spark {version}",
        "orders": args.orders,
        "customers": args.customers,
        "repeats": args.repeats,
        "report": describe(report_job.VERSIONS, report_times, metrics, args.repeats),
        "skew": describe(skew_job.VERSIONS, skew_times, metrics, args.repeats),
    }
    args.out.write_text(json.dumps(results, indent=1) + "\n", encoding="utf-8")
    for row in results["report"] + results["skew"]:
        print(f"{row['name']:26}{row['seconds']:>7}s  read {row['mb_read']:>7} MB  shuffled {row['mb_shuffled']:>7} MB")


if __name__ == "__main__":
    main()
