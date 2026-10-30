import argparse
import json
import logging
import time
from pathlib import Path
from statistics import median

from contracts import TABLES
from pipeline import create_spark
from snapshot import file_sha256

LOGGER = logging.getLogger(__name__)


def benchmark(spark, raw, output, runs):
    pointer = json.loads((output / "latest.json").read_text(encoding="utf-8"))
    snapshot = output / pointer["path"]
    manifest = json.loads((snapshot / "manifest.json").read_text(encoding="utf-8"))
    csv_path = raw / TABLES["orders"].filename
    parquet_path = snapshot / "bronze" / "orders"
    if file_sha256(csv_path) != manifest["sources"]["orders"]["sha256"]:
        raise ValueError("The orders CSV differs from the latest Bronze snapshot.")

    spark.conf.set("spark.sql.csv.parser.columnPruning.enabled", "true")
    readers = {
        "csv": lambda: spark.read.options(header=True, mode="FAILFAST", escape='"').csv(str(csv_path)),
        "parquet": lambda: spark.read.parquet(str(parquet_path)),
    }

    def count_by_status(read):
        read().createOrReplaceTempView("benchmark_orders")
        rows = spark.sql("SELECT order_status, count(*) AS rows FROM benchmark_orders GROUP BY order_status")
        return {row.order_status: row["rows"] for row in rows.collect()}

    expected = count_by_status(readers["csv"])
    if count_by_status(readers["parquet"]) != expected:
        raise ValueError("CSV and Parquet returned different order-status counts.")
    durations = {key: [] for key in readers}
    for trial in range(runs):
        formats = ("csv", "parquet") if trial % 2 == 0 else ("parquet", "csv")
        for name in formats:
            started = time.perf_counter()
            actual = count_by_status(readers[name])
            durations[name].append(time.perf_counter() - started)
            if actual != expected:
                raise ValueError(f"Order-status counts changed during the {name} benchmark.")

    return {
        "snapshot_id": pointer["snapshot_id"],
        "rows": sum(expected.values()),
        "runs_per_format": runs,
        "workload": "group order rows by order_status",
        "storage_bytes": {
            "csv": csv_path.stat().st_size,
            "parquet": sum(path.stat().st_size for path in parquet_path.rglob("*.parquet")),
        },
        "elapsed_seconds": {
            name: {"median": round(median(values), 4), "trials": [round(value, 4) for value in values]}
            for name, values in durations.items()
        },
    }


def write_benchmark(spark, raw, output, runs=3):
    result = benchmark(spark, raw, output, runs)
    artifact = output / "orders-format-benchmark.json"
    artifact.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    LOGGER.info("Wrote benchmark results to %s", artifact)


def main():
    parser = argparse.ArgumentParser(description="Compare equivalent CSV and Bronze Parquet reads.")
    parser.add_argument("--raw", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    spark = create_spark()
    try:
        write_benchmark(spark, args.raw, args.output, args.runs)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
