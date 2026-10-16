import argparse
import json
import logging
import os
import time
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F

from contracts import OPTIONAL_BRONZE, TABLES
from gold import write_gold
from silver import write_silver
from snapshot import PIPELINE_VERSION, fingerprints, inventory, publish, snapshot_id, write_latest

LOGGER = logging.getLogger(__name__)


def write_bronze(spark, stage, sources):
    counts = {}
    for name, path in sources.items():
        dataset = (
            spark.read.option("header", True)
            .option("inferSchema", False)
            .option("mode", "FAILFAST")
            .option("multiLine", name == "reviews")
            .option("escape", '"')
            .csv(str(path))
        )
        if "_source_file" in dataset.columns:
            raise ValueError(f"Reserved source column in {path.name}: _source_file")
        if name in TABLES:
            missing = sorted(set(TABLES[name].types) - set(dataset.columns))
            if missing:
                raise ValueError(f"Missing columns in {path.name}: {', '.join(missing)}")
        target = str(stage / "bronze" / name)
        dataset.withColumn("_source_file", F.lit(path.name)).write.parquet(target)
        counts[name] = spark.read.parquet(target).count()
        if not counts[name]:
            raise ValueError(f"{path.name} contains no data rows")
        LOGGER.info("Bronze %s: %s rows", name, f"{counts[name]:,}")
    return counts


def run_pipeline(spark, raw, output):
    started = time.perf_counter()
    raw, output = raw.resolve(), output.resolve()
    required = {name: table.filename for name, table in TABLES.items()}
    sources = inventory(raw, required, OPTIONAL_BRONZE)
    metadata = fingerprints(sources)
    batch_id = snapshot_id(metadata)
    snapshots = output / "snapshots"
    snapshots.mkdir(parents=True, exist_ok=True)
    destination = snapshots / batch_id
    if (destination / "manifest.json").is_file():
        write_latest(output, batch_id)
        LOGGER.info("Replay: existing snapshot %s reused", batch_id)
        return destination

    with TemporaryDirectory(prefix=".build-", dir=snapshots) as scratch:
        stage = Path(scratch) / "snapshot"
        stage.mkdir()
        bronze_counts = write_bronze(spark, stage, sources)
        LOGGER.info("Silver: validating schemas, keys, and references")
        silver_counts = write_silver(spark, stage, bronze_counts)
        LOGGER.info("Gold: reconciling orders and financial totals")
        gold_counts = write_gold(spark, stage, silver_counts["orders"]["accepted"])
        for name, count in gold_counts.items():
            LOGGER.info("Gold %s: %s rows", name, f"{count:,}")
        if fingerprints(inventory(raw, required, OPTIONAL_BRONZE)) != metadata:
            raise RuntimeError("The input files changed during processing. Retry with a stable batch.")

        manifest = {
            "snapshot_id": batch_id,
            "pipeline_version": PIPELINE_VERSION,
            "sources": metadata,
            "bronze": bronze_counts,
            "silver": silver_counts,
            "gold": gold_counts,
            "processing_seconds": round(time.perf_counter() - started, 2),
        }
        (stage / "manifest.json").write_text(
            json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        publish(stage, destination)

    write_latest(output, batch_id)
    LOGGER.info(
        "Published snapshot %s in %.2f s: %s", batch_id, time.perf_counter() - started, destination
    )
    return destination


def create_spark():
    spark = (
        SparkSession.builder.appName("olist-supply-chain-lakehouse")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("LAKEHOUSE_SHUFFLE_PARTITIONS", "8"))
        .config("spark.sql.csv.parser.columnPruning.enabled", "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    spark = create_spark()
    try:
        run_pipeline(spark, args.raw, args.output)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
