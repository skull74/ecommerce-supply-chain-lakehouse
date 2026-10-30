import json
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import TimestampType

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import silver
from contracts import TABLES


@pytest.fixture(scope="module")
def silver_outputs(tmp_path_factory):
    stage = tmp_path_factory.mktemp("silver")
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("silver-tests")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        tables = {name: TABLES[name] for name in ("customers", "orders")}
        timestamp = "2026-10-01 10:30:00"
        data = {
            "customers": [("c1", "person-1", "SP")],
            "orders": [
                (" valid ", "c1", " Delivered ", timestamp, None, None),
                ("dup", "c1", "shipped", timestamp, None, None),
                ("dup", "c1", "delivered", timestamp, None, None),
                ("bad-time", "c1", "shipped", "unknown-time", None, None),
                ("blank", "c1", "shipped", " ", None, None),
                ("orphan", "c2", "shipped", timestamp, None, None),
            ],
        }
        for name, rows in data.items():
            fields = ", ".join(f"{field} string" for field in tables[name].types)
            frame = spark.createDataFrame(rows, schema=fields)
            frame.selectExpr("*", f"'{tables[name].filename}' AS _source_file").write.parquet(
                str(stage / "bronze" / name)
            )

        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(silver, "TABLES", tables)
            report = silver.write_silver(spark, stage, {name: len(rows) for name, rows in data.items()})

        accepted = spark.read.parquet(str(stage / "silver" / "orders"))
        rejected = spark.read.parquet(str(stage / "quarantine" / "orders")).collect()
        return accepted.schema, accepted.collect(), rejected, report["orders"]
    finally:
        spark.stop()


def test_silver_casts_and_normalizes_order_fields(silver_outputs):
    schema, accepted, _, _ = silver_outputs
    assert isinstance(schema["order_purchase_timestamp"].dataType, TimestampType)
    assert accepted[0].order_id == "valid"
    assert accepted[0].order_status == "delivered"
    assert accepted[0].order_purchase_timestamp.year == 2026
    assert str(accepted[0].order_month)[:7] == "2026-10"


def test_duplicate_key_rows_are_excluded_from_silver(silver_outputs):
    _, accepted, rejected, report = silver_outputs
    assert [row.order_id for row in accepted] == ["valid"]
    duplicates = [row for row in rejected if row.rejection_reason == "duplicate_key"]
    assert [json.loads(row.raw_payload)["order_id"] for row in duplicates] == ["dup", "dup"]
    assert report["reasons"]["duplicate_key"] == 2


def test_invalid_rows_are_written_to_quarantine(silver_outputs):
    _, _, rejected, report = silver_outputs
    payloads = {
        row.rejection_reason: json.loads(row.raw_payload)
        for row in rejected if row.rejection_reason != "duplicate_key"
    }
    assert report["accepted"] == 1 and report["rejected"] == 5
    assert {row._source_file for row in rejected} == {TABLES["orders"].filename}
    assert payloads["invalid_type:order_purchase_timestamp"]["order_purchase_timestamp"] == "unknown-time"
    assert payloads["missing:order_purchase_timestamp"]["order_id"] == "blank"
    assert payloads["unknown:customer_id"]["customer_id"] == "c2"
