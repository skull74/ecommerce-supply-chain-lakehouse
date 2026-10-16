import logging

from pyspark.sql import Window, functions as F

from contracts import TABLES

LOGGER = logging.getLogger(__name__)


def cleaned_rows(raw, name, table):
    normalized = {
        column: F.when(F.length(F.trim(F.col(column))) > 0, F.trim(F.col(column)))
        for column in table.types
    }
    cleaned = raw.select(
        F.to_json(F.struct(*(F.col(column) for column in raw.columns if column != "_source_file")),
                  options={"ignoreNullFields": "false"}).alias("raw_payload"),
        "_source_file",
        *[
            expr.alias(column if table.types[column] == "string" else f"_raw_{column}")
            for column, expr in normalized.items()
        ],
    )
    for column, data_type in table.types.items():
        if data_type != "string":
            cleaned = cleaned.withColumn(column, F.expr(f"try_cast(`_raw_{column}` as {data_type})"))

    reasons = [
        F.when(F.col(f"_raw_{column}").isNotNull() & F.col(column).isNull(),
               F.lit(f"invalid_type:{column}"))
        for column, data_type in table.types.items() if data_type != "string"
    ]
    reasons.extend(
        F.when(F.col(column).isNull(), F.lit(f"missing:{column}"))
        for column in (*table.key, *table.required)
    )
    reasons.extend(
        F.when(F.col(column) < 0, F.lit(f"negative:{column}"))
        for column in table.nonnegative
    )
    if name == "orders":
        cleaned = cleaned.withColumn("order_status", F.lower("order_status"))
        reasons.append(
            F.when(F.col("order_delivered_customer_date") < F.col("order_purchase_timestamp"),
                   F.lit("delivery_before_purchase"))
        )

    return (
        cleaned.withColumn("_key_count", F.count(F.lit(1)).over(Window.partitionBy(*table.key)))
        .withColumn(
            "rejection_reason",
            F.coalesce(*reasons, F.when(F.col("_key_count") > 1, F.lit("duplicate_key"))),
        )
    )


def write_silver(spark, stage, bronze_counts):
    results = {}
    for name, table in TABLES.items():
        LOGGER.info("Silver %s: validating %s rows", name, f"{bronze_counts[name]:,}")
        raw = spark.read.parquet(str(stage / "bronze" / name))
        rows = cleaned_rows(raw, name, table)
        for column, parent in table.references:
            marker = f"_valid_{column}"
            keys = spark.read.parquet(str(stage / "silver" / parent)).select(
                column, F.lit(True).alias(marker)
            )
            rows = rows.join(keys, column, "left").withColumn(
                "rejection_reason",
                F.coalesce(
                    F.col("rejection_reason"),
                    F.when(F.col(marker).isNull(), F.lit(f"unknown:{column}")),
                ),
            ).drop(marker)

        rows.persist()
        try:
            counts = {row[0]: row[1] for row in rows.groupBy("rejection_reason").count().collect()}
            accepted_count = counts.pop(None, 0)
            rejected_count = sum(counts.values())
            if accepted_count + rejected_count != bronze_counts[name]:
                raise ValueError(f"Silver row counts do not reconcile for {name}")
            if accepted_count == 0:
                raise ValueError(f"No valid rows remain in {name}")

            accepted = rows.where(F.col("rejection_reason").isNull()).select(*table.types)
            if name == "orders":
                accepted = accepted.withColumn(
                    "order_month", F.date_format("order_purchase_timestamp", "yyyy-MM")
                )
                accepted.write.partitionBy("order_month").parquet(str(stage / "silver" / name))
            else:
                accepted.write.parquet(str(stage / "silver" / name))

            rows.where(F.col("rejection_reason").isNotNull()).select(
                "_source_file", "rejection_reason", "raw_payload"
            ).write.parquet(str(stage / "quarantine" / name))
            LOGGER.info(
                "Silver %s: %s accepted, %s quarantined",
                name, f"{accepted_count:,}", f"{rejected_count:,}",
            )
            results[name] = {
                "accepted": accepted_count,
                "rejected": rejected_count,
                "reasons": counts,
            }
        finally:
            rows.unpersist()
    return results
