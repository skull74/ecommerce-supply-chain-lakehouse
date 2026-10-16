from pyspark.sql import Window, functions as F


def customer_ltv_history(economics):
    orders = Window.partitionBy("customer_unique_id").orderBy(
        "order_purchase_timestamp", "order_id"
    )
    return (
        economics.where(F.col("order_status") == "delivered")
        .select(
            "customer_unique_id", "order_id", "order_purchase_timestamp", "order_month",
            "merchandise_brl",
        )
        .withColumn("delivered_order_number", F.row_number().over(orders))
        .withColumn(
            "customer_ltv_brl",
            F.sum("merchandise_brl").over(
                orders.rowsBetween(Window.unboundedPreceding, Window.currentRow)
            ),
        )
    )


def write_gold(spark, stage, expected_orders):
    def read(name):
        return spark.read.parquet(str(stage / "silver" / name))

    orders, items, payments = read("orders"), read("order_items"), read("order_payments")
    item_totals = items.groupBy("order_id").agg(
        F.count("*").alias("item_count"),
        F.sum("price").alias("merchandise_brl"),
        F.sum("freight_value").alias("freight_brl"),
    )
    payment_totals = payments.groupBy("order_id").agg(
        F.sum("payment_value").alias("payments_brl"),
    )
    delivered = (
        (F.col("order_status") == "delivered")
        & F.col("order_delivered_customer_date").isNotNull()
    )
    economics = (
        orders.join(
            read("customers").select("customer_id", "customer_unique_id", "customer_state"),
            "customer_id",
        )
        .join(item_totals, "order_id", "left")
        .join(payment_totals, "order_id", "left")
        .fillna(0, ["item_count", "merchandise_brl", "freight_brl", "payments_brl"])
        .withColumn(
            "delivery_days",
            F.when(delivered, F.datediff("order_delivered_customer_date", "order_purchase_timestamp")),
        )
        .withColumn(
            "is_late",
            F.when(
                delivered & F.col("order_estimated_delivery_date").isNotNull(),
                F.to_date("order_delivered_customer_date") > F.to_date("order_estimated_delivery_date"),
            ),
        )
    )
    economics.persist()
    try:
        checks = economics.agg(
            F.count("*").alias("rows"),
            F.countDistinct("order_id").alias("orders"),
            F.count(F.when(F.col("order_status") == "delivered", 1)).alias("delivered_orders"),
            F.sum("merchandise_brl").alias("merchandise_brl"),
            F.sum("freight_brl").alias("freight_brl"),
            F.sum("payments_brl").alias("payments_brl"),
        ).first()
        if checks.rows != expected_orders or checks.orders != expected_orders:
            raise ValueError("Gold order grain does not reconcile with Silver orders")
        item_checks = items.agg(F.sum("price"), F.sum("freight_value")).first()
        payment_check = payments.agg(F.sum("payment_value")).first()[0]
        if (checks.merchandise_brl, checks.freight_brl, checks.payments_brl) != (
            item_checks[0], item_checks[1], payment_check
        ):
            raise ValueError("Gold financial totals do not reconcile to Silver")

        economics.write.partitionBy("order_month").parquet(
            str(stage / "gold" / "order_economics")
        )
        monthly = economics.groupBy("order_month", "customer_state").agg(
            F.count("*").alias("orders"),
            F.count(F.when(F.col("order_status") == "delivered", 1)).alias("delivered_orders"),
            F.sum(F.when(F.col("order_status") == "delivered", F.col("merchandise_brl"))
                  .otherwise(F.lit(0))).alias("delivered_merchandise_brl"),
            F.sum("payments_brl").alias("recorded_payments_brl"),
            F.round(F.avg("delivery_days"), 2).alias("avg_delivery_days"),
            F.count("is_late").alias("orders_with_delivery_sla"),
            F.round(F.avg(F.col("is_late").cast("double")) * 100, 2).alias("late_delivery_pct"),
        )
        sellers = items.join(
            economics.select("order_id", "order_month", "is_late"), "order_id"
        ).groupBy("order_month", "seller_id").agg(
            F.countDistinct("order_id").alias("orders"),
            F.count("*").alias("items"),
            F.sum("price").alias("merchandise_brl"),
            F.sum("freight_value").alias("freight_brl"),
            F.countDistinct(F.when(F.col("is_late"), F.col("order_id"))).alias(
                "orders_delivered_late"
            ),
            F.countDistinct(F.when(F.col("is_late").isNotNull(), F.col("order_id"))).alias(
                "orders_with_delivery_sla"
            ),
        ).withColumn(
            "late_delivery_pct",
            F.when(
                F.col("orders_with_delivery_sla") > 0,
                F.round(F.col("orders_delivered_late") * 100.0 / F.col("orders_with_delivery_sla"), 2),
            ),
        )
        outputs = {
            "monthly_state_performance": monthly,
            "monthly_seller_performance": sellers,
            "customer_ltv_history": customer_ltv_history(economics),
        }
        counts = {"order_economics": checks.orders}
        for name, table in outputs.items():
            path = str(stage / "gold" / name)
            writer = table.write
            if name != "customer_ltv_history" or checks.delivered_orders:
                writer = writer.partitionBy("order_month")
            writer.parquet(path)
            counts[name] = spark.read.parquet(path).count()
        return counts
    finally:
        economics.unpersist()
