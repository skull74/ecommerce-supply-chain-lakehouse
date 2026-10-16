import csv
import json
import sys
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from contracts import TABLES
from pipeline import create_spark, run_pipeline

TABLE_ROWS = {
    "customers": [("c1", "person-1", "SP"), ("c3", "person-1", "SP")],
    "products": [("p1", "books"), ("p2", "toys")],
    "sellers": [("s1", "SP"), ("s2", "RJ")],
    "orders": [
        ("o1", "c1", "delivered", "2018-01-01 09:00:00", "2018-01-07 10:00:00", "2018-01-05 00:00:00"),
        ("o2", "c1", "shipped", "2018-01-02 00:00:00", "", "2018-01-07 00:00:00"),
        ("o3", "c2", "shipped", "2018-01-03 00:00:00", "", "2018-01-08 00:00:00"),
        ("o4", "c3", "delivered", "2018-01-04 00:00:00", "2018-01-06 00:00:00", "2018-01-08 00:00:00"),
    ],
    "order_items": [
        ("o1", 1, "p1", "s1", "10.25", "2.00"),
        ("o1", 2, "p2", "s2", "20.75", "3.00"),
        ("o2", 1, "p1", "s1", "bad-price", "0.00"),
        ("o2", 2, "p1", "s1", "6.00", "1.00"),
        ("o2", 2, "p1", "s1", "7.00", "1.00"),
        ("o4", 1, "p1", "s1", "10.00", "1.00"),
    ],
    "order_payments": [
        ("o1", 1, "credit_card", "25.00"),
        ("o1", 2, "voucher", "11.00"),
        ("o2", 1, "voucher", "5.00"),
        ("o4", 1, "credit_card", "11.00"),
    ],
}


def main():
    spark = create_spark()
    try:
        with TemporaryDirectory(prefix="olist-smoke-") as work:
            raw, output = Path(work) / "raw", Path(work) / "data"
            raw.mkdir()
            for name, rows in TABLE_ROWS.items():
                table = TABLES[name]
                with (raw / table.filename).open("w", encoding="utf-8", newline="") as target:
                    writer = csv.writer(target)
                    writer.writerow(table.types)
                    writer.writerows(rows)

            snapshot = run_pipeline(spark, raw, output)
            status = json.loads((snapshot / "manifest.json").read_text(encoding="utf-8"))
            assert status["silver"]["orders"]["reasons"] == {"unknown:customer_id": 1}
            assert status["silver"]["order_items"]["reasons"] == {
                "invalid_type:price": 1, "duplicate_key": 2
            }
            orders = spark.read.parquet(str(snapshot / "gold" / "order_economics"))
            assert orders.count() == 3
            order1 = orders.where("order_id = 'o1'").first()
            assert order1.item_count == 2
            assert order1.merchandise_brl == Decimal("31.00")
            assert order1.freight_brl == Decimal("5.00")
            assert order1.payments_brl == Decimal("36.00")
            assert order1.delivery_days == 6 and order1.is_late is True
            assert orders.where("order_id = 'o2'").first().is_late is None

            monthly = spark.read.parquet(str(snapshot / "gold" / "monthly_state_performance")).first()
            assert monthly.orders_with_delivery_sla == 2 and monthly.late_delivery_pct == 50
            assert monthly.recorded_payments_brl == Decimal("52.00")
            sellers = spark.read.parquet(str(snapshot / "gold" / "monthly_seller_performance"))
            seller1 = sellers.where("seller_id = 's1'").first()
            assert seller1.orders_with_delivery_sla == 2 and seller1.late_delivery_pct == 50
            history = spark.read.parquet(str(snapshot / "gold" / "customer_ltv_history"))
            assert [
                (row.order_id, row.customer_ltv_brl)
                for row in history.orderBy("delivered_order_number").collect()
            ] == [("o1", Decimal("31.00")), ("o4", Decimal("41.00"))]
            assert run_pipeline(spark, raw, output) == snapshot
            assert len(list((output / "snapshots").iterdir())) == 1
            print("Passed: replay, quality quarantine, delivery metrics, and order-grain reconciliation.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
