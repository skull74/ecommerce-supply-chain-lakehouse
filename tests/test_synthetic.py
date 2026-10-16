import csv
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from contracts import TABLES
from generate_synthetic import generate
from snapshot import file_sha256


class SyntheticBatchTests(unittest.TestCase):
    def test_seeded_replay_and_injected_errors(self):
        with TemporaryDirectory() as work:
            raw = Path(work) / "raw"
            result = generate(raw, orders=600, seed=42)
            second = Path(work) / "second"
            self.assertEqual(result, generate(second, orders=600, seed=42))
            for table in TABLES.values():
                self.assertEqual(
                    file_sha256(raw / table.filename), file_sha256(second / table.filename)
                )
            self.assertEqual(result, generate(raw, orders=600, seed=42))
            with self.assertRaises(FileExistsError):
                generate(raw, orders=600, seed=43)

            with (raw / TABLES["orders"].filename).open(newline="", encoding="utf-8") as source:
                orders = list(csv.DictReader(source))
            with (raw / TABLES["order_items"].filename).open(newline="", encoding="utf-8") as source:
                negative_prices = sum(row["price"].startswith("-") for row in csv.DictReader(source))
            missing = {row["order_id"] for row in orders if not row["order_purchase_timestamp"]}
            duplicates = len(orders) - len({row["order_id"] for row in orders})
            self.assertEqual(duplicates, result["injected"]["extra_duplicate_orders"])
            self.assertEqual(len(missing), result["injected"]["missing_purchase_timestamp"])
            self.assertEqual(negative_prices, result["injected"]["negative_item_price"])
            self.assertGreater(min(duplicates, len(missing), negative_prices), 0)


if __name__ == "__main__":
    unittest.main()
