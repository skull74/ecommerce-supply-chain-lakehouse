import argparse
import csv
import json
import logging
import random
from collections import Counter
from contextlib import ExitStack
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from contracts import TABLES

LOGGER = logging.getLogger(__name__)
STATES = ("SP", "RJ", "MG", "PR", "RS", "BA")
CATEGORIES = ("books", "electronics", "home", "sports", "toys")
START = datetime(2026, 10, 1)
DEFAULT_ORDERS = 100_000
DEFAULT_SEED = 202610


def brl(cents):
    whole, fraction = divmod(abs(cents), 100)
    sign = "-" if cents < 0 else ""
    return f"{sign}{whole}.{fraction:02d}"


def write_batch(directory, orders, seed):
    randomizer = random.Random(seed)
    defects = Counter()
    rows = Counter()
    with ExitStack() as resources:
        writers = {}
        for name, table in TABLES.items():
            handle = resources.enter_context(
                (directory / table.filename).open("w", encoding="utf-8", newline="")
            )
            writers[name] = csv.writer(handle)
            writers[name].writerow(table.types)

        def write(name, values):
            writers[name].writerow(values)
            rows[name] += 1

        for product in range(1, 1001):
            write("products", (f"product-{product}", CATEGORIES[product % len(CATEGORIES)]))
        for seller in range(1, 151):
            write("sellers", (f"seller-{seller}", STATES[seller % len(STATES)]))

        for index in range(1, orders + 1):
            order_id, customer_id = f"order-{index}", f"customer-{index}"
            person = randomizer.randrange(1, max(2, orders // 2) + 1)
            write("customers", (customer_id, f"person-{person}", STATES[person % len(STATES)]))
            purchase = START + timedelta(minutes=randomizer.randrange(31 * 24 * 60))
            estimate = purchase + timedelta(days=randomizer.randint(4, 12))
            status = randomizer.choices(("delivered", "shipped", "canceled"), (89, 8, 3))[0]
            delivered = purchase + timedelta(days=randomizer.randint(2, 16))
            purchase_value = purchase
            if index % 223 == 0:
                purchase_value = ""
                defects["missing_purchase_timestamp"] += 1
            order = (
                order_id, customer_id, status, purchase_value,
                delivered if status == "delivered" else "", estimate,
            )
            write("orders", order)
            if index % 251 == 0:
                write("orders", order)
                defects["extra_duplicate_orders"] += 1

            total = 0
            for line in range(1, randomizer.choices((1, 2, 3), (75, 20, 5))[0] + 1):
                price = randomizer.randint(900, 85_000)
                freight = randomizer.randint(400, 3500)
                total += price + freight
                if index % 199 == 0 and line == 1:
                    price = -price
                    defects["negative_item_price"] += 1
                write("order_items", (
                    order_id, line, f"product-{randomizer.randint(1, 1000)}",
                    f"seller-{randomizer.randint(1, 150)}", brl(price), brl(freight),
                ))

            if randomizer.random() < 0.12:
                voucher = total // 5
                write("order_payments", (order_id, 1, "voucher", brl(voucher)))
                write("order_payments", (order_id, 2, "credit_card", brl(total - voucher)))
            else:
                write("order_payments", (order_id, 1, "credit_card", brl(total)))

    return {"orders_requested": orders, "seed": seed, "rows": dict(rows), "injected": dict(defects)}


def generate(destination, orders, seed):
    receipt_path = destination / "generation.json"
    if destination.exists():
        if receipt_path.is_file():
            receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
            complete = all((destination / table.filename).is_file() for table in TABLES.values())
            if complete and (receipt["orders_requested"], receipt["seed"]) == (orders, seed):
                return receipt
        raise FileExistsError(f"Choose an unused input directory: {destination}")

    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".synth-", dir=destination.parent) as work:
        batch = Path(work) / "raw"
        batch.mkdir()
        receipt = write_batch(batch, orders, seed)
        (batch / receipt_path.name).write_text(
            json.dumps(receipt, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        batch.rename(destination)
    return receipt


def main():
    parser = argparse.ArgumentParser(description="Generate a repeatable dirty commerce batch.")
    parser.add_argument("--orders", type=int, default=DEFAULT_ORDERS)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--destination", type=Path, default=Path("data/synthetic/raw"))
    args = parser.parse_args()
    if args.orders < 1:
        parser.error("--orders must be positive")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    receipt = generate(args.destination, args.orders, args.seed)
    LOGGER.info("Synthetic input ready in %s", args.destination)
    LOGGER.info("%s", json.dumps(receipt, sort_keys=True))


if __name__ == "__main__":
    main()
