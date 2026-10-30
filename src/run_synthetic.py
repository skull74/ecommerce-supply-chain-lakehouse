import argparse
import logging
from pathlib import Path

from benchmark import write_benchmark
from generate_synthetic import DEFAULT_ORDERS, DEFAULT_SEED, generate
from pipeline import create_spark, run_pipeline

LOGGER = logging.getLogger(__name__)


def main():
    parser = argparse.ArgumentParser(description="Build and benchmark a synthetic lakehouse snapshot.")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    output = args.output.resolve()
    raw = output / "raw"
    receipt = generate(raw, DEFAULT_ORDERS, DEFAULT_SEED)
    LOGGER.info("Synthetic batch ready: %s base orders", f"{receipt['orders_requested']:,}")

    spark = create_spark()
    try:
        run_pipeline(spark, raw, output)
        write_benchmark(spark, raw, output)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
