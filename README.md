# Olist E-Commerce Supply Chain Lakehouse

A PySpark batch pipeline for analyzing merchandise value, recorded payments, and delivery performance in Olist's Brazilian marketplace data. It reconciles source rows through the quality checks and verifies that order-level joins do not multiply financial totals.

## Architecture

```mermaid
flowchart TD
    A["Olist CSVs"] --> B["Bronze Parquet"]
    B --> C["Silver tables"]
    B --> D["Quarantine"]
    C --> E["Gold analytics"]
    E --> F["Snapshot manifest"]
```

| Layer | Output and grain |
| --- | --- |
| Bronze | One Parquet dataset per input CSV, with source columns retained as strings and a source filename field |
| Silver | Typed and validated orders, customers, products, sellers, order items, and payments |
| Quarantine | One record per rejected Silver row, with its source filename, first rejection reason, and original parsed fields as JSON |
| Gold | `order_economics` at one row per order, `monthly_state_performance` at month and customer state, and `monthly_seller_performance` at month and seller |

Order items and payments are aggregated separately before joining them to orders. Merchandise, freight, and recorded payments are separate BRL measures. Delivered merchandise value represents the item value of delivered orders. Late-delivery rates cover delivered orders with both a delivery timestamp and an estimate, using calendar dates. Seller rollups associate a late order with its sellers without attributing fault.

## Run with Docker Desktop

From the project folder, fetch the [Olist Brazilian E-Commerce Public Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce):

```powershell
py src/fetch_olist.py
docker compose config --quiet
docker compose run --rm lakehouse
docker compose run --rm lakehouse
```

If Kaggle blocks the automated download, download the ZIP from the dataset page and extract the CSVs directly into `data/raw`. The six required CSVs are orders, customers, products, sellers, order items, and payments. Reviews, geolocation, and the category translation are ingested into Bronze when present. Keep the raw CSVs and generated Parquet out of Git.

The first run publishes `data/snapshots/<snapshot-id>/` and writes `data/latest.json`. Read that snapshot's `manifest.json` for per-table input, accepted, rejected, and output row counts. A replay of identical inputs and pipeline version reuses the same snapshot. A changed input creates a new snapshot. A failed build leaves the latest successful snapshot available.

```powershell
$latest = Get-Content .\data\latest.json -Raw | ConvertFrom-Json
Get-Content (Join-Path .\data ($latest.path + '/manifest.json'))
```

## Verify with a synthetic batch

The integration test runs the full pipeline on a small fixture with split payments, multiple items, an orphan order, duplicate item keys, and an invalid price.

```powershell
docker compose run --rm lakehouse /work/tests/smoke.py
py -m unittest discover -s tests -p "test_*.py"
```

The smoke test checks that order value and payments are not inflated by join fanout, quarantine counts match the fixture, delivery metrics use the right denominator, and replay does not publish a second snapshot. The Python-only tests check input hashing, snapshot publishing, and CSV extraction.

## Run with local PySpark

The repository targets Python 3.10 or later, PySpark 3.5.8, and Java 17 for local use. The Docker path supplies Spark and Java. Use the Docker path on Windows if your local Spark filesystem setup is unavailable.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\spark-submit.cmd --master "local[2]" src/pipeline.py --raw data/raw --output data
```

## Operational scope

This is a local batch project using partitioned Parquet and Spark. Snapshot publication uses an atomic rename on the same filesystem. Run the pipeline with one fixed input directory per dataset. The latest pointer represents the most recently completed or explicitly replayed batch. Increment `PIPELINE_VERSION` in `src/snapshot.py` when transformation behavior changes and an identical input needs rebuilding.
