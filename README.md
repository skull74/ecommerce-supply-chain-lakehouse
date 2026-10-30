# E-Commerce Supply Chain Lakehouse

Marketplace teams need order, payment, and delivery metrics that reconcile even when source records contain duplicates or invalid values. This PySpark pipeline processes either public Olist data or a seeded synthetic batch and publishes partitioned Parquet tables for merchandise value, seller delivery performance, and observed customer lifetime value.

## Architecture

```mermaid
flowchart TD
    A["Olist or synthetic CSVs"] --> B["Bronze Parquet"]
    B --> C["Silver validation and typing"]
    C --> D["Quarantined rows"]
    C --> E["Gold analytics"]
    E --> F["Snapshot manifest"]
```

| Gold table | Grain | Measures |
| --- | --- | --- |
| `order_economics` | Order | Merchandise, freight, payments, and delivery timing |
| `monthly_state_performance` | Purchase month and customer state | Delivered merchandise value, recorded payments, and late-delivery rate |
| `monthly_seller_performance` | Purchase month and seller | Merchandise, freight, and distinct late orders divided by distinct orders with a delivery estimate and actual date |
| `customer_ltv_history` | Customer and delivered order | Cumulative delivered merchandise value in BRL, ordered by purchase time and order ID |

## Engineering Decisions

- **Replay and publication.** Hash every input CSV and include the pipeline version in the snapshot ID. Identical inputs reuse the published snapshot. Failed builds leave the last complete snapshot available.
- **Data quality.** Bronze preserves source fields as strings. Silver enforces types, required fields, unique keys, and references. Quarantine records the source, original parsed fields, and first rejection reason.
- **Financial reconciliation.** Aggregate items and payments independently before joining to orders. Gold checks order cardinality and reconciles merchandise, freight, and payments with Silver. Merchandise value excludes freight and is distinct from recorded payments.
- **Analytics layout.** Partition populated Gold tables by purchase month. Compute running customer value with a window over the stable customer ID. Calculate delivery rates only for eligible delivered orders. Seller-level results associate orders with sellers without assigning fault.

## How to Run

Run from the project folder with Docker Desktop running. The Spark image includes Java and PySpark. Copy `.env.example` to `.env` only if you want to adjust the default shuffle partition count.

### Public Olist data

```powershell
py src/fetch_olist.py
docker compose config --quiet
docker compose run --rm lakehouse
docker compose run --rm lakehouse
```

If the download is blocked, extract the CSVs from the [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) into `data/raw`. The six required files cover orders, customers, items, payments, products, and sellers. Reviews, geolocation, and category translations are optional Bronze sources.

### Run the synthetic pipeline

```powershell
docker compose run --rm synthetic
Get-Content .\data\synthetic\orders-format-benchmark.json
```

The `synthetic` service generates the seeded October 2026 CSVs, builds the Spark snapshot, and benchmarks CSV against Bronze Parquet. It exits non-zero if any step fails. The batch contains missing purchase times, duplicate orders, and negative item prices. Repeating the command reuses the same input and snapshot. Input files and generated outputs stay out of Git.

### Automated CI checks

`.github/workflows/ci.yml` runs pytest on every push to `main` using Python 3.11, Java 17, and local Spark. The suite uses tiny fixtures to check Silver schema normalization, duplicate-key rejection, and quarantine routing. CI doesn't need Olist downloads or the full synthetic batch.

```powershell
docker compose run --rm tests
docker compose run --rm lakehouse /work/tests/smoke.py
```

With Python 3.11 and Java 17 configured locally, the same pytest suite can also run with `py -3.11 -m pip install -r requirements.txt -r requirements-dev.txt` followed by `py -3.11 -m pytest -q`.

### CSV and Parquet benchmark

```powershell
docker compose run --rm lakehouse /work/src/benchmark.py --raw /work/data/raw --output /work/data --runs 3
Get-Content .\data\orders-format-benchmark.json
```

The benchmark checks that both formats return the same order-status counts, warms both readers, alternates execution order, and records storage bytes and median query time. It measures one local Spark workload. File-system cache behavior and hardware can affect the results.

### Inspect the latest snapshot

```powershell
$latest = Get-Content .\data\latest.json -Raw | ConvertFrom-Json
Get-Content (Join-Path .\data ($latest.path + '/manifest.json'))
```

For a synthetic run, use `data/synthetic/latest.json` with `data/synthetic` as the output root. For local Spark, install `requirements.txt` with Python 3.10 or newer and Java 17, then run `spark-submit --master "local[2]" src/pipeline.py --raw data/raw --output data`.

## Verified Run Output

### Olist baseline

The first complete Spark run published version 1 snapshot `b79d5ef4193e11e49302ccdf`. These counts are from its saved manifest and output files.

| Validation | Result |
| --- | ---: |
| Bronze rows across nine source tables | 1,550,922 |
| Order rows in Bronze and Gold | 99,441 each |
| Silver quarantined rows across six validated tables | 0 |
| Gold state-month rows | 565 |
| Gold seller-month rows | 16,441 |
| Orders CSV size | 17,654,914 bytes |
| Bronze orders Parquet data files | 10,456,053 bytes |
| CSV median scan and aggregation | 0.4231 s |
| Parquet median scan and aggregation | 0.3041 s |

Replaying the Olist batch reused the same snapshot. In three timed trials per format, grouping the 99,441 orders by status returned matching results. Parquet used 40.8% less storage and the median workload time was 28.1% lower on this machine.

### Synthetic pipeline verification

The default generator produced **443,666 rows across six CSVs**, including **100,000 base orders**. Checks against the generated files confirmed **398 extra duplicate orders**, **448 distinct orders with missing purchase timestamps**, and **502 negative item prices**. The missing-timestamp count is at order-ID grain because one affected order has a duplicate input row.

The Spark run published snapshot `5441f18e6dd9c79800ccb6bb` in **52.52 seconds**. Silver reconciled all 443,666 input rows.

| Validation | Result |
| --- | ---: |
| Silver rows accepted | 439,865 |
| Silver rows quarantined | 3,801 |
| Gold order economics rows | 99,155 |
| Gold state-month rows | 6 |
| Gold seller-month rows | 150 |
| Gold customer lifetime value history rows | 88,325 |

The Docker smoke test passed its replay, quarantine, delivery metric, lifetime value, and order-level reconciliation checks.

The three project phases cover Olist ingestion, synthetic data with Gold analytics, and performance benchmarking with documentation.
