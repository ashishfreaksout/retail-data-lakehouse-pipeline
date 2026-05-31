# Retail Data Lakehouse Pipeline with MinIO

## Professional Summary

This project demonstrates a local retail data lakehouse pipeline using PySpark and MinIO. It processes generated or local retail CSV files through Bronze, Silver, and Gold medallion layers and stores Parquet outputs in local S3-compatible object storage.

The project is designed for a Data Engineering portfolio and focuses on batch processing, object storage patterns, Parquet, partitioned lakehouse outputs, and clear documentation without requiring AWS.

## Problem Statement

Retail analytics pipelines often need to convert raw transaction files into clean, analytics-ready datasets. Cloud object storage is a common foundation for this pattern, but using cloud services can create setup friction and billing risk for a portfolio project.

## Solution Overview

This project uses MinIO to simulate S3-style object storage locally. PySpark runs on the local machine and writes Parquet files into MinIO using `s3a://` paths.

The pipeline:

1. Reads local retail CSV files from `data/raw/` or generated demo files from `data/sample/`.
2. Writes raw Bronze Parquet datasets to MinIO.
3. Cleans, types, filters, and deduplicates data into Silver datasets.
4. Builds Gold analytics outputs for daily sales, product revenue, and customer orders.
5. Provides SQL-style example queries and portfolio-ready documentation.

## Architecture Flow

```text
Local retail CSV files
  -> MinIO Bronze layer
  -> local PySpark processing
  -> MinIO Silver cleaned Parquet layer
  -> MinIO Gold analytics Parquet layer
  -> documentation and sample analytical queries
```

## Tools Used

- Python
- PySpark
- MinIO
- Docker Compose
- Parquet
- pandas
- boto3
- python-dotenv
- pyarrow

## Project Status

Phase 1 and the first Phase 2 validation pass are complete:

- MinIO runs locally with Docker Compose.
- The `retail-lakehouse` bucket is created automatically.
- Sample retail CSV data is generated locally.
- Bronze, Silver, and Gold Parquet outputs are written to MinIO.
- Gold outputs are verified with Spark SQL queries.
- Real screenshots are included in `screenshots/`.

## Why MinIO Instead of AWS

MinIO provides S3-compatible object storage locally. This lets the project demonstrate S3-style data lakehouse design without creating AWS resources, using real AWS credentials, or risking cloud billing.

No AWS services are used in this phase.

## Dataset Description

The starter project uses four retail datasets:

- `customers.csv`: customer profile data
- `products.csv`: product catalog data
- `orders.csv`: order headers
- `order_items.csv`: order line items

The included generator creates synthetic demo data only. Do not present it as real business data.

## Bronze, Silver, and Gold Layers

### Bronze

Raw CSV files are converted to Parquet and written to:

```text
s3a://retail-lakehouse/bronze/customers/
s3a://retail-lakehouse/bronze/products/
s3a://retail-lakehouse/bronze/orders/
s3a://retail-lakehouse/bronze/order_items/
```

Bronze outputs include simple ingestion metadata and are partitioned by ingestion date.

### Silver

Bronze files are cleaned, typed, deduplicated, filtered, and written to:

```text
s3a://retail-lakehouse/silver/customers/
s3a://retail-lakehouse/silver/products/
s3a://retail-lakehouse/silver/orders/
s3a://retail-lakehouse/silver/order_items/
```

The orders output includes an `order_year` partition column.

### Gold

Silver data is aggregated into analytics-ready datasets:

```text
s3a://retail-lakehouse/gold/gold_daily_sales/
s3a://retail-lakehouse/gold/gold_product_revenue/
s3a://retail-lakehouse/gold/gold_customer_orders/
```

Gold daily sales is partitioned by `order_year`.

## Setup Instructions

From the project root:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

cp .env.example .env
```

On macOS, PySpark also requires Java. This project was validated with OpenJDK 17. If needed:

```bash
brew install openjdk@17
```

Then add this to `.env`:

```bash
JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
```

The first Spark job may download the `hadoop-aws` package that provides the S3A connector. This is a Spark dependency download only; it does not create or use AWS services.

The `.env.example` file contains local MinIO development credentials:

```bash
S3_ENDPOINT_URL=http://localhost:9000
S3_BUCKET=retail-lakehouse
AWS_ACCESS_KEY_ID=minioadmin
AWS_SECRET_ACCESS_KEY=minioadmin
AWS_REGION=us-east-1
```

These are not real AWS credentials.

## Start MinIO

```bash
docker compose up -d
```

This starts:

- MinIO API: `http://localhost:9000`
- MinIO Console: `http://localhost:9001`
- Automatic bucket creation for `retail-lakehouse`

## Access the MinIO Console

Open:

```text
http://localhost:9001
```

Login:

```text
username: minioadmin
password: minioadmin
```

Confirm the `retail-lakehouse` bucket exists.

## Generate Sample Data

```bash
python data/sample/create_sample_retail_data.py
```

This creates:

- `data/sample/customers.csv`
- `data/sample/products.csv`
- `data/sample/orders.csv`
- `data/sample/order_items.csv`

## Run Bronze Ingestion

```bash
python spark/jobs/bronze_ingest.py
```

The job reads from `data/raw/` first. If `data/raw/` has no CSV files, it reads from `data/sample/`.

## Run Silver Transformation

```bash
python spark/jobs/silver_transform.py
```

Run this after Bronze ingestion succeeds.

## Run Gold Aggregation

```bash
python spark/jobs/gold_aggregate.py
```

Run this after Silver transformation succeeds.

## Verify Outputs in MinIO

Use the MinIO Console at `http://localhost:9001` and browse:

```text
retail-lakehouse/bronze/
retail-lakehouse/silver/
retail-lakehouse/gold/
```

You should see Parquet files after each job runs. Do not add fake screenshots or fake final results.

You can also check the bucket initialization logs:

```bash
docker compose logs createbucket
```

## Run Gold Verification Queries

After the Gold job succeeds, run:

```bash
python spark/jobs/verify_gold_outputs.py
```

This reads the Gold Parquet outputs from MinIO, registers Spark SQL temp views, and prints checks for:

- daily revenue trend
- top products by revenue
- revenue by category
- customer lifetime spend
- order status breakdown

## Results

Completed local validation produced these row counts:

| Layer | Dataset | Rows |
| --- | --- | ---: |
| Bronze | customers | 8 |
| Bronze | products | 6 |
| Bronze | orders | 20 |
| Bronze | order_items | 45 |
| Silver | customers | 8 |
| Silver | products | 6 |
| Silver | orders | 20 |
| Silver | order_items | 45 |
| Gold | gold_daily_sales | 9 |
| Gold | gold_product_revenue | 6 |
| Gold | gold_customer_orders | 8 |

See [docs/results.md](docs/results.md) for the validation summary.

## Screenshots

Real screenshots from the completed local run:

### MinIO Bucket Medallion Layers

![MinIO bucket showing Bronze, Silver, and Gold prefixes](screenshots/01-minio-bucket-medallion-layers.png)

### MinIO Gold Layer Datasets

![MinIO Gold layer showing analytics datasets](screenshots/02-minio-gold-layer-datasets.png)

### Terminal Gold Verification Output

![Terminal output showing Spark SQL Gold verification queries](screenshots/03-terminal-gold-verification-output.png)

## Makefile Commands

Optional shortcut commands:

```bash
make minio-up
make sample
make bronze
make silver
make gold
make verify
```

Run the local sample pipeline end to end:

```bash
make pipeline
```

## Troubleshooting

If `python` cannot import `pyspark`, confirm the project virtual environment is active:

```bash
source .venv/bin/activate
which python
python -c "import pyspark; print(pyspark.__version__)"
```

If Spark cannot find Java, install OpenJDK 17 and set `JAVA_HOME` in `.env`.

If Spark reports low disk space, free a few GB before rerunning. Spark and the S3A connector need local temporary space.

## Resume-Ready Bullets

- Built a local PySpark batch pipeline that processed retail CSV data into Bronze, Silver, and Gold Parquet layers.
- Used MinIO as local S3-compatible object storage to demonstrate lakehouse object-storage patterns without cloud billing.
- Implemented data cleaning, type casting, deduplication, invalid record filtering, and analytics-ready Gold aggregations.
- Added Spark SQL verification queries for Gold outputs including daily revenue trends, top products, revenue by category, customer lifetime spend, and order status breakdown.
- Containerized local object storage with Docker Compose and documented a reproducible beginner-friendly setup with real validation screenshots.

## Future Improvements

- Add automated data quality checks for nulls, uniqueness, and referential integrity.
- Add a small data quality report artifact after each run.
- Add a local notebook for exploratory analysis of Gold outputs.
- Add an optional future AWS S3 deployment guide after cost controls and account setup are available.
- Add CI checks for Python formatting and static validation.
