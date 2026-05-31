# Architecture

## Overview

This project demonstrates a local PySpark batch pipeline that writes a retail data lakehouse to MinIO. MinIO provides S3-compatible object storage locally in Docker, so the project can show cloud-style lakehouse patterns without using AWS services or creating cloud billing risk.

Architecture flow:

```text
Local retail CSV files
  -> MinIO Bronze Parquet
  -> Local PySpark transformations
  -> MinIO Silver cleaned Parquet
  -> Local PySpark aggregations
  -> MinIO Gold analytics Parquet
  -> Sample analytical SQL
```

## Components

### Local CSV Input

The pipeline starts with CSV files in `data/raw/`. If that directory has no CSV files, the Bronze job can read generated demo files from `data/sample/`.

Expected source files:

- `customers.csv`
- `products.csv`
- `orders.csv`
- `order_items.csv`

### MinIO Object Storage

MinIO stores the lakehouse layers in the `retail-lakehouse` bucket:

- `bronze/`
- `silver/`
- `gold/`

MinIO is S3-compatible, so Spark can write to `s3a://retail-lakehouse/...` paths while all data remains local.

### Local PySpark Processing

PySpark runs locally on the developer machine using `local[*]`. Spark reads from and writes to MinIO with the `s3a://` protocol through the Hadoop S3A connector.

### Bronze Layer

The Bronze layer stores raw source data as Parquet with simple ingestion metadata. It preserves the original business columns from the CSV input.

Example paths:

```text
s3a://retail-lakehouse/bronze/customers/
s3a://retail-lakehouse/bronze/products/
s3a://retail-lakehouse/bronze/orders/
s3a://retail-lakehouse/bronze/order_items/
```

Bronze outputs are partitioned by ingestion date.

### Silver Layer

The Silver layer stores cleaned and standardized datasets:

- normalized column names
- typed dates and numeric fields
- duplicate removal by entity keys
- invalid record filtering

Example paths:

```text
s3a://retail-lakehouse/silver/customers/
s3a://retail-lakehouse/silver/products/
s3a://retail-lakehouse/silver/orders/
s3a://retail-lakehouse/silver/order_items/
```

Orders are partitioned by `order_year` to demonstrate partitioned data lake output.

### Gold Layer

The Gold layer stores analytics-ready aggregates:

- `gold_daily_sales`
- `gold_product_revenue`
- `gold_customer_orders`

Example paths:

```text
s3a://retail-lakehouse/gold/gold_daily_sales/
s3a://retail-lakehouse/gold/gold_product_revenue/
s3a://retail-lakehouse/gold/gold_customer_orders/
```

Daily sales are partitioned by `order_year`.

## Parquet Format

Parquet is used because it is columnar, compressed, efficient for analytical scans, and standard across lakehouse tools.

## Cloud-Billing-Free Design

This phase avoids AWS completely. MinIO runs locally in Docker, and PySpark runs locally on the developer machine. There are no cloud resources and no always-running paid services.

## Validation Evidence

The completed local run produced:

- Bronze outputs for customers, products, orders, and order items
- Silver cleaned outputs for the same four datasets
- Gold analytics outputs for daily sales, product revenue, and customer orders
- Spark SQL verification results from the Gold layer

See `docs/results.md` and the `screenshots/` folder for the recorded validation outputs.

## Future Production Version

A future production version could map the same design to AWS S3 by replacing the MinIO endpoint and credentials with production object-storage settings. At that point, the project could evaluate:

- AWS S3
- AWS Glue jobs or crawlers
- EMR Serverless
- Databricks
- Lake Formation
- Athena
- Redshift Spectrum

Those services are intentionally not used in this local MinIO phase.
