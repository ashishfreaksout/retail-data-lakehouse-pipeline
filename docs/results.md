# Results

This document records the completed local validation run for the Retail Data Lakehouse Pipeline with MinIO.

## Completed Run

The pipeline was run locally with:

- PySpark local compute
- MinIO local S3-compatible object storage
- Docker Compose
- generated demo retail CSV data
- Parquet outputs in Bronze, Silver, and Gold layers

No AWS services were used.

## Row Counts

### Source and Bronze

| Dataset | Rows |
| --- | ---: |
| customers | 8 |
| products | 6 |
| orders | 20 |
| order_items | 45 |

### Silver

| Dataset | Rows |
| --- | ---: |
| customers | 8 |
| products | 6 |
| orders | 20 |
| order_items | 45 |

### Gold

| Gold output | Rows | Grain |
| --- | ---: | --- |
| gold_daily_sales | 9 | one row per order date |
| gold_product_revenue | 6 | one row per product |
| gold_customer_orders | 8 | one row per customer |

## Verification Queries

The Phase 2 verification script reads Gold Parquet outputs from MinIO and runs Spark SQL checks for:

- daily revenue trend
- top products by revenue
- revenue by category
- customer lifetime spend
- order status breakdown

Run:

```bash
python spark/jobs/verify_gold_outputs.py
```

## Evidence

Screenshots are stored in `screenshots/`:

- `01-minio-bucket-medallion-layers.png`
- `02-minio-gold-layer-datasets.png`
- `03-terminal-gold-verification-output.png`

These screenshots show the MinIO medallion folders, Gold datasets, and terminal verification output from the completed local run.
