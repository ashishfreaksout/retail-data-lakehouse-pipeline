"""Transform Bronze retail data from MinIO into cleaned Silver Parquet datasets."""

from __future__ import annotations

from pathlib import Path
import re
import sys

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, lower, to_date, trim, upper, year


PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from spark.utils.spark_session import (  # noqa: E402
    create_spark_session,
    get_s3_bucket,
    s3_path,
    validate_minio_bucket_exists,
)


DATASETS = ["customers", "products", "orders", "order_items"]
VALID_ORDER_STATUSES = ["completed", "shipped", "processing", "cancelled"]


def clean_column_name(name: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9]+", "_", name.strip().lower())
    return cleaned.strip("_")


def standardize_columns(df: DataFrame) -> DataFrame:
    for existing_name in df.columns:
        cleaned_name = clean_column_name(existing_name)
        if existing_name != cleaned_name:
            df = df.withColumnRenamed(existing_name, cleaned_name)
    return df


def transform_customers(df: DataFrame) -> DataFrame:
    return (
        standardize_columns(df)
        .select("customer_id", "customer_name", "email", "state", "created_at")
        .withColumn("customer_id", col("customer_id").cast("long"))
        .withColumn("customer_name", trim(col("customer_name")))
        .withColumn("email", lower(trim(col("email"))))
        .withColumn("state", upper(trim(col("state"))))
        .withColumn("created_at", to_date(col("created_at")))
        .filter(col("customer_id").isNotNull())
        .filter(col("email").isNotNull())
        .filter(col("created_at").isNotNull())
        .dropDuplicates(["customer_id"])
    )


def transform_products(df: DataFrame) -> DataFrame:
    return (
        standardize_columns(df)
        .select("product_id", "product_name", "category", "unit_price")
        .withColumn("product_id", col("product_id").cast("long"))
        .withColumn("product_name", trim(col("product_name")))
        .withColumn("category", trim(col("category")))
        .withColumn("unit_price", col("unit_price").cast("double"))
        .filter(col("product_id").isNotNull())
        .filter(col("product_name").isNotNull())
        .filter(col("unit_price").isNotNull())
        .filter(col("unit_price") >= 0)
        .dropDuplicates(["product_id"])
    )


def transform_orders(df: DataFrame) -> DataFrame:
    return (
        standardize_columns(df)
        .select("order_id", "customer_id", "order_date", "order_status")
        .withColumn("order_id", col("order_id").cast("long"))
        .withColumn("customer_id", col("customer_id").cast("long"))
        .withColumn("order_date", to_date(col("order_date")))
        .withColumn("order_status", lower(trim(col("order_status"))))
        .withColumn("order_year", year(col("order_date")))
        .filter(col("order_id").isNotNull())
        .filter(col("customer_id").isNotNull())
        .filter(col("order_date").isNotNull())
        .filter(col("order_status").isin(VALID_ORDER_STATUSES))
        .dropDuplicates(["order_id"])
    )


def transform_order_items(df: DataFrame) -> DataFrame:
    return (
        standardize_columns(df)
        .select("order_item_id", "order_id", "product_id", "quantity", "unit_price")
        .withColumn("order_item_id", col("order_item_id").cast("long"))
        .withColumn("order_id", col("order_id").cast("long"))
        .withColumn("product_id", col("product_id").cast("long"))
        .withColumn("quantity", col("quantity").cast("long"))
        .withColumn("unit_price", col("unit_price").cast("double"))
        .filter(col("order_item_id").isNotNull())
        .filter(col("order_id").isNotNull())
        .filter(col("product_id").isNotNull())
        .filter(col("quantity").isNotNull())
        .filter(col("unit_price").isNotNull())
        .filter(col("quantity") > 0)
        .filter(col("unit_price") >= 0)
        .dropDuplicates(["order_item_id"])
    )


def write_silver(df: DataFrame, output_path: str, partition_cols: list[str] | None = None) -> None:
    writer = df.write.mode("overwrite")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.parquet(output_path)


def main() -> None:
    try:
        bucket = get_s3_bucket()
        validate_minio_bucket_exists()
        spark = create_spark_session("RetailLakehouseSilverTransform")

        bronze = {
            dataset: spark.read.parquet(s3_path(bucket, "bronze", dataset))
            for dataset in DATASETS
        }

        silver = {
            "customers": transform_customers(bronze["customers"]),
            "products": transform_products(bronze["products"]),
            "orders": transform_orders(bronze["orders"]),
            "order_items": transform_order_items(bronze["order_items"]),
        }

        for dataset, df in silver.items():
            output_path = s3_path(bucket, "silver", dataset)
            row_count = df.count()
            print(f"{dataset}: writing {row_count} cleaned row(s) to {output_path}")

            if dataset == "orders":
                write_silver(df, output_path, ["order_year"])
            else:
                write_silver(df, output_path)

        spark.stop()
        print("Silver transformation completed.")

    except Exception as exc:
        print("\nSilver transformation failed.")
        print(f"Reason: {exc}")
        print("\nChecklist:")
        print("- Run Bronze ingestion successfully before running Silver.")
        print("- Confirm MinIO is running with: docker compose ps")
        print("- Confirm S3_ENDPOINT_URL, S3_BUCKET, and local MinIO credentials are set in .env.")
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
