"""Verify Gold layer outputs in MinIO with small Spark SQL checks."""

from __future__ import annotations

from pathlib import Path
import sys


PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from spark.utils.spark_session import (  # noqa: E402
    create_spark_session,
    get_s3_bucket,
    s3_path,
    validate_minio_bucket_exists,
)


GOLD_TABLES = [
    "gold_daily_sales",
    "gold_product_revenue",
    "gold_customer_orders",
]


def show_query(spark, title: str, query: str, rows: int = 10) -> None:
    print(f"\n=== {title} ===")
    spark.sql(query).show(rows, truncate=False)


def main() -> None:
    try:
        bucket = get_s3_bucket()
        validate_minio_bucket_exists()
        spark = create_spark_session("RetailLakehouseGoldVerification")

        for table_name in GOLD_TABLES:
            path = s3_path(bucket, "gold", table_name)
            df = spark.read.parquet(path)
            df.createOrReplaceTempView(table_name)
            print(f"{table_name}: {df.count()} row(s) at {path}")

        silver_orders_path = s3_path(bucket, "silver", "orders")
        silver_orders = spark.read.parquet(silver_orders_path)
        silver_orders.createOrReplaceTempView("silver_orders")
        print(f"silver_orders: {silver_orders.count()} row(s) at {silver_orders_path}")

        show_query(
            spark,
            "Daily revenue trend",
            """
            SELECT
              order_date,
              total_revenue,
              order_count,
              total_items_sold,
              average_order_value
            FROM gold_daily_sales
            ORDER BY order_date
            """,
        )

        show_query(
            spark,
            "Top products by revenue",
            """
            SELECT
              product_name,
              category,
              total_revenue,
              total_quantity_sold,
              order_count
            FROM gold_product_revenue
            ORDER BY total_revenue DESC
            LIMIT 5
            """,
        )

        show_query(
            spark,
            "Revenue by category",
            """
            SELECT
              category,
              ROUND(SUM(total_revenue), 2) AS category_revenue,
              SUM(total_quantity_sold) AS total_quantity_sold
            FROM gold_product_revenue
            GROUP BY category
            ORDER BY category_revenue DESC
            """,
        )

        show_query(
            spark,
            "Customer lifetime spend",
            """
            SELECT
              customer_name,
              state,
              order_count,
              total_spend,
              first_order_date,
              last_order_date
            FROM gold_customer_orders
            ORDER BY total_spend DESC
            LIMIT 5
            """,
        )

        show_query(
            spark,
            "Order status breakdown",
            """
            SELECT
              order_status,
              COUNT(*) AS order_count
            FROM silver_orders
            GROUP BY order_status
            ORDER BY order_count DESC
            """,
        )

        spark.stop()
        print("\nGold verification completed.")

    except Exception as exc:
        print("\nGold verification failed.")
        print(f"Reason: {exc}")
        print("\nChecklist:")
        print("- Run Bronze, Silver, and Gold jobs before verification.")
        print("- Confirm MinIO is running with: docker compose ps")
        print("- Confirm Gold Parquet outputs exist in the retail-lakehouse bucket.")
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
