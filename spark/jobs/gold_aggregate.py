"""Build analytics-ready Gold datasets from Silver retail data in MinIO."""

from __future__ import annotations

from pathlib import Path
import sys

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    countDistinct,
    max as spark_max,
    min as spark_min,
    round as spark_round,
    sum as spark_sum,
    year,
)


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
REVENUE_ORDER_STATUSES = ["completed", "shipped"]


def with_line_revenue(order_items: DataFrame) -> DataFrame:
    return order_items.withColumn("line_revenue", col("quantity") * col("unit_price"))


def revenue_orders(orders: DataFrame) -> DataFrame:
    return orders.filter(col("order_status").isin(REVENUE_ORDER_STATUSES))


def build_daily_sales(orders: DataFrame, order_items: DataFrame) -> DataFrame:
    facts = (
        with_line_revenue(order_items)
        .join(revenue_orders(orders).select("order_id", "order_date"), "order_id", "inner")
    )

    daily = (
        facts.groupBy("order_date")
        .agg(
            countDistinct("order_id").alias("order_count"),
            spark_round(spark_sum("line_revenue"), 2).alias("total_revenue"),
            spark_sum("quantity").alias("total_items_sold"),
        )
        .withColumn(
            "average_order_value",
            spark_round(col("total_revenue") / col("order_count"), 2),
        )
        .withColumn("order_year", year(col("order_date")))
    )

    return daily.select(
        "order_date",
        "order_count",
        "total_revenue",
        "total_items_sold",
        "average_order_value",
        "order_year",
    ).orderBy("order_date")


def build_product_revenue(products: DataFrame, orders: DataFrame, order_items: DataFrame) -> DataFrame:
    facts = (
        with_line_revenue(order_items)
        .join(revenue_orders(orders).select("order_id"), "order_id", "inner")
        .join(products.select("product_id", "product_name", "category"), "product_id", "left")
    )

    return (
        facts.groupBy("product_id", "product_name", "category")
        .agg(
            spark_round(spark_sum("line_revenue"), 2).alias("total_revenue"),
            spark_sum("quantity").alias("total_quantity_sold"),
            countDistinct("order_id").alias("order_count"),
        )
        .orderBy(col("total_revenue").desc())
    )


def build_customer_orders(customers: DataFrame, orders: DataFrame, order_items: DataFrame) -> DataFrame:
    facts = (
        with_line_revenue(order_items)
        .join(
            revenue_orders(orders).select("order_id", "customer_id", "order_date"),
            "order_id",
            "inner",
        )
        .join(customers.select("customer_id", "customer_name", "state"), "customer_id", "left")
    )

    return (
        facts.groupBy("customer_id", "customer_name", "state")
        .agg(
            countDistinct("order_id").alias("order_count"),
            spark_round(spark_sum("line_revenue"), 2).alias("total_spend"),
            spark_min("order_date").alias("first_order_date"),
            spark_max("order_date").alias("last_order_date"),
        )
        .orderBy(col("total_spend").desc())
    )


def write_gold(df: DataFrame, output_path: str, partition_cols: list[str] | None = None) -> None:
    writer = df.write.mode("overwrite")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.parquet(output_path)


def main() -> None:
    try:
        bucket = get_s3_bucket()
        validate_minio_bucket_exists()
        spark = create_spark_session("RetailLakehouseGoldAggregate")

        silver = {
            dataset: spark.read.parquet(s3_path(bucket, "silver", dataset))
            for dataset in DATASETS
        }

        gold_outputs = {
            "gold_daily_sales": build_daily_sales(silver["orders"], silver["order_items"]),
            "gold_product_revenue": build_product_revenue(
                silver["products"],
                silver["orders"],
                silver["order_items"],
            ),
            "gold_customer_orders": build_customer_orders(
                silver["customers"],
                silver["orders"],
                silver["order_items"],
            ),
        }

        for dataset, df in gold_outputs.items():
            output_path = s3_path(bucket, "gold", dataset)
            row_count = df.count()
            print(f"{dataset}: writing {row_count} analytics row(s) to {output_path}")

            if dataset == "gold_daily_sales":
                write_gold(df, output_path, ["order_year"])
            else:
                write_gold(df, output_path)

        spark.stop()
        print("Gold aggregation completed.")

    except Exception as exc:
        print("\nGold aggregation failed.")
        print(f"Reason: {exc}")
        print("\nChecklist:")
        print("- Run Bronze and Silver successfully before running Gold.")
        print("- Confirm MinIO is running with: docker compose ps")
        print("- Confirm the Silver Parquet paths exist in the retail-lakehouse bucket.")
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
