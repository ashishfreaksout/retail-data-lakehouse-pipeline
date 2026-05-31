"""Ingest local retail CSV files into the MinIO Bronze layer as Parquet."""

from __future__ import annotations

from pathlib import Path
import sys

from pyspark.sql import DataFrame
from pyspark.sql.functions import current_timestamp, input_file_name, to_date


PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from spark.utils.spark_session import (  # noqa: E402
    create_spark_session,
    get_s3_bucket,
    s3_path,
    validate_minio_bucket_exists,
)


REQUIRED_DATASETS = {
    "customers": "customers.csv",
    "products": "products.csv",
    "orders": "orders.csv",
    "order_items": "order_items.csv",
}


def select_input_dir() -> Path:
    """Prefer data/raw, but fall back to generated sample CSVs when raw is empty."""
    raw_dir = PROJECT_ROOT / "data" / "raw"
    sample_dir = PROJECT_ROOT / "data" / "sample"

    raw_csvs = sorted(raw_dir.glob("*.csv"))
    if raw_csvs:
        print(f"Using local raw CSV files from {raw_dir}")
        return raw_dir

    print(f"No CSV files found in {raw_dir}; falling back to sample CSV files in {sample_dir}")
    return sample_dir


def validate_input_files(input_dir: Path) -> None:
    missing = [
        filename
        for filename in REQUIRED_DATASETS.values()
        if not (input_dir / filename).exists()
    ]

    if missing:
        missing_list = ", ".join(missing)
        raise FileNotFoundError(
            f"Missing required CSV file(s) in {input_dir}: {missing_list}. "
            "If you want demo data, run: python data/sample/create_sample_retail_data.py"
        )


def read_csv(spark, path: Path) -> DataFrame:
    return (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .csv(str(path))
    )


def add_bronze_metadata(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("_source_file", input_file_name())
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_ingest_date", to_date(current_timestamp()))
    )


def main() -> None:
    try:
        bucket = get_s3_bucket()
        validate_minio_bucket_exists()
        input_dir = select_input_dir()
        validate_input_files(input_dir)

        spark = create_spark_session("RetailLakehouseBronzeIngest")

        for dataset, filename in REQUIRED_DATASETS.items():
            input_path = input_dir / filename
            output_path = s3_path(bucket, "bronze", dataset)

            df = add_bronze_metadata(read_csv(spark, input_path))
            row_count = df.count()

            print(f"{dataset}: read {row_count} row(s) from {input_path}")
            (
                df.write.mode("overwrite")
                .partitionBy("_ingest_date")
                .parquet(output_path)
            )
            print(f"{dataset}: wrote Bronze Parquet to {output_path}")

        spark.stop()
        print("Bronze ingestion completed.")

    except Exception as exc:
        print("\nBronze ingestion failed.")
        print(f"Reason: {exc}")
        print("\nChecklist:")
        print("- Start MinIO with: docker compose up -d")
        print("- Copy .env.example to .env and use the local MinIO settings.")
        print("- Confirm the retail-lakehouse bucket exists in the MinIO Console.")
        print("- Run the sample data generator if data/raw is empty.")
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
