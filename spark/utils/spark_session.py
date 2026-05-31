"""Shared Spark session setup for the local MinIO lakehouse project."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from importlib.util import find_spec
from pathlib import Path

import boto3
from botocore.exceptions import ClientError, EndpointConnectionError
from dotenv import load_dotenv
from pyspark.sql import SparkSession


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_MINIO_BUCKET = "retail-lakehouse"


@dataclass(frozen=True)
class MinioConfig:
    endpoint_url: str
    bucket: str
    access_key: str
    secret_key: str
    region: str


def load_project_env() -> None:
    """Load local environment variables from the project .env file."""
    load_dotenv(PROJECT_ROOT / ".env")


def get_minio_config() -> MinioConfig:
    """Return validated local MinIO settings from environment configuration."""
    load_project_env()

    endpoint_url = os.getenv("S3_ENDPOINT_URL", "").strip()
    bucket = os.getenv("S3_BUCKET", "").strip()
    access_key = os.getenv("AWS_ACCESS_KEY_ID", "").strip()
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "").strip()
    region = os.getenv("AWS_REGION", "us-east-1").strip()

    missing = [
        name
        for name, value in {
            "S3_ENDPOINT_URL": endpoint_url,
            "S3_BUCKET": bucket,
            "AWS_ACCESS_KEY_ID": access_key,
            "AWS_SECRET_ACCESS_KEY": secret_key,
            "AWS_REGION": region,
        }.items()
        if not value
    ]
    if missing:
        raise ValueError(
            f"Missing required MinIO environment variable(s): {', '.join(missing)}. "
            "Copy .env.example to .env and use the local MinIO settings."
        )

    if bucket != DEFAULT_MINIO_BUCKET:
        raise ValueError(
            f"S3_BUCKET must be {DEFAULT_MINIO_BUCKET} for this local MinIO setup. "
            "Update .env to match .env.example."
        )

    if "amazonaws.com" in endpoint_url:
        raise ValueError(
            "S3_ENDPOINT_URL points to AWS. This project phase is MinIO-only; use http://localhost:9000."
        )

    return MinioConfig(
        endpoint_url=endpoint_url,
        bucket=bucket,
        access_key=access_key,
        secret_key=secret_key,
        region=region,
    )


def get_s3_bucket() -> str:
    """Return the MinIO bucket name used by s3a paths."""
    return get_minio_config().bucket


def validate_minio_bucket_exists() -> None:
    """Check that local MinIO is reachable and the project bucket exists."""
    config = get_minio_config()
    client = boto3.client(
        "s3",
        endpoint_url=config.endpoint_url,
        aws_access_key_id=config.access_key,
        aws_secret_access_key=config.secret_key,
        region_name=config.region,
    )

    try:
        client.head_bucket(Bucket=config.bucket)
    except EndpointConnectionError as exc:
        raise RuntimeError(
            f"Could not connect to MinIO at {config.endpoint_url}. "
            "Start it with: docker compose up -d"
        ) from exc
    except ClientError as exc:
        status_code = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if status_code == 404:
            raise RuntimeError(
                f"Bucket '{config.bucket}' does not exist in MinIO. "
                "Run docker compose up -d and confirm the createbucket service completed."
            ) from exc
        raise RuntimeError(
            f"Could not access MinIO bucket '{config.bucket}'. "
            "Check S3_ENDPOINT_URL and the local MinIO credentials in .env."
        ) from exc


def s3_path(bucket: str, layer: str, dataset: str) -> str:
    """Build an s3a path for a dataset in a lakehouse layer."""
    return f"s3a://{bucket}/{layer}/{dataset}/"


def detect_hadoop_version(default: str = "3.4.2") -> str:
    """Infer the Hadoop version bundled with the local PySpark install."""
    pyspark_spec = find_spec("pyspark")
    if not pyspark_spec or not pyspark_spec.origin:
        return default

    jars_dir = Path(pyspark_spec.origin).resolve().parent / "jars"
    for jar_path in jars_dir.glob("hadoop-client-runtime-*.jar"):
        match = re.search(r"hadoop-client-runtime-(.+)\.jar$", jar_path.name)
        if match:
            return match.group(1)

    return default


def cached_s3a_classpath(hadoop_version: str) -> str | None:
    """Return a classpath for locally cached S3A jars when Spark already downloaded them."""
    jars_dir = Path.home() / ".ivy2.5.2" / "jars"
    jar_patterns = [
        f"org.apache.hadoop_hadoop-aws-{hadoop_version}.jar",
        "software.amazon.awssdk_bundle-*.jar",
        "software.amazon.s3.analyticsaccelerator_analyticsaccelerator-s3-*.jar",
        "org.wildfly.openssl_wildfly-openssl-*.jar",
    ]

    jars: list[Path] = []
    for pattern in jar_patterns:
        matches = sorted(jars_dir.glob(pattern))
        if not matches:
            return None
        jars.append(matches[-1])

    return ":".join(str(jar) for jar in jars)


def create_spark_session(app_name: str = "RetailDataLakehouse") -> SparkSession:
    """Create a local SparkSession configured for MinIO through S3A.

    Spark uses the Hadoop S3A connector for paths such as:

        s3a://retail-lakehouse/bronze/orders/

    MinIO is S3-compatible, so Spark can use S3-style paths while all storage
    remains local in Docker. The credentials are local MinIO development values
    loaded from .env, not real AWS credentials.
    """
    config = get_minio_config()
    spark_master = os.getenv("SPARK_MASTER", "local[*]").strip()

    # hadoop-aws provides the S3A filesystem implementation. Its version should
    # match the Hadoop jars bundled with PySpark.
    hadoop_version = detect_hadoop_version()
    hadoop_aws_package = os.getenv(
        "SPARK_JARS_PACKAGES",
        f"org.apache.hadoop:hadoop-aws:{hadoop_version}",
    ).strip()
    local_s3a_classpath = cached_s3a_classpath(hadoop_version)

    builder = (
        SparkSession.builder.appName(app_name)
        .master(spark_master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.hadoop.fs.s3a.endpoint", config.endpoint_url)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.access.key", config.access_key)
        .config("spark.hadoop.fs.s3a.secret.key", config.secret_key)
        .config("spark.hadoop.fs.s3a.endpoint.region", config.region)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
    )

    if local_s3a_classpath:
        # On small local machines, avoiding spark.jars.packages after the first
        # download prevents Spark from copying the 600MB+ AWS SDK bundle into a
        # second temporary location.
        builder = (
            builder.config("spark.driver.extraClassPath", local_s3a_classpath)
            .config("spark.executor.extraClassPath", local_s3a_classpath)
        )
    elif hadoop_aws_package:
        builder = builder.config("spark.jars.packages", hadoop_aws_package)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))

    return spark
