# MinIO Setup

## What MinIO Is

MinIO is an S3-compatible object storage system that runs locally in Docker. In this project, MinIO replaces AWS S3 so the full data lakehouse workflow can run without cloud billing.

The pipeline still uses `s3a://` paths because Spark talks to MinIO through the same S3-compatible API style it would use for cloud object storage.

## Why This Project Uses MinIO Instead of AWS

The current project goal is to demonstrate data engineering concepts without requiring an AWS account or paid cloud services.

MinIO lets this project show:

- S3-style bucket storage
- Bronze, Silver, and Gold lakehouse prefixes
- Parquet files in object storage
- PySpark reads and writes through `s3a://`
- A workflow that maps cleanly to AWS S3 later

No AWS services are used in this phase.

## Start MinIO

From the project root:

```bash
docker compose up -d
```

This starts:

- MinIO API: `http://localhost:9000`
- MinIO Console: `http://localhost:9001`
- Automatic bucket creation for `retail-lakehouse`

The MinIO data is persisted in a Docker volume named `retail-data-lakehouse-pipeline_minio-data`.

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

Bucket:

```text
retail-lakehouse
```

These are local development credentials only. Do not use them for real cloud accounts.

## Verify the Bucket Exists

Option 1: use the MinIO Console.

1. Open `http://localhost:9001`.
2. Log in with `minioadmin` / `minioadmin`.
3. Confirm the `retail-lakehouse` bucket exists.

Option 2: use Docker Compose logs.

```bash
docker compose logs createbucket
```

You should see:

```text
MinIO bucket retail-lakehouse is ready.
```

Option 3: use the MinIO client container.

```bash
docker compose run --rm --entrypoint /bin/sh createbucket -c "mc alias set local http://minio:9000 minioadmin minioadmin && mc ls local"
```

## Conceptual Mapping to AWS S3

This local project maps to AWS S3 concepts like this:

| Local MinIO | AWS S3 concept |
| --- | --- |
| MinIO server | S3 object storage service |
| `retail-lakehouse` bucket | S3 bucket |
| `bronze/`, `silver/`, `gold/` prefixes | S3 prefixes |
| `s3a://retail-lakehouse/...` | Spark S3A path |
| Local Docker volume | Durable object storage backend |

A future production version could replace MinIO with AWS S3 by changing endpoint and credential configuration, but this phase intentionally stays local.
