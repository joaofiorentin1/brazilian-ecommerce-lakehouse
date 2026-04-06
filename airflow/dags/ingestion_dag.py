"""
DAG: Olist Bronze Ingestion
Ingests raw CSV files from the Olist dataset into MinIO (Bronze layer).
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

import boto3
from airflow.decorators import dag, task
from airflow.utils.dates import days_ago

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID", "minio")
MINIO_SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "minio123")
BRONZE_BUCKET = "bronze"
DATA_DIR = Path("/opt/airflow/data/olist")

OLIST_FILES = [
    "olist_orders_dataset.csv",
    "olist_customers_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_products_dataset.csv",
    "olist_sellers_dataset.csv",
    "olist_order_payments_dataset.csv",
    "olist_order_reviews_dataset.csv",
    "product_category_name_translation.csv",
]


@dag(
    dag_id="olist_bronze_ingestion",
    default_args=DEFAULT_ARGS,
    description="Ingests Olist CSV files into MinIO Bronze layer",
    schedule_interval="@daily",
    start_date=days_ago(1),
    catchup=False,
    tags=["olist", "bronze", "ingestion"],
)
def olist_bronze_ingestion():

    @task()
    def create_bronze_bucket() -> str:
        """Creates the bronze bucket in MinIO if it doesn't exist."""
        client = boto3.client(
            "s3",
            endpoint_url=MINIO_ENDPOINT,
            aws_access_key_id=MINIO_ACCESS_KEY,
            aws_secret_access_key=MINIO_SECRET_KEY,
        )
        existing = [b["Name"] for b in client.list_buckets().get("Buckets", [])]
        if BRONZE_BUCKET not in existing:
            client.create_bucket(Bucket=BRONZE_BUCKET)
            print(f"Bucket '{BRONZE_BUCKET}' created.")
        else:
            print(f"Bucket '{BRONZE_BUCKET}' already exists.")
        return BRONZE_BUCKET

    @task()
    def upload_csv_to_bronze(filename: str, bucket: str) -> dict:
        """Uploads a CSV file to the bronze bucket."""
        local_path = DATA_DIR / filename
        if not local_path.exists():
            raise FileNotFoundError(f"File not found: {local_path}")

        client = boto3.client(
            "s3",
            endpoint_url=MINIO_ENDPOINT,
            aws_access_key_id=MINIO_ACCESS_KEY,
            aws_secret_access_key=MINIO_SECRET_KEY,
        )

        partition = datetime.utcnow().strftime("year=%Y/month=%m/day=%d")
        s3_key = f"olist/{partition}/{filename}"

        client.upload_file(str(local_path), bucket, s3_key)
        size = local_path.stat().st_size
        print(f"Uploaded {filename} -> s3://{bucket}/{s3_key} ({size} bytes)")

        return {"file": filename, "s3_key": s3_key, "size_bytes": size}

    @task()
    def log_ingestion_summary(results: list[dict]) -> None:
        """Logs a summary of all uploaded files."""
        total = sum(r["size_bytes"] for r in results)
        print(f"\n{'='*50}")
        print(f"Bronze Ingestion Summary")
        print(f"{'='*50}")
        print(f"Files uploaded: {len(results)}")
        print(f"Total size: {total / 1024 / 1024:.2f} MB")
        for r in results:
            print(f"  - {r['file']}: {r['size_bytes']:,} bytes -> {r['s3_key']}")

    bucket = create_bronze_bucket()
    uploads = upload_csv_to_bronze.expand(filename=OLIST_FILES, bucket=[bucket] * len(OLIST_FILES))
    log_ingestion_summary(uploads)


olist_bronze_ingestion()
