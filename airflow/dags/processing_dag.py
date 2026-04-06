"""
DAG: Olist Processing Pipeline
Triggers Spark jobs to process Bronze → Silver → Gold layers.
"""
from __future__ import annotations

from datetime import timedelta

from airflow.decorators import dag, task
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.utils.dates import days_ago

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
    "email_on_failure": False,
}

SPARK_CONN_ID = "spark_default"
SPARK_JOBS_PATH = "/opt/spark/jobs"


@dag(
    dag_id="olist_processing_pipeline",
    default_args=DEFAULT_ARGS,
    description="Processes Olist data Bronze → Silver → Gold using Spark",
    schedule_interval="@daily",
    start_date=days_ago(1),
    catchup=False,
    tags=["olist", "spark", "silver", "gold"],
)
def olist_processing_pipeline():

    bronze_to_silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        application=f"{SPARK_JOBS_PATH}/bronze_to_silver.py",
        conn_id=SPARK_CONN_ID,
        packages="io.delta:delta-core_2.12:2.4.0,org.apache.hadoop:hadoop-aws:3.3.4",
        conf={
            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
            "spark.hadoop.fs.s3a.access.key": "minio",
            "spark.hadoop.fs.s3a.secret.key": "minio123",
            "spark.hadoop.fs.s3a.path.style.access": "true",
        },
    )

    silver_to_gold = SparkSubmitOperator(
        task_id="silver_to_gold",
        application=f"{SPARK_JOBS_PATH}/silver_to_gold.py",
        conn_id=SPARK_CONN_ID,
        packages="io.delta:delta-core_2.12:2.4.0,org.apache.hadoop:hadoop-aws:3.3.4",
        conf={
            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
            "spark.hadoop.fs.s3a.access.key": "minio",
            "spark.hadoop.fs.s3a.secret.key": "minio123",
            "spark.hadoop.fs.s3a.path.style.access": "true",
        },
    )

    @task()
    def notify_completion() -> None:
        print("Pipeline completed: Bronze → Silver → Gold")

    bronze_to_silver >> silver_to_gold >> notify_completion()


olist_processing_pipeline()
