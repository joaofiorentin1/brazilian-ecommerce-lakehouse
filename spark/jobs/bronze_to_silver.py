"""
Spark Job: Bronze → Silver
Reads raw CSVs from MinIO Bronze, cleans and validates, writes to Silver as Delta.
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

MINIO_ENDPOINT = "http://minio:9000"
BRONZE_PATH = "s3a://bronze/olist"
SILVER_PATH = "s3a://silver/olist"


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("OlistBronzeToSilver")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .getOrCreate()
    )


ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("order_status", StringType(), True),
    StructField("order_purchase_timestamp", StringType(), True),
    StructField("order_approved_at", StringType(), True),
    StructField("order_delivered_carrier_date", StringType(), True),
    StructField("order_delivered_customer_date", StringType(), True),
    StructField("order_estimated_delivery_date", StringType(), True),
])

CUSTOMERS_SCHEMA = StructType([
    StructField("customer_id", StringType(), False),
    StructField("customer_unique_id", StringType(), False),
    StructField("customer_zip_code_prefix", StringType(), True),
    StructField("customer_city", StringType(), True),
    StructField("customer_state", StringType(), True),
])

ORDER_ITEMS_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("order_item_id", IntegerType(), False),
    StructField("product_id", StringType(), False),
    StructField("seller_id", StringType(), False),
    StructField("shipping_limit_date", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("freight_value", DoubleType(), True),
])


def process_orders(spark: SparkSession, input_path: str, output_path: str) -> None:
    df = (
        spark.read.schema(ORDERS_SCHEMA)
        .option("header", "true")
        .csv(input_path)
    )

    df_clean = (
        df.dropDuplicates(["order_id"])
        .filter(F.col("order_id").isNotNull())
        .filter(F.col("customer_id").isNotNull())
        .withColumn(
            "order_purchase_timestamp",
            F.to_timestamp("order_purchase_timestamp", "yyyy-MM-dd HH:mm:ss"),
        )
        .withColumn(
            "order_approved_at",
            F.to_timestamp("order_approved_at", "yyyy-MM-dd HH:mm:ss"),
        )
        .withColumn(
            "order_delivered_customer_date",
            F.to_timestamp("order_delivered_customer_date", "yyyy-MM-dd HH:mm:ss"),
        )
        .withColumn(
            "order_estimated_delivery_date",
            F.to_timestamp("order_estimated_delivery_date", "yyyy-MM-dd HH:mm:ss"),
        )
        .withColumn(
            "order_status",
            F.when(
                F.col("order_status").isin(
                    ["delivered", "shipped", "processing", "canceled", "invoiced",
                     "unavailable", "approved", "created"]
                ),
                F.col("order_status"),
            ).otherwise("unknown"),
        )
        .withColumn("_ingested_at", F.current_timestamp())
    )

    df_clean.write.format("delta").mode("overwrite").save(output_path)
    print(f"Orders: {df_clean.count()} rows written to {output_path}")


def process_customers(spark: SparkSession, input_path: str, output_path: str) -> None:
    df = (
        spark.read.schema(CUSTOMERS_SCHEMA)
        .option("header", "true")
        .csv(input_path)
    )

    df_clean = (
        df.dropDuplicates(["customer_id"])
        .filter(F.col("customer_id").isNotNull())
        .withColumn("customer_state", F.upper(F.trim(F.col("customer_state"))))
        .withColumn("customer_city", F.initcap(F.trim(F.col("customer_city"))))
        .withColumn("_ingested_at", F.current_timestamp())
    )

    df_clean.write.format("delta").mode("overwrite").save(output_path)
    print(f"Customers: {df_clean.count()} rows written to {output_path}")


def process_order_items(spark: SparkSession, input_path: str, output_path: str) -> None:
    df = (
        spark.read.schema(ORDER_ITEMS_SCHEMA)
        .option("header", "true")
        .csv(input_path)
    )

    df_clean = (
        df.filter(F.col("order_id").isNotNull())
        .filter(F.col("price") > 0)
        .filter(F.col("freight_value") >= 0)
        .withColumn("total_item_value", F.round(F.col("price") + F.col("freight_value"), 2))
        .withColumn("_ingested_at", F.current_timestamp())
    )

    df_clean.write.format("delta").mode("overwrite").save(output_path)
    print(f"Order Items: {df_clean.count()} rows written to {output_path}")


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    process_orders(
        spark,
        f"{BRONZE_PATH}/*/olist_orders_dataset.csv",
        f"{SILVER_PATH}/orders",
    )
    process_customers(
        spark,
        f"{BRONZE_PATH}/*/olist_customers_dataset.csv",
        f"{SILVER_PATH}/customers",
    )
    process_order_items(
        spark,
        f"{BRONZE_PATH}/*/olist_order_items_dataset.csv",
        f"{SILVER_PATH}/order_items",
    )

    spark.stop()
    print("Bronze → Silver job completed.")


if __name__ == "__main__":
    main()
