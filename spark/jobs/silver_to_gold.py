"""
Spark Job: Silver → Gold
Reads Silver Delta tables, creates aggregated business views for the Gold layer.
"""
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

SILVER_PATH = "s3a://silver/olist"
GOLD_PATH = "s3a://gold/olist"


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("OlistSilverToGold")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .getOrCreate()
    )


def build_fct_orders(spark: SparkSession) -> None:
    """Fact table: one row per order with enriched metrics."""
    orders = spark.read.format("delta").load(f"{SILVER_PATH}/orders")
    order_items = spark.read.format("delta").load(f"{SILVER_PATH}/order_items")
    customers = spark.read.format("delta").load(f"{SILVER_PATH}/customers")

    items_agg = order_items.groupBy("order_id").agg(
        F.count("order_item_id").alias("item_count"),
        F.sum("price").alias("total_price"),
        F.sum("freight_value").alias("total_freight"),
        F.sum("total_item_value").alias("order_total_value"),
    )

    fct = (
        orders.join(items_agg, "order_id", "left")
        .join(customers.select("customer_id", "customer_unique_id", "customer_state"), "customer_id", "left")
        .withColumn(
            "delivery_days",
            F.when(
                F.col("order_delivered_customer_date").isNotNull(),
                F.datediff(
                    F.col("order_delivered_customer_date"),
                    F.col("order_purchase_timestamp"),
                ),
            ),
        )
        .withColumn(
            "is_late_delivery",
            F.when(
                F.col("order_delivered_customer_date") > F.col("order_estimated_delivery_date"),
                True,
            ).otherwise(False),
        )
        .withColumn("purchase_year", F.year("order_purchase_timestamp"))
        .withColumn("purchase_month", F.month("order_purchase_timestamp"))
        .select(
            "order_id", "customer_id", "customer_unique_id", "customer_state",
            "order_status", "order_purchase_timestamp", "order_delivered_customer_date",
            "order_estimated_delivery_date", "item_count", "total_price",
            "total_freight", "order_total_value", "delivery_days",
            "is_late_delivery", "purchase_year", "purchase_month",
        )
    )

    fct.write.format("delta").mode("overwrite").partitionBy("purchase_year", "purchase_month").save(
        f"{GOLD_PATH}/fct_orders"
    )
    print(f"fct_orders: {fct.count()} rows")


def build_agg_revenue_by_state(spark: SparkSession) -> None:
    """Aggregate: monthly revenue breakdown by state."""
    fct = spark.read.format("delta").load(f"{GOLD_PATH}/fct_orders")

    agg = (
        fct.filter(F.col("order_status") == "delivered")
        .groupBy("customer_state", "purchase_year", "purchase_month")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum("order_total_value").alias("total_revenue"),
            F.avg("order_total_value").alias("avg_order_value"),
            F.avg("delivery_days").alias("avg_delivery_days"),
            F.sum(F.col("is_late_delivery").cast("int")).alias("late_deliveries"),
        )
        .withColumn(
            "late_delivery_rate",
            F.round(F.col("late_deliveries") / F.col("total_orders") * 100, 2),
        )
        .orderBy("purchase_year", "purchase_month", F.desc("total_revenue"))
    )

    agg.write.format("delta").mode("overwrite").save(f"{GOLD_PATH}/agg_revenue_by_state")
    print(f"agg_revenue_by_state: {agg.count()} rows")


def build_agg_seller_performance(spark: SparkSession) -> None:
    """Aggregate: seller performance metrics."""
    order_items = spark.read.format("delta").load(f"{SILVER_PATH}/order_items")
    orders = spark.read.format("delta").load(f"{SILVER_PATH}/orders")

    agg = (
        order_items.join(orders.select("order_id", "order_status"), "order_id")
        .groupBy("seller_id")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.countDistinct("product_id").alias("unique_products"),
            F.sum("price").alias("total_revenue"),
            F.avg("price").alias("avg_item_price"),
            F.sum(F.when(F.col("order_status") == "canceled", 1).otherwise(0)).alias("canceled_orders"),
        )
        .withColumn(
            "cancellation_rate",
            F.round(F.col("canceled_orders") / F.col("total_orders") * 100, 2),
        )
        .orderBy(F.desc("total_revenue"))
    )

    agg.write.format("delta").mode("overwrite").save(f"{GOLD_PATH}/agg_seller_performance")
    print(f"agg_seller_performance: {agg.count()} rows")


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    build_fct_orders(spark)
    build_agg_revenue_by_state(spark)
    build_agg_seller_performance(spark)

    spark.stop()
    print("Silver → Gold job completed.")


if __name__ == "__main__":
    main()
