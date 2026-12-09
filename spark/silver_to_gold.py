import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

def build_spark(app_name):
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="Business date YYYY-MM-DD")
    parser.add_argument("--hdfs-base", default="/data/ecom")
    args = parser.parse_args()

    biz_date = args.date
    base = args.hdfs_base
    spark = build_spark(f"ecom_silver_to_gold_{biz_date}")

    api_schema = StructType([
        StructField("ingest_date", StringType(), True),
        StructField("rate_date", StringType(), True),
        StructField("base_currency", StringType(), True),
        StructField("brl_to_usd", DoubleType(), True),
        StructField("brl_to_eur", DoubleType(), True),
    ])

    api_rates = spark.read.schema(api_schema).json(
        f"{base}/raw/api/frankfurter/ingest_date={biz_date}/"
    )

    silver_orders = spark.read.parquet(f"{base}/silver/orders").filter(F.col("order_date") == biz_date)
    silver_lines = spark.read.parquet(f"{base}/silver/order_lines").filter(F.col("order_date") == biz_date)
    all_silver_customers = spark.read.parquet(f"{base}/silver/customers")
    all_silver_products = spark.read.parquet(f"{base}/silver/products")

    # 1. dim_customer_stg (Hive builds bucketed dim_customer from this staging table)
    dim_customer_stg = (
        all_silver_customers
        .select("customer_id", "country", "city", "state")
        .dropDuplicates(["customer_id"])
    )

    # 2. dim_product enriched with Frankfurter API via BroadcastHashJoin (SPK-4)
    rates_for_prod = api_rates.select(
        F.col("base_currency"),
        F.col("brl_to_usd").alias("ref_brl_to_usd"),
    ).dropDuplicates(["base_currency"])

    dim_product = (
        all_silver_products
        .select("product_id", "product_name", "category")
        .dropDuplicates(["product_id"])
        .withColumn("base_currency", F.lit("BRL"))
        .join(F.broadcast(rates_for_prod), on="base_currency", how="left")
        .select("product_id", "product_name", "category", "base_currency", "ref_brl_to_usd")
    )

    # 3. fact_sales enriched with daily exchange rate via BroadcastHashJoin (SPK-4)
    rates_for_fact = api_rates.select(
        F.col("ingest_date").alias("rate_order_date"),
        F.col("brl_to_usd"),
    ).dropDuplicates(["rate_order_date"])

    fact_sales = (
        silver_lines.alias("l")
        .join(
            silver_orders.select("order_id", "customer_id", "order_ts", "order_status").alias("o"),
            on="order_id",
            how="inner",
        )
        .join(
            F.broadcast(rates_for_fact),
            F.col("l.order_date") == F.col("rate_order_date"),
            how="left",
        )
        .withColumn("line_amount_usd", F.round(F.col("l.line_amount") * F.col("brl_to_usd"), 2))
        .select(
            F.col("l.order_id"),
            F.col("l.order_item_id"),
            F.col("o.customer_id"),
            F.col("l.product_id"),
            F.col("o.order_ts"),
            F.col("o.order_status"),
            F.col("l.quantity"),
            F.col("l.unit_price"),
            F.col("l.line_amount"),
            F.col("line_amount_usd"),
            F.col("l.order_date"),
        )
        .cache()
    )

    print("=== Physical Plan for fact_sales (SPK-4 BroadcastHashJoin Proof) ===")
    fact_sales.explain(True)

    dim_customer_stg.coalesce(2).write.mode("overwrite").orc(f"{base}/gold/dim_customer_stg")
    dim_product.coalesce(2).write.mode("overwrite").orc(f"{base}/gold/dim_product")
    (
        fact_sales.coalesce(2)
        .write.mode("overwrite")
        .partitionBy("order_date")
        .orc(f"{base}/gold/fact_sales")
    )

    print(
        f"Gold written for {biz_date} | dim_customer_stg={dim_customer_stg.count()}, "
        f"dim_product={dim_product.count()}, fact_sales={fact_sales.count()}"
    )
    spark.stop()

if __name__ == "__main__":
    main()
