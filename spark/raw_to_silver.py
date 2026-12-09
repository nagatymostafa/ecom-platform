import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

def build_spark(app_name):
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.parquet.outputTimestampType", "INT96")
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
    spark = build_spark(f"ecom_raw_to_silver_{biz_date}")

    customers_schema = StructType([
        StructField("customer_id", StringType(), True),
        StructField("customer_unique_id", StringType(), True),
        StructField("customer_zip_code_prefix", StringType(), True),
        StructField("customer_city", StringType(), True),
        StructField("customer_state", StringType(), True),
    ])

    products_schema = StructType([
        StructField("product_id", StringType(), True),
        StructField("product_category_name", StringType(), True),
        StructField("product_name_lenght", IntegerType(), True),
        StructField("product_description_lenght", IntegerType(), True),
        StructField("product_photos_qty", IntegerType(), True),
        StructField("product_weight_g", DoubleType(), True),
        StructField("product_length_cm", DoubleType(), True),
        StructField("product_height_cm", DoubleType(), True),
        StructField("product_width_cm", DoubleType(), True),
    ])

    cat_trans_schema = StructType([
        StructField("product_category_name", StringType(), True),
        StructField("product_category_name_english", StringType(), True),
    ])

    orders_schema = StructType([
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("order_status", StringType(), True),
        StructField("order_purchase_timestamp", StringType(), True),
        StructField("order_approved_at", StringType(), True),
        StructField("order_delivered_carrier_date", StringType(), True),
        StructField("order_delivered_customer_date", StringType(), True),
        StructField("order_estimated_delivery_date", StringType(), True),
    ])

    items_schema = StructType([
        StructField("order_id", StringType(), True),
        StructField("order_item_id", IntegerType(), True),
        StructField("product_id", StringType(), True),
        StructField("seller_id", StringType(), True),
        StructField("shipping_limit_date", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("freight_value", DoubleType(), True),
    ])

    raw_orders = spark.read.option("header", "true").schema(orders_schema).csv(f"{base}/raw/files/orders/")
    raw_items = spark.read.option("header", "true").schema(items_schema).csv(f"{base}/raw/files/order_items/")
    raw_customers = spark.read.option("header", "true").schema(customers_schema).csv(f"{base}/raw/files/customers/")
    raw_products = spark.read.option("header", "true").schema(products_schema).csv(f"{base}/raw/files/products/")
    raw_cat = spark.read.option("header", "true").schema(cat_trans_schema).csv(f"{base}/raw/files/category_translation/")

    silver_orders = (
        raw_orders
        .withColumn("order_ts", F.to_timestamp("order_purchase_timestamp", "yyyy-MM-dd HH:mm:ss"))
        .withColumn("order_date", F.date_format("order_ts", "yyyy-MM-dd"))
        .filter(F.col("order_date") == biz_date)
        .filter(F.col("order_id").isNotNull() & F.col("customer_id").isNotNull())
        .filter(F.col("order_status") != "unavailable")
        .dropDuplicates(["order_id"])
        .select("order_id", "customer_id", "order_ts", "order_status", "order_date")
        .cache()
    )

    silver_order_lines = (
        raw_items
        .filter(F.col("order_id").isNotNull() & F.col("product_id").isNotNull())
        .filter((F.col("price").isNotNull()) & (F.col("price") > 0))
        .dropDuplicates(["order_id", "order_item_id"])
        .join(silver_orders.select("order_id", "order_date"), on="order_id", how="inner")
        .withColumn("quantity", F.lit(1))
        .withColumn("unit_price", F.col("price").cast("double"))
        .withColumn("line_amount", (F.col("quantity") * F.col("unit_price")).cast("double"))
        .select("order_id", "order_item_id", "product_id", "quantity", "unit_price", "line_amount", "order_date")
        .cache()
    )

    silver_customers = (
        raw_customers
        .filter(F.col("customer_id").isNotNull())
        .dropDuplicates(["customer_id"])
        .join(silver_orders.select("customer_id", "order_date").dropDuplicates(["customer_id"]), on="customer_id", how="inner")
        .withColumn("country", F.lit("Brazil"))
        .withColumn("city", F.coalesce(F.initcap(F.trim("customer_city")), F.lit("Unknown")))
        .withColumn("state", F.coalesce(F.upper(F.trim("customer_state")), F.lit("NA")))
        .select("customer_id", "country", "city", "state", "order_date")
        .cache()
    )

    silver_products = (
        raw_products
        .filter(F.col("product_id").isNotNull())
        .dropDuplicates(["product_id"])
        .join(F.broadcast(raw_cat), on="product_category_name", how="left")
        .withColumn(
            "category",
            F.coalesce(F.col("product_category_name_english"), F.col("product_category_name"), F.lit("unknown"))
        )
        .withColumn("product_name", F.concat(F.col("category"), F.lit("_"), F.substring("product_id", 1, 8)))
        .join(silver_order_lines.select("product_id", "order_date").dropDuplicates(["product_id"]), on="product_id", how="inner")
        .select("product_id", "product_name", "category", "order_date")
        .cache()
    )

    for name, df in [
        ("orders", silver_orders),
        ("order_lines", silver_order_lines),
        ("customers", silver_customers),
        ("products", silver_products),
    ]:
        cnt = df.count()
        (
            df.coalesce(2)
            .write.mode("overwrite")
            .partitionBy("order_date")
            .parquet(f"{base}/silver/{name}")
        )
        print(f"Wrote silver/{name} for {biz_date}: {cnt} rows")

    spark.stop()

if __name__ == "__main__":
    main()
