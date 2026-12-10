import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092")
    parser.add_argument("--topic", default="ecom.orders")
    parser.add_argument("--hdfs-base", default="/data/ecom")
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("ecom_stream_orders")
        .config("spark.sql.parquet.outputTimestampType", "INT96")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    order_schema = StructType([
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("order_ts", StringType(), True),
        StructField("order_status", StringType(), True),
        StructField("line_amount", DoubleType(), True),
    ])

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw_stream
        .select(F.from_json(F.col("value").cast("string"), order_schema).alias("data"))
        .select("data.*")
        .filter(
            F.col("order_id").isNotNull()
            & F.col("customer_id").isNotNull()
            & F.col("product_id").isNotNull()
            & (F.col("line_amount") > 0)
        )
        .withColumn("order_ts", F.to_timestamp("order_ts", "yyyy-MM-dd HH:mm:ss"))
        .filter(F.col("order_ts").isNotNull())
        .withColumn("event_date", F.date_format("order_ts", "yyyy-MM-dd"))
    )

    # Sink 1: HDFS Parquet partitioned by event_date (KFK-4)
    parquet_query = (
        parsed.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", f"{args.hdfs_base}/stream/orders")
        .option("checkpointLocation", f"{args.hdfs_base}/checkpoints/orders_parquet")
        .partitionBy("event_date")
        .trigger(processingTime="15 seconds")
        .start()
    )

    # Sink 2: Console 5-minute tumbling revenue window
    revenue_5min = (
        parsed
        .withWatermark("order_ts", "10 minutes")
        .groupBy(F.window("order_ts", "5 minutes"))
        .agg(
            F.count("order_id").alias("order_lines_cnt"),
            F.round(F.sum("line_amount"), 2).alias("revenue_5min_brl"),
        )
    )

    console_query = (
        revenue_5min.writeStream
        .format("console")
        .outputMode("update")
        .option("truncate", "false")
        .option("checkpointLocation", f"{args.hdfs_base}/checkpoints/orders_console")
        .trigger(processingTime="15 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()
