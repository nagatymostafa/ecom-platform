import argparse
import json
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--hdfs-base", default="/data/ecom")
    args = parser.parse_args()

    spark = SparkSession.builder.appName(f"ecom_dq_check_{args.date}").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    df = spark.read.parquet(f"{args.hdfs_base}/silver/order_lines/order_date={args.date}")
    total_cnt = df.count()
    null_cnt = df.filter(F.col("order_id").isNull() | F.col("product_id").isNull()).count()
    distinct_cnt = df.select("order_id", "order_item_id").distinct().count()
    dup_cnt = total_cnt - distinct_cnt

    print(json.dumps({
        "date": args.date,
        "row_count": total_cnt,
        "null_keys": null_cnt,
        "dup_lines": dup_cnt,
    }))
    spark.stop()

if __name__ == "__main__":
    main()
