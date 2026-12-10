CREATE DATABASE IF NOT EXISTS ecom_silver;
CREATE DATABASE IF NOT EXISTS ecom_gold;

CREATE EXTERNAL TABLE IF NOT EXISTS ecom_silver.orders (
    order_id STRING,
    customer_id STRING,
    order_ts TIMESTAMP,
    order_status STRING
)
PARTITIONED BY (order_date STRING)
STORED AS PARQUET
LOCATION '/data/ecom/silver/orders';

CREATE EXTERNAL TABLE IF NOT EXISTS ecom_gold.dim_customer_stg (
    customer_id STRING,
    country STRING,
    city STRING,
    state STRING
)
STORED AS ORC
LOCATION '/data/ecom/gold/dim_customer_stg';

CREATE TABLE IF NOT EXISTS ecom_gold.dim_customer (
    customer_id STRING,
    country STRING,
    city STRING,
    state STRING
)
CLUSTERED BY (customer_id) INTO 4 BUCKETS
STORED AS ORC
LOCATION '/data/ecom/gold/dim_customer';

CREATE EXTERNAL TABLE IF NOT EXISTS ecom_gold.dim_product (
    product_id STRING,
    product_name STRING,
    category STRING,
    base_currency STRING,
    ref_brl_to_usd DOUBLE
)
STORED AS ORC
LOCATION '/data/ecom/gold/dim_product';

CREATE EXTERNAL TABLE IF NOT EXISTS ecom_gold.fact_sales (
    order_id STRING,
    order_item_id INT,
    customer_id STRING,
    product_id STRING,
    order_ts TIMESTAMP,
    order_status STRING,
    quantity INT,
    unit_price DOUBLE,
    line_amount DOUBLE,
    line_amount_usd DOUBLE
)
PARTITIONED BY (order_date STRING)
STORED AS ORC
LOCATION '/data/ecom/gold/fact_sales';

CREATE EXTERNAL TABLE IF NOT EXISTS ecom_gold.stream_orders (
    order_id STRING,
    customer_id STRING,
    product_id STRING,
    order_ts TIMESTAMP,
    order_status STRING,
    line_amount DOUBLE
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '/data/ecom/stream/orders';

CREATE TABLE IF NOT EXISTS ecom_gold.kpi_daily_sales (
    order_date STRING,
    total_orders BIGINT,
    total_revenue_brl DOUBLE,
    total_revenue_usd DOUBLE,
    avg_order_value_brl DOUBLE
)
STORED AS ORC;

CREATE TABLE IF NOT EXISTS ecom_gold.kpi_top_products (
    category STRING,
    product_id STRING,
    product_name STRING,
    total_revenue_brl DOUBLE,
    category_rank INT
)
STORED AS ORC;

CREATE TABLE IF NOT EXISTS ecom_gold.kpi_customer_geo (
    state STRING,
    city STRING,
    unique_customers BIGINT,
    total_orders BIGINT,
    total_revenue_brl DOUBLE
)
STORED AS ORC;
