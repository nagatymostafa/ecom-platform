# E-Commerce Data Platform — Execution Showcase

Visual verification of the end-to-end 12-container data platform (HDFS, YARN, Spark 3.2.1, Hive 4 on Tez, Kafka KRaft, and Airflow 2.10.5) using the Brazilian E-Commerce (Olist) dataset enriched with Frankfurter exchange rates.

---

## 1. Cluster & Environment

### 1.1 Running Containers & JVM Services (`docker ps` + `jps`)
![Docker Containers and JPS](01_docker_ps_jps.png)
*All 12 containers running (`master`, `slave1`–`slave5`, `hive-server`, 4 Kafka KRaft nodes, `airflow`) with active Hadoop/Spark daemons.*

### 1.2 HDFS NameNode UI (5 Live DataNodes)
![HDFS NameNode UI](02_hdfs_namenode_ui.png)
*HDFS Web UI (port `9870`) confirming 5 active DataNodes (`slave1` through `slave5`) in service.*

### 1.3 YARN ResourceManager UI (5 Active NodeManagers)
![YARN ResourceManager UI](03_yarn_nodes_ui.png)
*YARN Web UI (port `8088`) confirming all 5 NodeManagers registered with state `RUNNING`.*

---

## 2. Data Ingestion (HDFS, REST API & Hive Raw Layer)

### 2.1 HDFS Medallion Directory Layout
![HDFS Layout](04_hdfs_layout.png)
*`/data/ecom` hierarchy containing `raw`, `silver`, `gold`, `stream`, and `checkpoints` directories.*

### 2.2 Frankfurter API Enrichment & `ecom_raw` Table Counts
![API and Raw Hive](05_api_and_raw_hive.png)
*Stored `rates.jsonl` exchange-rate payloads (`BRL` to `USD`/`EUR`) alongside verified row counts in `ecom_raw` (`orders`: 99,441, `order_items`: 112,650).*

---

## 3. Spark Batch Processing (YARN)

### 3.1 Spark History Server — Completed Applications
![Spark History Server](06_spark_history_apps.png)
*Spark History Server (port `18080`) logging completed YARN jobs (`raw_to_silver`, `silver_to_gold`, and `dq_check`).*

### 3.2 Broadcast Join Execution Plan (`BroadcastHashJoin`)
![Spark Broadcast Join](07_spark_broadcast_join.png)
*Spark SQL physical plan inside `silver_to_gold` verifying `BroadcastExchange` / `BroadcastHashJoin` for currency rate enrichment.*

### 3.3 Silver Parquet & Gold ORC Output Files
![Silver and Gold Files](08_silver_gold_files.png)
*Partitioned Silver Parquet and Gold ORC outputs controlled with `coalesce(2)`, plus 4-bucket layout for `dim_customer`.*

---

## 4. Hive Data Warehouse, KPIs & Analytics

### 4.1 Hive Databases, Gold Tables & Partitions
![Hive Databases and Tables](09_hive_databases_tables.png)
*`ecom_raw`, `ecom_silver`, and `ecom_gold` databases, Star Schema + KPI tables, and registered `fact_sales` partitions.*

### 4.2 Gold KPI Tables Output
![Hive KPIs Output](10_hive_kpis_output.png)
*Query results from `kpi_daily_sales`, `kpi_top_products`, and `kpi_customer_geo` running on Hive 4 (Tez).*

### 4.3 Analytical Window Functions & Partition Pruning (`EXPLAIN`)
![Hive Window Functions and Partition Pruning](11_hive_explain_pruning.png)
*Daily revenue growth and cumulative running total (`CTE`, `LAG`, `SUM OVER`), followed by `EXPLAIN` proving single-partition pruning on `order_date = '2018-07-24'`.*

---

## 5. Real-Time Streaming (Kafka KRaft & Spark Structured Streaming)

### 5.1 Kafka Topic Configuration (`ecom.orders`)
![Kafka Topic Describe](12_kafka_topic_describe.png)
*`ecom.orders` configured with 3 partitions, replication factor 3, and healthy ISR across all brokers.*

### 5.2 Replay Producer & 5-Minute Tumbling Revenue Window
![Streaming Producer and Window](13_streaming_producer_and_window.png)
*Post-cutoff (`2018-08-01`) live order replay deliveries alongside Spark 5-minute tumbling revenue aggregations.*

### 5.3 Hive `stream_orders` & HDFS Checkpoints
![Streaming Hive and Checkpoints](14_streaming_hive_and_checkpoint.png)
*Live streamed records queryable via `ecom_gold.stream_orders` with dedicated Parquet and Console checkpoint directories for fault-tolerant recovery.*

---

## 6. Airflow Orchestration & Data Quality

### 6.1 Batch Pipeline DAG (`ecom_batch_pipeline`)
![Airflow Batch DAG](15_airflow_batch_dag.png)
*End-to-end daily batch DAG completing with data quality branching (`quality_check` passed, `quality_failed` skipped).*

### 6.2 Streaming Session DAG (`ecom_streaming_session`)
![Airflow Streaming DAG](16_airflow_streaming_dag.png)
*Manual streaming orchestration DAG completing all 6 tasks from topic setup through Hive verification.*
