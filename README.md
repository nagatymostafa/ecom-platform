# E-Commerce Data Platform

An end-to-end e-commerce data platform built on a 12-container Docker cluster (Hadoop HDFS, YARN, Spark, Hive 4 on Tez, Kafka KRaft, and Apache Airflow). It processes historical order data through a daily Medallion batch pipeline and replays later orders through a near-real-time streaming pipeline.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A["Olist CSVs (99.4k orders / 112.6k items)"]
        B["Frankfurter REST API (BRL to USD/EUR)"]
    end

    subgraph Batch["Batch Pipeline (Dates up to 2018-08-01)"]
        C["HDFS Raw (/data/ecom/raw)"]
        D["Spark Batch on YARN (raw_to_silver.py)"]
        E["HDFS Silver - Parquet + DQ Check"]
        F["Spark Batch on YARN (silver_to_gold.py + Broadcast Join)"]
        G["HDFS Gold - ORC + Hive 4 KPIs"]
    end

    subgraph Streaming["Streaming Pipeline (Dates after 2018-08-01)"]
        H["replay_producer.py (acks=all, key=customer_id)"]
        I["Kafka Topic: ecom.orders (3 Brokers, 3 Partitions, RF 3)"]
        J["Spark Structured Streaming (stream_orders.py)"]
        K["HDFS Stream Parquet + Hive stream_orders"]
        L["Console Sink (5-min Revenue Window)"]
    end

    A --> C
    B --> C
    C --> D --> E --> F --> G
    A --> H --> I --> J
    J --> K
    J --> L
```

**Design note:** Because Spark 3.2.1 does not connect directly to the Hive 4.0.1 metastore, Spark writes Parquet and ORC files directly to HDFS, Hive external tables read those paths, and Airflow registers new partitions automatically with `MSCK REPAIR TABLE`.

## Data Sources & Split

- **Primary dataset:** Brazilian E-Commerce Public Dataset by Olist (99,441 orders, 112,650 order items across relational CSVs).
- **Enrichment API:** Frankfurter API historical exchange rates (`BRL` to `USD` and `EUR`), stored as JSON Lines under `/data/ecom/raw/api/frankfurter/`.
- **Batch vs. Streaming cutoff:** `2018-08-01`. Dates before the cutoff run in the daily batch DAG (e.g., `2018-07-24`); August 2018 orders are replayed into Kafka.

See [docs/data.md](docs/data.md) for the full column mapping, cleaning rules, and source licenses.

## Cluster & Services

The stack runs 12 containers (1 master, 5 workers, HiveServer2, 4 Kafka KRaft nodes, and Airflow 2.10.5). Because the full stack requires ~16 GB RAM, it was deployed on GitHub Codespaces (4 cores, 16 GB RAM) using Docker-in-Docker. See [docs/runbook.md](docs/runbook.md) for memory tuning and operational notes.

| Service | Container(s) | UI / Port |
| :--- | :--- | :--- |
| HDFS NameNode & YARN RM | `master` | `9870` (HDFS), `8088` (YARN), `18080` (Spark History) |
| DataNodes & NodeManagers | `slave1` - `slave5` | 5 active workers |
| HiveServer2 (Hive 4.0.1 / Tez) | `hive-server` | `10000` (Beeline JDBC) |
| Kafka (KRaft mode) | `kafka-controller`, `kafka-broker-1..3` | `9092` (internal), `29092` (host) |
| Apache Airflow 2.10.5 | `airflow` | `8090` |

## Repository Structure

```text
ecom-platform/
├── .devcontainer/        # Codespaces Docker-in-Docker setup & port forwarding
├── airflow/dags/         # ecom_batch_pipeline.py, ecom_streaming_session.py
├── docs/                 # data.md (contract & mapping), runbook.md (ops notes)
├── hive/                 # ddl/, kpis/, analytics/ (5 business questions + EXPLAIN)
├── infra/                # docker-compose, Dockerfiles, Hadoop/YARN configs, workers
├── ingestion/            # download_dataset.py, api_extract.py
├── spark/                # raw_to_silver.py, silver_to_gold.py, dq_check.py, stream_orders.py
└── streaming/            # replay_producer.py
```

## Pipelines

1. **`ecom_batch_pipeline` (`@daily`, `catchup=False`):**
   Runs `check_raw_files` (sensor) and `extract_api` in parallel, transforms `raw_to_silver`, validates row count / nulls / duplicates via `dq_check.py` and `quality_branch`, writes `silver_to_gold` using dynamic partition overwrite and broadcast join, repairs Hive partitions, and rebuilds `kpi_daily_sales`, `kpi_top_products`, and `kpi_customer_geo`.
2. **`ecom_streaming_session` (manual trigger):**
   Ensures topic `ecom.orders` exists, starts `stream_orders.py` on YARN with separate HDFS checkpoints for Parquet and console sinks, replays live orders with configurable `offset` and `limit`, repairs `ecom_gold.stream_orders`, and counts ingested rows in Hive.

## Quick Start

### 1. Start the cluster and verify nodes
```bash
docker compose -f infra/docker-compose.yml up -d
docker ps --format "table {{.Names}}\t{{.Status}}"
docker exec master yarn node -list
```

### 2. Trigger the Batch pipeline (example business date)
```bash
docker exec airflow airflow dags trigger ecom_batch_pipeline --conf '{"biz_date": "2018-07-24"}'
```

### 3. Trigger a Streaming session
```bash
docker exec airflow airflow dags trigger ecom_streaming_session --conf '{"offset": 0, "limit": 30}'
```

### 4. Verify output in Hive
```bash
docker exec master beeline -u "jdbc:hive2://hive-server:10000" -n hive \
  -e "SELECT * FROM ecom_gold.kpi_daily_sales; SELECT COUNT(*) FROM ecom_gold.stream_orders;"
```

### 5. Stop the cluster
```bash
docker compose -f infra/docker-compose.yml down
```

## Execution Screenshots

See the full step-by-step execution showcase in [screenshots/README.md](screenshots/README.md).
