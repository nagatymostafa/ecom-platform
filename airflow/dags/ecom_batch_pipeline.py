import base64
import json
from datetime import datetime, timedelta
from airflow import DAG
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.providers.ssh.operators.ssh import SSHOperator
from airflow.sensors.python import PythonSensor

HDFS_BASE = Variable.get("ecom_hdfs_base", default_var="/data/ecom")
SPARK_EXEC_MEM = Variable.get("ecom_spark_exec_mem", default_var="1g")
BIZ_DATE_MACRO = "{{ dag_run.conf.get('biz_date', ds) }}"

ENV_PREFIX = (
    "export HADOOP_USER_NAME=hdfs "
    "JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64 "
    "HADOOP_HOME=/opt/hadoop "
    "HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop "
    "SPARK_HOME=/opt/spark "
    "PATH=/usr/lib/jvm/java-8-openjdk-amd64/bin:/opt/hadoop/bin:/opt/hadoop/sbin:/opt/spark/bin:/opt/spark/sbin:$PATH && "
)

default_args = {
    "owner": "data_engineer",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

def check_hdfs_raw_files():
    hook = SSHHook(ssh_conn_id="ssh_master")
    cmd = (
        ENV_PREFIX
        + f"hdfs dfs -test -e {HDFS_BASE}/raw/files/orders/olist_orders_dataset.csv && "
        + f"hdfs dfs -test -e {HDFS_BASE}/raw/files/order_items/olist_order_items_dataset.csv && "
        + f"hdfs dfs -test -e {HDFS_BASE}/raw/files/customers/olist_customers_dataset.csv && "
        + f"hdfs dfs -test -e {HDFS_BASE}/raw/files/products/olist_products_dataset.csv"
    )
    with hook.get_conn() as ssh_client:
        _, stdout, _ = ssh_client.exec_command(cmd)
        return stdout.channel.recv_exit_status() == 0

def decode_ssh_xcom(raw_val):
    if not raw_val:
        return ""
    try:
        return base64.b64decode(raw_val).decode("utf-8").strip()
    except Exception:
        return str(raw_val).strip()

def evaluate_quality(**context):
    ti = context["ti"]
    raw_out = ti.xcom_pull(task_ids="quality_check")
    decoded = decode_ssh_xcom(raw_out)
    print(f"Decoded DQ payload: {decoded}")
    lines = [ln.strip() for ln in decoded.splitlines() if ln.strip().startswith("{")]
    if not lines:
        return "quality_failed"
    metrics = json.loads(lines[-1])
    if (
        metrics.get("row_count", 0) > 0
        and metrics.get("null_keys", 1) == 0
        and metrics.get("dup_lines", 1) == 0
    ):
        return "silver_to_gold"
    return "quality_failed"

with DAG(
    dag_id="ecom_batch_pipeline",
    default_args=default_args,
    start_date=datetime(2018, 7, 1),
    schedule="@daily",
    catchup=False,
    tags=["ecom", "batch"],
) as dag:

    start = EmptyOperator(task_id="start")

    check_raw_files = PythonSensor(
        task_id="check_raw_files",
        python_callable=check_hdfs_raw_files,
        poke_interval=15,
        timeout=120,
        mode="poke",
    )

    extract_api = SSHOperator(
        task_id="extract_api",
        ssh_conn_id="ssh_master",
        cmd_timeout=120,
        command=(
            ENV_PREFIX
            + f"python3 /opt/ecom-platform/ingestion/api_extract.py "
            + f"--date {BIZ_DATE_MACRO} --hdfs-base {HDFS_BASE}"
        ),
    )

    raw_to_silver = SSHOperator(
        task_id="raw_to_silver",
        ssh_conn_id="ssh_master",
        cmd_timeout=900,
        execution_timeout=timedelta(minutes=15),
        command=(
            ENV_PREFIX
            + f"spark-submit --master yarn --deploy-mode client "
            + f"--driver-memory 512m --executor-memory {SPARK_EXEC_MEM} "
            + f"--executor-cores 1 --num-executors 2 "
            + f"--conf spark.executor.memoryOverhead=256m "
            + f"--conf spark.yarn.am.memory=512m --conf spark.yarn.am.memoryOverhead=256m "
            + f"/opt/ecom-platform/spark/raw_to_silver.py "
            + f"--date {BIZ_DATE_MACRO} --hdfs-base {HDFS_BASE}"
        ),
    )

    quality_check = SSHOperator(
        task_id="quality_check",
        ssh_conn_id="ssh_master",
        cmd_timeout=600,
        do_xcom_push=True,
        command=(
            ENV_PREFIX
            + f"spark-submit --master yarn --deploy-mode client "
            + f"--driver-memory 512m --executor-memory {SPARK_EXEC_MEM} "
            + f"--executor-cores 1 --num-executors 1 "
            + f"--conf spark.executor.memoryOverhead=256m "
            + f"--conf spark.yarn.am.memory=512m --conf spark.yarn.am.memoryOverhead=256m "
            + f"/opt/ecom-platform/spark/dq_check.py "
            + f"--date {BIZ_DATE_MACRO} --hdfs-base {HDFS_BASE}"
        ),
    )

    quality_branch = BranchPythonOperator(
        task_id="quality_branch",
        python_callable=evaluate_quality,
    )

    quality_failed = SSHOperator(
        task_id="quality_failed",
        ssh_conn_id="ssh_master",
        cmd_timeout=60,
        command=f"echo 'DATA QUALITY FAILED for date {BIZ_DATE_MACRO}' >&2 && exit 1",
    )

    silver_to_gold = SSHOperator(
        task_id="silver_to_gold",
        ssh_conn_id="ssh_master",
        cmd_timeout=900,
        execution_timeout=timedelta(minutes=15),
        command=(
            ENV_PREFIX
            + f"spark-submit --master yarn --deploy-mode client "
            + f"--driver-memory 512m --executor-memory {SPARK_EXEC_MEM} "
            + f"--executor-cores 1 --num-executors 2 "
            + f"--conf spark.executor.memoryOverhead=256m "
            + f"--conf spark.yarn.am.memory=512m --conf spark.yarn.am.memoryOverhead=256m "
            + f"/opt/ecom-platform/spark/silver_to_gold.py "
            + f"--date {BIZ_DATE_MACRO} --hdfs-base {HDFS_BASE}"
        ),
    )

    repair_hive_partitions = SSHOperator(
        task_id="repair_hive_partitions",
        ssh_conn_id="ssh_master",
        cmd_timeout=300,
        command=(
            ENV_PREFIX
            + "beeline -u 'jdbc:hive2://hive-server:10000' -n hive -e "
            + "'MSCK REPAIR TABLE ecom_silver.orders; MSCK REPAIR TABLE ecom_gold.fact_sales;'"
        ),
    )

    build_kpis = SSHOperator(
        task_id="build_kpis",
        ssh_conn_id="ssh_master",
        cmd_timeout=600,
        command=(
            ENV_PREFIX
            + "beeline -u 'jdbc:hive2://hive-server:10000' -n hive -f /opt/ecom-platform/hive/kpis/build_kpis.sql"
        ),
    )

    end = EmptyOperator(
        task_id="end",
        trigger_rule="none_failed_min_one_success",
    )

    start >> [check_raw_files, extract_api] >> raw_to_silver >> quality_check >> quality_branch
    quality_branch >> silver_to_gold >> repair_hive_partitions >> build_kpis >> end
    quality_branch >> quality_failed >> end
