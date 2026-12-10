from datetime import datetime, timedelta
from airflow import DAG
from airflow.models import Variable
from airflow.providers.ssh.operators.ssh import SSHOperator

HDFS_BASE = Variable.get("ecom_hdfs_base", default_var="/data/ecom")
SPARK_EXEC_MEM = Variable.get("ecom_spark_exec_mem", default_var="1g")
NUM_MESSAGES = "{{ dag_run.conf.get('limit', 30) }}"
MSG_OFFSET = "{{ dag_run.conf.get('offset', 40) }}"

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
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="ecom_streaming_session",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["ecom", "streaming"],
) as dag:

    create_topic = SSHOperator(
        task_id="create_topic",
        ssh_conn_id="ssh_master",
        cmd_timeout=60,
        command=(
            "python3 -c \""
            "from confluent_kafka.admin import AdminClient, NewTopic; "
            "admin = AdminClient({'bootstrap.servers': 'kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092'}); "
            "fs = admin.create_topics([NewTopic('ecom.orders', num_partitions=3, replication_factor=3)]); "
            "[(print('Created:', t) if not f.exception() else print('Topic status:', t, f.exception())) for t, f in fs.items()]"
            "\""
        ),
    )

    start_stream_job = SSHOperator(
        task_id="start_stream_job",
        ssh_conn_id="ssh_master",
        cmd_timeout=120,
        get_pty=False,
        command=(
            ENV_PREFIX
            + "if ! pgrep -f '[s]tream_orders.py' > /dev/null; then "
            + "nohup spark-submit --master yarn --deploy-mode client "
            + "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.1 "
            + f"--driver-memory 512m --executor-memory {SPARK_EXEC_MEM} --executor-cores 1 --num-executors 1 "
            + "--conf spark.executor.memoryOverhead=256m "
            + "--conf spark.yarn.am.memory=512m --conf spark.yarn.am.memoryOverhead=256m "
            + f"/opt/ecom-platform/spark/stream_orders.py --hdfs-base {HDFS_BASE} "
            + "> /tmp/stream_orders.log 2>&1 < /dev/null & "
            + "sleep 30; "
            + "fi; pgrep -af '[s]tream_orders.py'"
        ),
    )

    run_producer = SSHOperator(
        task_id="run_producer",
        ssh_conn_id="ssh_master",
        cmd_timeout=300,
        command=(
            ENV_PREFIX
            + f"python3 /opt/ecom-platform/streaming/replay_producer.py "
            + f"--rate 3 --offset {MSG_OFFSET} --limit {NUM_MESSAGES}"
        ),
    )

    wait = SSHOperator(
        task_id="wait",
        ssh_conn_id="ssh_master",
        cmd_timeout=60,
        command="sleep 25",
    )

    repair_stream_table = SSHOperator(
        task_id="repair_stream_table",
        ssh_conn_id="ssh_master",
        cmd_timeout=180,
        command=(
            ENV_PREFIX
            + "beeline -u 'jdbc:hive2://hive-server:10000' -n hive -e 'MSCK REPAIR TABLE ecom_gold.stream_orders;'"
        ),
    )

    count_rows_in_hive = SSHOperator(
        task_id="count_rows_in_hive",
        ssh_conn_id="ssh_master",
        cmd_timeout=180,
        do_xcom_push=True,
        command=(
            ENV_PREFIX
            + "beeline -u 'jdbc:hive2://hive-server:10000' -n hive --silent=true --outputformat=tsv2 "
            + "-e 'SELECT COUNT(*) FROM ecom_gold.stream_orders;'"
        ),
    )

    create_topic >> start_stream_job >> run_producer >> wait >> repair_stream_table >> count_rows_in_hive
