#!/bin/bash
set -e

service ssh start
chown -R hdfs:hadoop /opt/hadoop/hdfs

if [ ! -d "/opt/hadoop/hdfs/namenode/current" ]; then
  echo "Formatting NameNode..."
  su - hdfs -c "/opt/hadoop/bin/hdfs namenode -format -force"
fi

echo "Starting NameNode and ResourceManager..."
su - hdfs -c "/opt/hadoop/bin/hdfs --daemon start namenode"
su - hdfs -c "/opt/hadoop/bin/yarn --daemon start resourcemanager"

for i in $(seq 1 20); do
  su - hdfs -c "/opt/hadoop/bin/hdfs dfs -ls /" >/dev/null 2>&1 && break
  sleep 2
done

su - hdfs -c "/opt/hadoop/bin/hdfs dfs -mkdir -p /spark-history /user/hive/warehouse /tmp" || true
su - hdfs -c "/opt/hadoop/bin/hdfs dfs -chmod -R 777 /spark-history /user/hive /tmp" || true

echo "Starting Spark History Server..."
su - hdfs -c "/opt/spark/sbin/start-history-server.sh" || true

echo "Master is ready."
tail -f /dev/null
