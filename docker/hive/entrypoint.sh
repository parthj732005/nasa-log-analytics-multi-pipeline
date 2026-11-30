#!/usr/bin/env bash
# HiveServer2 with Derby and Hadoop's local job runner. Adapted from Engine/backends/hive/start_local.sh (same settings);
# only the bind address differs (all interfaces, so the app container can connect to the service name "hive") and the
# fixed state folder /hive-state.
set -euo pipefail
: "${HIVE_HOME:?}" "${HADOOP_HOME:?}" "${JAVA_HOME:?}"

port=${HIVE_PORT:-10000}
state=/hive-state
mkdir -p "$state/hadoop-conf" "$state/hive-conf" "$state/warehouse" /hive_stage
cd "$state"
export HADOOP_CONF_DIR="$state/hadoop-conf" HIVE_CONF_DIR="$state/hive-conf"
export HADOOP_HEAPSIZE_MAX=${HADOOP_HEAPSIZE_MAX:-3072}

cat > "$HADOOP_CONF_DIR/core-site.xml" <<'XML'
<configuration>
  <property><name>fs.defaultFS</name><value>file:///</value></property>
</configuration>
XML
cat > "$HIVE_CONF_DIR/hive-site.xml" <<XML
<configuration>
  <property><name>hive.server2.thrift.bind.host</name><value>0.0.0.0</value></property>
  <property><name>hive.server2.thrift.port</name><value>$port</value></property>
  <property><name>hive.server2.webui.port</name><value>0</value></property>
  <property><name>hive.server2.authentication</name><value>NOSASL</value></property>
  <property><name>hive.server2.enable.doAs</name><value>false</value></property>
  <property><name>hive.execution.engine</name><value>mr</value></property>
  <property><name>mapreduce.framework.name</name><value>local</value></property>
  <property><name>hive.metastore.warehouse.dir</name><value>file://$state/warehouse</value></property>
  <property><name>javax.jdo.option.ConnectionURL</name><value>jdbc:derby:$state/metastore_db;create=true</value></property>
</configuration>
XML

if [[ ! -d "$state/metastore_db" ]]; then
    "$HIVE_HOME/bin/schematool" -dbType derby -initSchema
fi
exec "$HIVE_HOME/bin/hiveserver2"
