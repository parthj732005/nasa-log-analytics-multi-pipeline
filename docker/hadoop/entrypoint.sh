#!/usr/bin/env bash
# Single-node (pseudo-distributed) Hadoop for the MapReduce backend: HDFS (NameNode + DataNode) and YARN
# (ResourceManager + NodeManager). Adapted from Engine/backends/mapreduce/start_hadoop.sh (same settings and memory
# limits); only the addresses differ: daemons listen on all interfaces and are reachable by the service name
# "hadoop" from the app container instead of loopback only.
set -euo pipefail
: "${HADOOP_HOME:?}" "${JAVA_HOME:?}"

host=${HADOOP_HOSTNAME:-hadoop}
state=/hadoop-data
conf=/hadoop-conf
mem=${MR_YARN_MEMORY_MB:-4096}
vcores=${MR_YARN_VCORES:-4}
mkdir -p "$conf" "$state/dfs/name" "$state/dfs/data" "$state/tmp" "$state/logs" "$state/pids"

cp -n "$HADOOP_HOME"/etc/hadoop/* "$conf"/ 2>/dev/null || true
cp "$HADOOP_HOME/etc/hadoop/hadoop-env.sh" "$conf/hadoop-env.sh"
cat >> "$conf/hadoop-env.sh" <<EOF

# ---- nasa-log-analytics (generated) ----
export JAVA_HOME="$JAVA_HOME"
export HADOOP_LOG_DIR="$state/logs"
export HADOOP_PID_DIR="$state/pids"
export HDFS_NAMENODE_USER=root HDFS_DATANODE_USER=root HDFS_SECONDARYNAMENODE_USER=root
export YARN_RESOURCEMANAGER_USER=root YARN_NODEMANAGER_USER=root
EOF
export HADOOP_CONF_DIR="$conf"

prop() { printf '  <property><name>%s</name><value>%s</value></property>\n' "$1" "$2"; }

{ echo "<configuration>"
  prop fs.defaultFS "hdfs://$host:9000"
  prop hadoop.tmp.dir "$state/tmp"
  echo "</configuration>"; } > "$conf/core-site.xml"

{ echo "<configuration>"
  prop dfs.replication 1
  prop dfs.permissions.enabled false
  prop dfs.namenode.name.dir "file://$state/dfs/name"
  prop dfs.datanode.data.dir "file://$state/dfs/data"
  prop dfs.namenode.rpc-bind-host 0.0.0.0
  prop dfs.namenode.http-address 0.0.0.0:9870
  prop dfs.datanode.address 0.0.0.0:9866
  prop dfs.datanode.http.address 0.0.0.0:9864
  prop dfs.datanode.ipc.address 0.0.0.0:9867
  prop dfs.datanode.hostname "$host"
  prop dfs.client.use.datanode.hostname true
  prop dfs.namenode.datanode.registration.ip-hostname-check false
  echo "</configuration>"; } > "$conf/hdfs-site.xml"

{ echo "<configuration>"
  prop yarn.resourcemanager.hostname "$host"
  prop yarn.resourcemanager.bind-host 0.0.0.0
  prop yarn.nodemanager.bind-host 0.0.0.0
  prop yarn.nodemanager.hostname "$host"
  prop yarn.nodemanager.aux-services mapreduce_shuffle
  prop yarn.nodemanager.resource.memory-mb "$mem"
  prop yarn.nodemanager.resource.cpu-vcores "$vcores"
  prop yarn.scheduler.minimum-allocation-mb 512
  prop yarn.scheduler.maximum-allocation-mb "$mem"
  prop yarn.nodemanager.vmem-check-enabled false
  prop yarn.nodemanager.disk-health-checker.max-disk-utilization-per-disk-percentage 98.5
  prop yarn.nodemanager.env-whitelist "JAVA_HOME,HADOOP_COMMON_HOME,HADOOP_HDFS_HOME,HADOOP_CONF_DIR,CLASSPATH_PREPEND_DISTCACHE,HADOOP_YARN_HOME,HADOOP_HOME,PATH,LANG,TZ,HADOOP_MAPRED_HOME"
  prop yarn.log-aggregation-enable false
  echo "</configuration>"; } > "$conf/yarn-site.xml"

{ echo "<configuration>"
  prop mapreduce.framework.name yarn
  prop mapreduce.application.classpath '$HADOOP_MAPRED_HOME/share/hadoop/mapreduce/*:$HADOOP_MAPRED_HOME/share/hadoop/mapreduce/lib/*'
  prop yarn.app.mapreduce.am.env "HADOOP_MAPRED_HOME=$HADOOP_HOME"
  prop mapreduce.map.env "HADOOP_MAPRED_HOME=$HADOOP_HOME"
  prop mapreduce.reduce.env "HADOOP_MAPRED_HOME=$HADOOP_HOME"
  prop yarn.app.mapreduce.am.resource.mb 1024
  prop yarn.app.mapreduce.am.command-opts -Xmx768m
  prop mapreduce.map.memory.mb 1024
  prop mapreduce.map.java.opts -Xmx800m
  prop mapreduce.reduce.memory.mb 1024
  prop mapreduce.reduce.java.opts -Xmx800m
  prop mapreduce.task.io.sort.mb 256
  echo "</configuration>"; } > "$conf/mapred-site.xml"

if [[ ! -d "$state/dfs/name/current" ]]; then
    echo "[hadoop] formatting a new HDFS namespace"
    hdfs namenode -format -nonInteractive -force > "$state/logs/format.log" 2>&1
fi

stop_all() {
    echo "[hadoop] stopping"
    yarn --daemon stop nodemanager || true
    yarn --daemon stop resourcemanager || true
    hdfs --daemon stop datanode || true
    hdfs --daemon stop namenode || true
    exit 0
}
trap stop_all TERM INT

hdfs --daemon start namenode
hdfs --daemon start datanode
yarn --daemon start resourcemanager
yarn --daemon start nodemanager

hdfs dfsadmin -safemode wait > /dev/null
for _ in $(seq 1 90); do
    if timeout 20 yarn node -list -states RUNNING 2>/dev/null | grep -q "Total Nodes:[1-9]"; then
        echo "[hadoop] HDFS and YARN are up (NameNode UI :9870, YARN UI :8088)"
        break
    fi
    sleep 2
done

while true; do sleep 3600 & wait $!; done
