#!/usr/bin/env bash
# Stop the single-node Hadoop started by start_hadoop.sh (HDFS data is kept).
set -euo pipefail
state=${MR_STATE_DIR:-"$HOME/.local/state/nasa-mapreduce"}
source "$state/env.sh"
yarn --daemon stop nodemanager || true
yarn --daemon stop resourcemanager || true
hdfs --daemon stop datanode || true
hdfs --daemon stop namenode || true
echo "[stop_hadoop] stopped"
