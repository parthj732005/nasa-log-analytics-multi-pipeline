# syntax=docker/dockerfile:1
#
# One Dockerfile, several build targets (see docker-compose.yml):
#   app     web UI + API + CLI + engine, with Pig and the Hadoop client installed       (always built)
#   hadoop  single-node HDFS + YARN for the MapReduce backend                           (profile "mapreduce")
#   hive    HiveServer2 for the Hive backend                                            (profile "hive")
# Every Apache archive is downloaded from archive.apache.org and checked against its published checksum.

ARG TEMURIN11=eclipse-temurin:11-jdk-jammy@sha256:b4330742dc3e03d393e8449d84b7229100a1277bda9dfac9fa7277702609f4a3
ARG HADOOP_VERSION=3.4.3
ARG HIVE_VERSION=4.1.0
ARG PIG_VERSION=0.18.0


# ------------------------------------------------------------------------------------------ web UI build
FROM node:20-bookworm-slim AS ui-build
WORKDIR /ui
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY frontend/ ./
RUN npm run build


# ------------------------------------------------------------------------------------------ Apache downloads
FROM debian:bookworm-slim AS downloader
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /dl

FROM downloader AS hadoop-dist
ARG HADOOP_VERSION
RUN curl -fsSL -o hadoop.tgz  https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz \
 && curl -fsSL -o hadoop.sha512 https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz.sha512 \
 && echo "$(grep -Eo '[0-9a-f]{128}' hadoop.sha512 | head -1)  hadoop.tgz" | sha512sum -c - \
 && mkdir /opt/hadoop && tar -xzf hadoop.tgz -C /opt/hadoop --strip-components=1 \
 && rm -rf /opt/hadoop/share/doc hadoop.tgz

FROM downloader AS hive-dist
ARG HIVE_VERSION
RUN curl -fsSL -o hive.tgz https://archive.apache.org/dist/hive/hive-${HIVE_VERSION}/apache-hive-${HIVE_VERSION}-bin.tar.gz \
 && curl -fsSL -o hive.sha256 https://archive.apache.org/dist/hive/hive-${HIVE_VERSION}/apache-hive-${HIVE_VERSION}-bin.tar.gz.sha256 \
 && echo "$(grep -Eo '[0-9a-f]{64}' hive.sha256 | head -1)  hive.tgz" | sha256sum -c - \
 && mkdir /opt/hive && tar -xzf hive.tgz -C /opt/hive --strip-components=1 && rm hive.tgz

FROM downloader AS pig-dist
ARG PIG_VERSION
RUN curl -fsSL -o pig.tgz https://archive.apache.org/dist/pig/pig-${PIG_VERSION}/pig-${PIG_VERSION}.tar.gz \
 && echo "6845adb936a3c3bcc71451765953cae4103e410ba2f6c5a47cc9becade0a434a  pig.tgz" | sha256sum -c - \
 && mkdir /opt/pig \
 && tar -xzf pig.tgz -C /opt/pig --strip-components=1 \
      pig-${PIG_VERSION}/bin pig-${PIG_VERSION}/conf pig-${PIG_VERSION}/lib pig-${PIG_VERSION}/pig-${PIG_VERSION}-core-h3.jar \
      pig-${PIG_VERSION}/LICENSE.txt pig-${PIG_VERSION}/NOTICE.txt \
 && rm pig.tgz


# ------------------------------------------------------------------------------------------ app
FROM ${TEMURIN11} AS app
ENV DEBIAN_FRONTEND=noninteractive PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
RUN apt-get update && apt-get install -y --no-install-recommends \
        python3 python3-venv python3-pip curl ca-certificates procps \
    && rm -rf /var/lib/apt/lists/* \
    && python3 -m venv /opt/venv

# Apache Pig (runs directly in this container, PIG_LOCAL=1) - same build steps as Engine/backends/pig/nasa_pig/Dockerfile
COPY --from=pig-dist /opt/pig /opt/pig
ENV PIG_HOME=/opt/pig PIG_HEAPSIZE=3072 PIG_OPTS="-XX:ActiveProcessorCount=4" PIG_LOG_DIR=/tmp PIG_LOCAL=1 \
    PIG_CLASSPATH=/opt/pig/lib/spark/commons-lang3-3.12.0.jar:/opt/pig/lib/spark/commons-compress-1.22.jar:/opt/pig/lib/spark/commons-text-1.10.0.jar:/opt/pig/lib/spark/commons-math3-3.6.1.jar
COPY Engine/backends/pig/nasa_pig/java /opt/nasa-pig/java
COPY Engine/backends/pig/nasa_pig/scripts /opt/nasa-pig/scripts
RUN mkdir -p /tmp/nasa-pig-classes \
 && javac -cp '/opt/pig/*:/opt/pig/lib/hadoop3-runtime/*' -d /tmp/nasa-pig-classes /opt/nasa-pig/java/*.java \
 && jar cf /opt/nasa-pig/nasa-pig.jar -C /tmp/nasa-pig-classes . && rm -rf /tmp/nasa-pig-classes
ENV PATH=/opt/venv/bin:/opt/pig/bin:$PATH

# Hadoop client for the MapReduce backend (talks to the "hadoop" service). The runner sources MR_ENV_SCRIPT.
COPY --from=hadoop-dist /opt/hadoop /opt/hadoop
COPY docker/hadoop/client-conf /opt/hadoop-client-conf
RUN cp /opt/hadoop/etc/hadoop/log4j.properties /opt/hadoop-client-conf/ \
 && mkdir -p /root/.local/state/nasa-mapreduce \
 && printf '%s\n' \
      'export JAVA_HOME="${JAVA_HOME:-/opt/java/openjdk}"' \
      'export HADOOP_HOME=/opt/hadoop' \
      'export HADOOP_CONF_DIR=/opt/hadoop-client-conf' \
      'export MR_STATE_DIR=/root/.local/state/nasa-mapreduce' \
      'export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"' \
      > /root/.local/state/nasa-mapreduce/env.sh

# Python dependencies, then the application
WORKDIR /app
COPY Engine/requirements.txt Engine-requirements.txt
COPY backend/requirements.txt UI-requirements.txt
RUN pip install -r Engine-requirements.txt -r UI-requirements.txt
COPY Engine/ /app/Engine/
COPY CLI/ /app/CLI/
COPY backend/ /app/UI/backend/
COPY --from=ui-build /ui/dist /app/UI/frontend/dist
COPY docker/app-entrypoint.sh /usr/local/bin/app-entrypoint
RUN chmod +x /usr/local/bin/app-entrypoint

ENV NASA_DATA_DIR=/data MR_WSL_DISTRO="" MR_ENV_SCRIPT=/root/.local/state/nasa-mapreduce/env.sh
VOLUME /data
EXPOSE 8000
WORKDIR /app/UI/backend
ENTRYPOINT ["app-entrypoint"]
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]


# ------------------------------------------------------------------------------------------ hadoop (HDFS + YARN)
FROM eclipse-temurin:8-jdk-jammy AS hadoop
RUN apt-get update && apt-get install -y --no-install-recommends procps curl && rm -rf /var/lib/apt/lists/*
COPY --from=hadoop-dist /opt/hadoop /opt/hadoop
COPY docker/hadoop/entrypoint.sh /usr/local/bin/hadoop-entrypoint
RUN chmod +x /usr/local/bin/hadoop-entrypoint
ENV JAVA_HOME=/opt/java/openjdk HADOOP_HOME=/opt/hadoop PATH=/opt/java/openjdk/bin:/opt/hadoop/bin:$PATH
VOLUME /hadoop-data
EXPOSE 9000 9870 9864 9866 9867 8088 8030 8031 8032 8033 8042
ENTRYPOINT ["hadoop-entrypoint"]


# ------------------------------------------------------------------------------------------ hive (HiveServer2)
FROM eclipse-temurin:17-jdk-jammy AS hive
RUN apt-get update && apt-get install -y --no-install-recommends procps curl && rm -rf /var/lib/apt/lists/*
COPY --from=hadoop-dist /opt/hadoop /opt/hadoop
COPY --from=hive-dist /opt/hive /opt/hive
COPY docker/hive/entrypoint.sh /usr/local/bin/hive-entrypoint
RUN chmod +x /usr/local/bin/hive-entrypoint
ENV JAVA_HOME=/opt/java/openjdk HADOOP_HOME=/opt/hadoop HIVE_HOME=/opt/hive
VOLUME /hive-state
EXPOSE 10000
ENTRYPOINT ["hive-entrypoint"]
