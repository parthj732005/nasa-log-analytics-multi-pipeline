# syntax=docker/dockerfile:1
FROM eclipse-temurin:11-jdk-jammy@sha256:b4330742dc3e03d393e8449d84b7229100a1277bda9dfac9fa7277702609f4a3

RUN --mount=type=bind,from=pig_dist,source=pig-0.18.0.tar.gz,target=/tmp/pig-dist.tar.gz,ro \
    echo "6845adb936a3c3bcc71451765953cae4103e410ba2f6c5a47cc9becade0a434a  /tmp/pig-dist.tar.gz" | sha256sum -c - \
    && mkdir -p /opt/pig \
    && tar -xzf /tmp/pig-dist.tar.gz -C /opt/pig --strip-components=1 \
       pig-0.18.0/bin pig-0.18.0/conf pig-0.18.0/lib pig-0.18.0/pig-0.18.0-core-h3.jar \
       pig-0.18.0/LICENSE.txt pig-0.18.0/NOTICE.txt

# The Pig 0.18 binary bundles these Hadoop dependencies under lib/spark.
ENV PIG_HOME=/opt/pig PATH=/opt/pig/bin:$PATH PIG_HEAPSIZE=3072 \
    PIG_OPTS="-XX:ActiveProcessorCount=4" PIG_LOG_DIR=/tmp \
    PIG_CLASSPATH=/opt/pig/lib/spark/commons-lang3-3.12.0.jar:/opt/pig/lib/spark/commons-compress-1.22.jar:/opt/pig/lib/spark/commons-text-1.10.0.jar:/opt/pig/lib/spark/commons-math3-3.6.1.jar
COPY java/ /opt/nasa-pig/java/
RUN mkdir -p /tmp/nasa-pig-classes \
    && javac -cp '/opt/pig/*:/opt/pig/lib/hadoop3-runtime/*' \
       -d /tmp/nasa-pig-classes /opt/nasa-pig/java/*.java \
    && jar cf /opt/nasa-pig/nasa-pig.jar -C /tmp/nasa-pig-classes .
COPY scripts/ /opt/nasa-pig/scripts/
WORKDIR /tmp
