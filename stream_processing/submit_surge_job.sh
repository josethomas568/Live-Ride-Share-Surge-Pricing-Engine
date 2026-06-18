#!/usr/bin/env bash
# Submit the Sprint 2 streaming job to the local Spark cluster.
#
# The job file is mounted into the Spark containers at /opt/jobs (see
# docker-compose.yml). We submit from inside spark-master so it can reach
# redpanda:9092 and spark://spark-master:7077 on the shared network.
#
# Usage:  ./stream_processing/submit_surge_job.sh
set -euo pipefail

SPARK_VERSION="3.5.6"   # must match the spark image tag in docker-compose.yml
KAFKA_PKG="org.apache.spark:spark-sql-kafka-0-10_2.12:${SPARK_VERSION}"

# SINK=console (Sprint 2) | redis | both (Sprint 3). Default console.
SINK="${SINK:-console}"

# We run the exec as root and pass HADOOP_USER_NAME because `docker compose exec`
# bypasses the Bitnami entrypoint that sets up nss_wrapper. Without a name for the
# running UID, Hadoop's UserGroupInformation login throws
# "KerberosAuthException ... invalid null input: name". root always has a passwd
# entry, and HADOOP_USER_NAME gives Spark/Hadoop an explicit identity.
EXEC_OPTS=(--user root -e HADOOP_USER_NAME=spark)

# redis-py for the foreachBatch sink (runs on the driver) is baked into the
# surge-spark image via Dockerfile.spark — no runtime pip install needed.

docker compose exec -T "${EXEC_OPTS[@]}" -e SINK="${SINK}" spark-master \
  spark-submit \
    --master spark://spark-master:7077 \
    --packages "${KAFKA_PKG}" \
    --conf spark.sql.shuffle.partitions=8 \
    --conf spark.jars.ivy=/tmp/.ivy2 \
    --py-files /opt/jobs/redis_sink.py \
    /opt/jobs/surge_job.py

# Notes:
#   * First run downloads the Kafka connector jar (needs internet); it is cached
#     in the container's ivy dir for subsequent runs.
#   * Watch live windows in this terminal; checkpoints land in ./checkpoints
#     (mounted to /opt/checkpoints) so a restart resumes exactly where it left off.
#   * To replay from the beginning of the topics, set STARTING_OFFSETS=earliest
#     and use a fresh CHECKPOINT_DIR.
