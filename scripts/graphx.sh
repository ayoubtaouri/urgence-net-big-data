#!/usr/bin/env bash
set -euo pipefail
exec spark-shell --name UrgenceNet-GraphX --master spark://spark-master:7077 --driver-memory 1g \
  --repositories https://repo.maven.apache.org/maven2 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4 \
  --conf spark.driver.host=jupyter --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.executor.memory=512m --conf spark.executor.cores=1 --conf spark.cores.max=2 \
  --conf spark.sql.shuffle.partitions=4 \
  --conf spark.eventLog.enabled=true --conf spark.eventLog.dir=file:/workspace/preuves/spark-events \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=minioadmin \
  --conf spark.hadoop.fs.s3a.secret.key=minioadmin123 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  -i /workspace/scripts/graphx.scala < /dev/null
