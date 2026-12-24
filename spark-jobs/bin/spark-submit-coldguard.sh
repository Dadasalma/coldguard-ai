#!/usr/bin/env bash
set -euo pipefail

# Reproducible Spark launcher for ColdGuard AI.
# It pins the Python/PySpark path, Delta Lake 4.0.0 Scala 2.13 jars, Spark Kafka
# connector jars, and the Delta catalog/extension configuration used by every
# project submission. Airflow and manual operators should call this wrapper
# instead of invoking spark-submit directly.

SPARK_HOME="${SPARK_HOME:-/usr/local/spark}"
IVY_JARS="${SPARK_IVY_JARS_DIR:-/home/jovyan/.ivy2.5.2/jars}"
SPARK_CONF_DIR_VALUE="${SPARK_CONF_DIR:-/home/jovyan/work/coldguard_stage/spark-config}"
STAGE_ROOT_VALUE="${COLDGUARD_STAGE_ROOT:-/home/jovyan/work/coldguard_stage}"

latest_jar() {
  local pattern="$1"
  local match
  match="$(ls -1 ${pattern} 2>/dev/null | sort -V | tail -n 1 || true)"
  if [[ -z "${match}" ]]; then
    echo "Required Spark dependency JAR not found: ${pattern}" >&2
    exit 2
  fi
  printf '%s' "${match}"
}

DELTA_SPARK_JAR="$(latest_jar "${IVY_JARS}/io.delta_delta-spark_2.13-*.jar")"
DELTA_STORAGE_JAR="$(latest_jar "${IVY_JARS}/io.delta_delta-storage-*.jar")"
KAFKA_SPARK_JAR="$(latest_jar "${IVY_JARS}/org.apache.spark_spark-sql-kafka-0-10_2.13-*.jar")"
KAFKA_TOKEN_JAR="$(latest_jar "${IVY_JARS}/org.apache.spark_spark-token-provider-kafka-0-10_2.13-*.jar")"
KAFKA_CLIENT_JAR="$(latest_jar "${IVY_JARS}/org.apache.kafka_kafka-clients-*.jar")"
COMMONS_POOL_JAR="$(latest_jar "${IVY_JARS}/org.apache.commons_commons-pool2-*.jar")"

SPARK_JARS="${DELTA_SPARK_JAR},${DELTA_STORAGE_JAR},${KAFKA_SPARK_JAR},${KAFKA_TOKEN_JAR},${KAFKA_CLIENT_JAR},${COMMONS_POOL_JAR}"
SPARK_PYTHONPATH="/usr/local/spark/python:/usr/local/spark/python/lib/py4j-0.10.9.9-src.zip"
for d in "${STAGE_ROOT_VALUE}/spark-jobs" "${STAGE_ROOT_VALUE}"/spark-jobs/*; do
  if [[ -d "${d}" ]]; then
    SPARK_PYTHONPATH="${SPARK_PYTHONPATH}:${d}"
  fi
done

export SPARK_CONF_DIR="${SPARK_CONF_DIR_VALUE}"
export PYTHONPATH="${SPARK_PYTHONPATH}${PYTHONPATH:+:${PYTHONPATH}}"
if [[ -x /opt/conda/bin/python ]]; then
  export PYSPARK_PYTHON="${PYSPARK_PYTHON:-/opt/conda/bin/python}"
  export PYSPARK_DRIVER_PYTHON="${PYSPARK_DRIVER_PYTHON:-/opt/conda/bin/python}"
else
  export PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}"
  export PYSPARK_DRIVER_PYTHON="${PYSPARK_DRIVER_PYTHON:-python3}"
fi

exec "${SPARK_HOME}/bin/spark-submit" \
  --jars "${SPARK_JARS}" \
  --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
  --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
  --conf "spark.sql.shuffle.partitions=${CG_SHUFFLE_PARTITIONS:-4}" \
  --conf "spark.sql.adaptive.enabled=true" \
  "$@"
