#!/usr/bin/env bash
# ColdGuard AI — isolated live demo runner (SAFE).
#
# Uses ONLY:
#   - Kafka topic   : coldguard.test.iot.demo   (dedicated test topic; see TOPIC= line below for the exact name)
#   - Delta paths   : lakehouse/_tmp/demo_stream/{bronze,silver,quarantine}
#   - Checkpoint    : checkpoints/demo_stream
#
# Idempotent: event_ids are fixed, so re-running does not duplicate Silver
# rows (key-based idempotent appends). No production resource is touched.
#
# Usage (from repo root, Git Bash):
#   bash scripts/demo/run_demo.sh            # full run (~2.5 min)
#   bash scripts/demo/run_demo.sh --counts   # only print table counts
set -euo pipefail
export MSYS_NO_PATHCONV=1   # Git Bash: keep /opt/... paths intact for docker exec

KAFKA=cg-kafka
SPARK=spark-jupyter
TOPIC=coldguard.test.iot.demo
CKPT=/home/jovyan/work/checkpoints/demo_stream
BASE=/home/jovyan/work/coldguard_stage/lakehouse/_tmp/demo_stream
EVENTS="$(cd "$(dirname "$0")" && pwd)/demo_events.jsonl"
STREAM=/home/jovyan/work/coldguard_stage/spark-jobs/streaming/stream_telemetry.py
STATS=/home/jovyan/work/coldguard_stage/spark-jobs/ops/delta_table_stats.py
SUBMIT=/home/jovyan/work/coldguard_stage/spark-jobs/bin/spark-submit-coldguard.sh

counts() {
  docker exec -e PYSPARK_PYTHON=/opt/conda/bin/python -e PYSPARK_DRIVER_PYTHON=/opt/conda/bin/python \
    "$SPARK" bash "$SUBMIT" --master local[1] "$STATS" \
    --paths "$BASE/bronze,$BASE/silver,$BASE/quarantine" --sample 10 \
    | grep DELTA_STATS
}

if [ "${1:-}" = "--counts" ]; then counts; exit 0; fi

echo "== [1/4] Kafka topic $TOPIC =="
docker exec "$KAFKA" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic "$TOPIC" --partitions 1 --replication-factor 1

echo "== [2/4] Publish demo events (1 valid x2, 3 invalid, 1 malformed) =="
docker exec -i "$KAFKA" /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic "$TOPIC" < "$EVENTS"

echo "== [3/4] Start isolated streaming job (~100s) =="
start_stream() {
  docker exec -e PYSPARK_PYTHON=/opt/conda/bin/python -e PYSPARK_DRIVER_PYTHON=/opt/conda/bin/python \
    "$SPARK" bash "$SUBMIT" --master local[2] "$STREAM" \
    --bootstrap-server kafka:29092 --topic "$TOPIC" \
    --checkpoint-dir "$CKPT" \
    --bronze-path "$BASE/bronze" \
    --silver-path "$BASE/silver" \
    --quarantine-path "$BASE/quarantine" \
    --partitions 2 >> /tmp/cg_demo_stream.log 2>&1 &
  echo $!
}
stop_stream() {
  sleep "$1"
  docker exec "$SPARK" bash -lc \
    "ps aux | grep stream_telemetry | grep -v grep | awk '{print \$2}' | xargs -r kill -TERM" || true
  sleep 15
}

DPID=$(start_stream)
stop_stream 100
wait $DPID || true

echo "== [3b/4] Resume same checkpoint (~60s) — proves replay safety =="
DPID=$(start_stream)
stop_stream 60
wait $DPID || true

echo "== [4/4] Resulting Delta tables =="
counts

echo
echo "Expected: bronze=6, silver=1 (DEMO-V1 once), quarantine=4"
echo "         (DEMO-Q1 temp=999, DEMO-Q2 humidity=180,"
echo "          DEMO-Q3 missing_event_id, malformed_json)"
echo "Job log: /tmp/cg_demo_stream.log (grep MEDALLION_BATCH_OK)"
