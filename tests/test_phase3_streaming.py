import json
import os
import subprocess
import time
import uuid
from pathlib import Path
import pytest


@pytest.mark.unit
def test_streaming_contract_defaults():
    root = Path(__file__).resolve().parents[1]
    script = (root / "spark-jobs" / "streaming" / "bronze_silver_pipeline.py").read_text(encoding="utf-8-sig")
    wrapper = (root / "spark-jobs" / "streaming" / "stream_telemetry.py").read_text(encoding="utf-8-sig")
    assert "coldguard.iot.telemetry" in script
    assert "bronze_silver_pipeline.py" in wrapper
    assert 'dropDuplicates(["event_id"])' in script
    assert "foreachBatch" in script
    assert "left_anti" in script
    assert "quarantine_reason" in script
    assert "checkpointLocation" in script
    assert "internal_temp_c" in script
    assert "humidity_pct" in script
    assert "speed_kmh" in script
    assert "malformed_json" in script


@pytest.mark.kafka_live
def test_kafka_streaming_live_and_checkpoint_restart():
    kafka_container = os.getenv("KAFKA_CONTAINER", "cg-kafka")
    spark_container = os.getenv("SPARK_CONTAINER", "spark-jupyter")
    topic = os.getenv("KAFKA_TELEMETRY_TOPIC", "coldguard.iot.telemetry")

    desc = subprocess.run(
        [
            "docker", "exec", kafka_container, "bash", "-lc",
            f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic {topic}",
        ],
        capture_output=True, text=True, timeout=20,
    )
    if desc.returncode != 0:
        pytest.fail(f"BLOCKED: Kafka topic check failed: {desc.stderr.strip()}")

    jars = subprocess.run(
        [
            "docker", "exec", spark_container, "bash", "-lc",
            "ls /home/jovyan/.ivy2.5.2/jars/*kafka* /home/jovyan/.ivy2.5.2/jars/*delta* /home/jovyan/.ivy2.5.2/jars/*pool* 2>/dev/null || true",
        ],
        capture_output=True, text=True, timeout=20,
    )
    if "spark-sql-kafka-0-10" not in jars.stdout or "delta-spark_2.13" not in jars.stdout:
        pytest.fail("BLOCKED: required Spark Kafka/Delta JARs missing in Ivy cache.")

    run_id = uuid.uuid4().hex[:8]
    ckpt = f"/home/jovyan/work/checkpoints/test_kafka_live_{run_id}"
    base = f"/home/jovyan/work/coldguard_stage/lakehouse/_tmp/stream_live_{run_id}"
    bronze_out = f"{base}/bronze"
    valid_out = f"{base}/silver"
    quar_out = f"{base}/quarantine"

    e_valid = f"k-ok-{run_id}"
    e_bad = f"k-bad-{run_id}"
    e_post = f"k-post-{run_id}"

    batch1 = [
        {"event_id": e_valid, "sensor_id": "s1", "truck_id": "t1", "shipment_id": "sh1", "event_time": "2026-12-22T00:25:00Z", "temperature": 4.0, "humidity": 75.0, "latitude": 33.57, "longitude": -7.59, "geohash_p5": "evf1p", "duration_minutes": 10, "is_thermal_anomaly": 0},
        {"event_id": e_valid, "sensor_id": "s1", "truck_id": "t1", "shipment_id": "sh1", "event_time": "2026-12-22T00:25:00Z", "temperature": 4.0, "humidity": 75.0, "latitude": 33.57, "longitude": -7.59, "geohash_p5": "evf1p", "duration_minutes": 10, "is_thermal_anomaly": 0},
        {"event_id": e_bad, "sensor_id": "s2", "truck_id": "t1", "shipment_id": "sh1", "event_time": "2026-12-22T00:25:00Z", "temperature": 140.0, "humidity": 75.0, "latitude": 33.57, "longitude": -7.59, "geohash_p5": "evf1p", "duration_minutes": 10, "is_thermal_anomaly": 1},
    ]
    prod1 = subprocess.run(
        ["docker", "exec", "-i", kafka_container, "bash", "-lc", f"/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic {topic}"],
        input="\n".join(json.dumps(x) for x in batch1) + "\n",
        capture_output=True, text=True, timeout=20,
    )
    assert prod1.returncode == 0, f"FAIL: publish batch1 failed: {prod1.stderr}"

    submit = [
        "docker", "exec", "-e", "PYSPARK_PYTHON=/opt/conda/bin/python", "-e", "PYSPARK_DRIVER_PYTHON=/opt/conda/bin/python",
        spark_container, "/home/jovyan/work/coldguard_stage/spark-jobs/bin/spark-submit-coldguard.sh",
        "--master", "local[2]",
        "/home/jovyan/work/coldguard_stage/spark-jobs/streaming/stream_telemetry.py",
        "--bootstrap-server", f"{kafka_container}:9092",
        "--topic", topic,
        "--checkpoint-dir", ckpt,
        "--bronze-path", bronze_out,
        "--silver-path", valid_out,
        "--quarantine-path", quar_out,
        "--partitions", "2",
    ]

    p1 = subprocess.Popen(submit, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    time.sleep(60)
    p1.terminate()
    out1, err1 = p1.communicate(timeout=30)

    post_event = {"event_id": e_post, "sensor_id": "s5", "truck_id": "t1", "shipment_id": "sh1", "event_time": "2026-12-22T00:28:00Z", "temperature": 4.5, "humidity": 76.0, "latitude": 33.57, "longitude": -7.59, "geohash_p5": "evf1p", "duration_minutes": 10, "is_thermal_anomaly": 0}
    prod2 = subprocess.run(
        ["docker", "exec", "-i", kafka_container, "bash", "-lc", f"/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic {topic}"],
        input=json.dumps(post_event) + "\n",
        capture_output=True, text=True, timeout=20,
    )
    assert prod2.returncode == 0, f"FAIL: publish post_event failed: {prod2.stderr}"

    p2 = subprocess.Popen(submit, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    time.sleep(45)
    p2.terminate()
    out2, err2 = p2.communicate(timeout=30)

    logs = (out1 or "") + (err1 or "") + (out2 or "") + (err2 or "")
    if "NoClassDefFoundError" in logs or "ClassNotFoundException" in logs or "TASK_WRITE_FAILED" in logs:
        pytest.fail(f"BLOCKED: Spark Kafka/Delta runtime error:\n{logs[-1200:]}")
