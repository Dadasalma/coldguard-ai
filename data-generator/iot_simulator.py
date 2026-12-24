import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8"),
)

TOPIC = "coldguard.iot.telemetry"

TRUCKS = {
    "TRUCK-MA-001": {"shipment_id": "SHP-2026-001", "target_temp": 3.0, "lat": 31.6295, "lon": -7.9811, "anomaly": False},
    "TRUCK-MA-042": {"shipment_id": "SHP-2026-002", "target_temp": 3.1, "lat": 32.2994, "lon": -9.2372, "anomaly": True},
    "TRUCK-MA-007": {"shipment_id": "SHP-2026-003", "target_temp": 4.5, "lat": 33.5731, "lon": -7.5898, "anomaly": False},
    "TRUCK-MA-019": {"shipment_id": "SHP-2026-004", "target_temp": 5.8, "lat": 34.9200, "lon": -2.3200, "anomaly": False},
}

print("Starting ColdGuard AI IoT Telemetry Stream (Press Ctrl+C to stop)...")
step = 0

try:
    while True:
        step += 1
        for truck_id, state in list(TRUCKS.items()):
            state["lat"] += random.uniform(0.001, 0.004)
            state["lon"] += random.uniform(0.001, 0.003)

            if state["anomaly"] and step > 10:
                drift = min((step - 10) * 0.35, 6.8)
                internal_temp = round(state["target_temp"] + drift + random.uniform(-0.1, 0.2), 2)
                door_open = 1 if 12 <= step <= 18 else 0
            else:
                internal_temp = round(state["target_temp"] + random.uniform(-0.35, 0.35), 2)
                door_open = 0

            event = {
                "event_id": f"{truck_id}-{int(time.time()*1000)}",
                "truck_id": truck_id,
                "shipment_id": state["shipment_id"],
                "event_time": datetime.now(timezone.utc).isoformat(),
                "internal_temp_c": internal_temp,
                "ambient_temp_c": round(random.uniform(22.0, 29.5), 1),
                "humidity_pct": round(random.uniform(82.0, 93.0), 1),
                "door_open": door_open,
                "compressor_status": "DEGRADED" if (state["anomaly"] and step > 10) else "OK",
                "latitude": round(state["lat"], 5),
                "longitude": round(state["lon"], 5),
                "speed_kmh": round(random.uniform(65.0, 88.0), 1),
            }

            producer.send(TOPIC, key=truck_id, value=event)

        producer.flush()
        t042 = TRUCKS["TRUCK-MA-042"]["target_temp"] if step <= 10 else round(3.1 + min((step - 10) * 0.35, 6.8), 2)
        print(f"[Step {step}] Sent batch | TRUCK-MA-042 Temp: {t042} C")
        time.sleep(2)
except KeyboardInterrupt:
    print("Simulator stopped.")
