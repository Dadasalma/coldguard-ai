from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Tuple


@dataclass
class QualityReport:
    total_records: int
    valid_count: int
    quarantined_count: int
    failure_reasons: Dict[str, int]

    @property
    def success_rate(self) -> float:
        return (self.valid_count / self.total_records) if self.total_records else 1.0


REQUIRED_FIELDS = [
    "event_id",
    "truck_id",
    "shipment_id",
    "timestamp",
    "temperature",
    "humidity",
    "latitude",
    "longitude",
]


def evaluate_telemetry_batch(records: List[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], QualityReport]:
    seen_ids = set()
    valid: List[Dict[str, Any]] = []
    quarantined: List[Dict[str, Any]] = []
    reasons: Dict[str, int] = {}

    def reject(rec: Dict[str, Any], reason: str) -> None:
        reasons[reason] = reasons.get(reason, 0) + 1
        flagged = dict(rec)
        flagged["quarantine_reason"] = reason
        quarantined.append(flagged)

    for rec in records:
        missing = [f for f in REQUIRED_FIELDS if rec.get(f) is None or rec.get(f) == ""]
        if missing:
            reject(rec, f"missing_fields:{','.join(missing)}")
            continue

        event_id = str(rec["event_id"])
        if event_id in seen_ids:
            reject(rec, "duplicate_event_id")
            continue
        seen_ids.add(event_id)

        try:
            temp = float(rec["temperature"])
            hum = float(rec["humidity"])
            lat = float(rec["latitude"])
            lon = float(rec["longitude"])
        except (TypeError, ValueError):
            reject(rec, "invalid_numeric_types")
            continue

        if not (-40.0 <= temp <= 60.0):
            reject(rec, "temperature_out_of_physical_bounds")
            continue
        if not (0.0 <= hum <= 100.0):
            reject(rec, "humidity_out_of_range")
            continue
        if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
            reject(rec, "coordinates_out_of_range")
            continue

        try:
            ts = datetime.fromisoformat(str(rec["timestamp"]).replace("Z", "+00:00"))
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
        except (TypeError, ValueError):
            reject(rec, "invalid_timestamp")
            continue
        now = datetime.now(timezone.utc)
        if ts > now + timedelta(days=1):
            reject(rec, "timestamp_in_future")
            continue
        if ts < datetime(2020, 1, 1, tzinfo=timezone.utc):
            reject(rec, "timestamp_implausible_past")
            continue

        anomaly = rec.get("is_thermal_anomaly")
        if anomaly is not None:
            try:
                if int(anomaly) not in (0, 1):
                    reject(rec, "thermal_anomaly_flag_invalid")
                    continue
            except (TypeError, ValueError):
                reject(rec, "thermal_anomaly_flag_invalid")
                continue

        duration = rec.get("duration_minutes")
        if duration is not None:
            try:
                if int(duration) < 0 or int(duration) > 10080:
                    reject(rec, "duration_minutes_out_of_bounds")
                    continue
            except (TypeError, ValueError):
                reject(rec, "duration_minutes_out_of_bounds")
                continue

        geohash = rec.get("geohash_p5")
        if geohash not in (None, ""):
            gh = str(geohash)
            if not (1 <= len(gh) <= 12 and all(c in "0123456789bcdefghjkmnpqrstuvwxyz" for c in gh)):
                reject(rec, "geohash_invalid")
                continue

        valid.append(rec)

    report = QualityReport(
        total_records=len(records),
        valid_count=len(valid),
        quarantined_count=len(quarantined),
        failure_reasons=reasons,
    )
    return valid, quarantined, report