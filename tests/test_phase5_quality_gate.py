"""Phase 5 — quality gate rule tests (offline, no Spark/Kafka required)."""

from datetime import datetime, timedelta, timezone

from quality.great_expectations_suite import evaluate_telemetry_batch


def _rec(**overrides):
    rec = {
        "event_id": "evt-qg-1",
        "truck_id": "TRUCK-MA-001",
        "shipment_id": "SHP-QG-1",
        "timestamp": "2026-12-21T10:00:00Z",
        "temperature": 4.2,
        "humidity": 75.0,
        "latitude": 33.5731,
        "longitude": -7.5898,
    }
    rec.update(overrides)
    return rec


def _reasons(quarantined):
    return [q["quarantine_reason"] for q in quarantined]


def test_valid_record_with_optional_fields_passes():
    valid, quarantined, report = evaluate_telemetry_batch([
        _rec(is_thermal_anomaly=0, duration_minutes=120, geohash_p5="evfwg"),
    ])
    assert report.valid_count == 1 and report.quarantined_count == 0
    assert valid[0]["event_id"] == "evt-qg-1"


def test_invalid_timestamp_rejected():
    _, q, _ = evaluate_telemetry_batch([_rec(timestamp="not-a-date")])
    assert "invalid_timestamp" in _reasons(q)


def test_future_timestamp_rejected():
    future = (datetime.now(timezone.utc) + timedelta(days=10)).isoformat()
    _, q, _ = evaluate_telemetry_batch([_rec(timestamp=future)])
    assert "timestamp_in_future" in _reasons(q)


def test_implausible_past_timestamp_rejected():
    _, q, _ = evaluate_telemetry_batch([_rec(timestamp="2018-05-01T00:00:00Z")])
    assert "timestamp_implausible_past" in _reasons(q)


def test_anomaly_flag_domain_enforced():
    _, q, _ = evaluate_telemetry_batch([_rec(is_thermal_anomaly=7)])
    assert "thermal_anomaly_flag_invalid" in _reasons(q)


def test_duration_bounds_enforced():
    _, q1, _ = evaluate_telemetry_batch([_rec(duration_minutes=-1)])
    _, q2, _ = evaluate_telemetry_batch([_rec(duration_minutes=20000)])
    assert "duration_minutes_out_of_bounds" in _reasons(q1)
    assert "duration_minutes_out_of_bounds" in _reasons(q2)


def test_geohash_charset_enforced():
    _, q, _ = evaluate_telemetry_batch([_rec(geohash_p5="NOT_A_GEOHASH!")])
    assert "geohash_invalid" in _reasons(q)


def test_boundary_values_still_valid():
    _, q, report = evaluate_telemetry_batch([
        _rec(event_id="b1", temperature=-40.0, humidity=0.0),
        _rec(event_id="b2", temperature=60.0, humidity=100.0),
    ])
    assert report.valid_count == 2 and report.quarantined_count == 0


def test_first_reason_priority_documented():
    # temperature failure is reported before later-stage checks
    _, q, _ = evaluate_telemetry_batch([_rec(temperature=999.0, is_thermal_anomaly=9)])
    assert _reasons(q) == ["temperature_out_of_physical_bounds"]
