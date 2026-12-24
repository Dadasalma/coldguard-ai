import pytest
from governance.gdpr.pseudonymize import encode_geohash, hmac_pseudonymize
from quality.great_expectations_suite import evaluate_telemetry_batch


def test_hmac_determinism_and_normalization(monkeypatch):
    monkeypatch.setenv("GDPR_HMAC_SECRET", "unit-test-secret-0123456789abcdef")
    a = hmac_pseudonymize("Youssef El Amrani", "full_name")
    b = hmac_pseudonymize("  youssef el amrani  ", "full_name")
    assert a == b
    assert a.startswith("ps_ful_")
    assert "youssef" not in a.lower()


def test_hmac_distinct_inputs_and_secrets(monkeypatch):
    monkeypatch.setenv("GDPR_HMAC_SECRET", "unit-test-secret-A-0123456789abcdef")
    h1 = hmac_pseudonymize("Youssef El Amrani", "full_name")
    h2 = hmac_pseudonymize("Fatima Zahra", "full_name")
    assert h1 != h2

    monkeypatch.setenv("GDPR_HMAC_SECRET", "unit-test-secret-B-0123456789abcdef")
    h3 = hmac_pseudonymize("Youssef El Amrani", "full_name")
    assert h1 != h3


def test_hmac_missing_or_placeholder_secret_fails_safely(monkeypatch):
    monkeypatch.delenv("GDPR_HMAC_SECRET", raising=False)
    with pytest.raises(ValueError):
        hmac_pseudonymize("AA123456", "cin_number")

    monkeypatch.setenv("GDPR_HMAC_SECRET", "replace_with_strong_random_secret_min_32_chars")
    with pytest.raises(ValueError):
        hmac_pseudonymize("AA123456", "cin_number")


def test_geohash_casablanca_and_boundaries():
    assert encode_geohash(33.5731, -7.5898, precision=5) == "evfwg"
    assert encode_geohash(95.0, -7.5898, precision=5) is None
    assert encode_geohash(33.5731, -190.0, precision=5) is None


def test_silver_quality_gate_accepts_valid_and_quarantines_invalid():
    records = [
        {
            "event_id": "evt-001",
            "truck_id": "TRUCK-MA-042",
            "shipment_id": "SHP-2026-002",
            "timestamp": "2026-12-21T10:00:00Z",
            "temperature": 4.2,
            "humidity": 82.0,
            "latitude": 33.5731,
            "longitude": -7.5898,
        },
        {
            "event_id": "evt-002",
            "truck_id": "TRUCK-MA-042",
            "shipment_id": "SHP-2026-002",
            "timestamp": "2026-12-21T10:01:00Z",
            "temperature": 99.0,
            "humidity": 82.0,
            "latitude": 33.5731,
            "longitude": -7.5898,
        },
        {
            "event_id": "evt-001",  # duplicate event_id
            "truck_id": "TRUCK-MA-042",
            "shipment_id": "SHP-2026-002",
            "timestamp": "2026-12-21T10:02:00Z",
            "temperature": 4.5,
            "humidity": 80.0,
            "latitude": 33.5731,
            "longitude": -7.5898,
        },
        {
            "event_id": "evt-003",
            "truck_id": "TRUCK-MA-042",
            "shipment_id": "",  # missing required field
            "timestamp": "2026-12-21T10:03:00Z",
            "temperature": 4.5,
            "humidity": 80.0,
            "latitude": 33.5731,
            "longitude": -7.5898,
        },
    ]
    valid, quarantined, report = evaluate_telemetry_batch(records)
    assert report.valid_count == 1
    assert report.quarantined_count == 3
    assert valid[0]["event_id"] == "evt-001"
    assert report.failure_reasons["temperature_out_of_physical_bounds"] == 1
    assert report.failure_reasons["duplicate_event_id"] == 1
    assert report.failure_reasons["missing_fields:shipment_id"] == 1
    assert any(q["quarantine_reason"] == "temperature_out_of_physical_bounds" for q in quarantined)