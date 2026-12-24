import pytest


@pytest.mark.unit
def test_gold_analytics_sql_contains_humidity_guardrail():
    from pathlib import Path

    sql = (
        Path(__file__).resolve().parents[1]
        / "spark-jobs"
        / "sql"
        / "gold_analytics.sql"
    ).read_text(encoding="utf-8")
    assert "silver_ship_humidity" in sql
    assert "GROUP BY shipment_id" in sql
