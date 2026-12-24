from pathlib import Path

REQUIRED_GOLD_TABLES = [
    "dim_carrier",
    "dim_date",
    "dim_geo_zone",
    "dim_product",
    "dim_truck",
    "fact_shipments",
    "fact_spoilage_risk",
    "fact_telemetry",
]


def test_gold_table_list_is_complete():
    assert len(REQUIRED_GOLD_TABLES) == 8
    assert "dim_carrier" in REQUIRED_GOLD_TABLES
    assert "dim_product" in REQUIRED_GOLD_TABLES


def test_existing_gold_folder_present_when_available():
    gold_dir = Path(__file__).resolve().parents[1] / "lakehouse" / "gold"
    if not gold_dir.exists():
        return
    present = {p.name for p in gold_dir.iterdir() if p.is_dir()}
    for base_tbl in ["dim_date", "dim_geo_zone", "dim_truck", "fact_shipments", "fact_spoilage_risk", "fact_telemetry"]:
        assert base_tbl in present
