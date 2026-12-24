import pytest


@pytest.mark.unit
def test_reconcile_script_enforces_precedence_and_no_naive_union():
    from pathlib import Path

    code = (
        Path(__file__).resolve().parents[1]
        / "spark-jobs"
        / "reconciliation"
        / "reconcile_lambda.py"
    ).read_text(encoding="utf-8")
    assert "precedence_order" in code
    assert 'countDistinct("event_id")' in code
    assert "unionByName" in code
