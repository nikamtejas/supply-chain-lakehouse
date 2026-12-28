from sc_pipeline.gold.marts import build_gold, validate_gold
from sc_pipeline.silver.transform import build_silver


def test_gold_model_is_consistent(bronze_df):
    valid, _ = build_silver(bronze_df)
    tables = build_gold(valid)
    results = validate_gold(tables)
    failed = [r["check_name"] for r in results if not r["passed"]]
    assert failed == []
    assert tables["fact_shipment"].count() == valid.count()


def test_vendor_kpis_in_range(bronze_df):
    valid, _ = build_silver(bronze_df)
    kpi = build_gold(valid)["kpi_vendor_monthly"]
    bad = kpi.where("on_time_rate < 0 OR on_time_rate > 1 OR delivered_lines > shipment_lines")
    assert bad.count() == 0
