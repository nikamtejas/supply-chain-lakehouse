import datetime as dt

from pyspark.sql import Row
from pyspark.sql import functions as F

from sc_pipeline.silver.transform import build_silver, conform, deduplicate


def test_deduplicate_removes_repeated_lines(bronze_df):
    deduped = deduplicate(bronze_df)
    assert deduped.count() == 300
    assert deduped.select("id").distinct().count() == 300


def test_dirty_values_become_null(bronze_df):
    silver = conform(deduplicate(bronze_df))
    assert silver.where("weight_kg IS NULL").count() == 1
    notes = {r.freight_cost_note for r in silver.where("freight_cost_note IS NOT NULL").collect()}
    assert "Freight Included in Commodity Cost" in notes
    assert silver.where("delivered_date IS NULL").count() == 1


def test_date_parsing_and_delay(spark):
    row = {c: None for c in [
        "id", "project_code", "pq", "po_so", "asn_dn", "country", "managed_by", "fulfill_via",
        "vendor_inco_term", "shipment_mode", "pq_first_sent_to_client_date",
        "po_sent_to_vendor_date", "scheduled_delivery_date", "delivered_to_client_date",
        "delivery_recorded_date", "product_group", "sub_classification", "vendor",
        "item_description", "molecule_test_type", "brand", "dosage_form",
        "unit_of_measure_per_pack", "line_item_quantity", "line_item_value", "pack_price",
        "unit_price", "manufacturing_site", "first_line_designation", "weight_kilograms",
        "freight_cost_usd", "line_item_insurance_usd", "_batch_id",
    ]}
    row.update(
        id="7", po_sent_to_vendor_date="5/1/15", scheduled_delivery_date="2-Jun-15",
        delivered_to_client_date="7-Jun-15", weight_kilograms="200", freight_cost_usd="1,000.50",
        line_item_quantity="10",
    )
    schema = ", ".join(f"{c} string" for c in row)
    df = spark.createDataFrame([Row(**row)], schema).withColumn("_ingest_ts", F.current_timestamp())
    out = conform(df).collect()[0]
    assert out.scheduled_delivery_date == dt.date(2015, 6, 2)
    assert out.delay_days == 5
    assert out.is_on_time is False
    assert out.po_sent_date == dt.date(2015, 5, 1)
    assert out.lead_time_days == 37
    assert out.freight_cost_usd == 1000.5
    assert out.freight_cost_per_kg == 5.0025


def test_quarantine_catches_error_rules(bronze_df):
    valid, quarantine = build_silver(bronze_df)
    failed = {name for r in quarantine.collect() for name in r._dq_errors}
    assert {"quantity_positive", "vendor_not_null", "country_not_null", "scheduled_date_present"} <= failed
    assert valid.count() + quarantine.count() == 300
    assert valid.where("line_item_quantity <= 0 OR vendor IS NULL").count() == 0


def test_po_dates_from_sample_are_parsed(bronze_df):
    silver = conform(deduplicate(bronze_df))
    # only the one "N/A - From RDC" row has no PO date
    assert silver.where("po_sent_date IS NULL").count() == 1
