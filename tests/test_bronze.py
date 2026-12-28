from sc_pipeline.bronze.ingest import to_snake_case


def test_to_snake_case():
    assert to_snake_case("PO / SO #") == "po_so"
    assert to_snake_case("Weight (Kilograms)") == "weight_kilograms"
    assert to_snake_case("Molecule/Test Type") == "molecule_test_type"
    assert to_snake_case(" Line Item Insurance (USD) ") == "line_item_insurance_usd"


def test_bronze_keeps_all_rows_as_strings(bronze_df):
    assert bronze_df.count() == 302
    raw_cols = [c for c in bronze_df.columns if not c.startswith("_")]
    assert all(dict(bronze_df.dtypes)[c] == "string" for c in raw_cols)
    assert {"_source_file", "_ingest_ts", "_batch_id"} <= set(bronze_df.columns)
