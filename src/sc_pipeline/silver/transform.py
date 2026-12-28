"""Silver: deduplicated, typed and validated shipment lines."""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from sc_pipeline.bronze.ingest import BRONZE_TABLE
from sc_pipeline.config import PipelineConfig
from sc_pipeline.io import read_table, write_table
from sc_pipeline.quality.checks import (
    apply_row_rules,
    results_to_df,
    split_valid_quarantine,
    summarize_rules,
)
from sc_pipeline.quality.rules import SILVER_SHIPMENT_RULES

SILVER_TABLE = "shipments"
QUARANTINE_TABLE = "shipments_quarantine"

# The source mixes "2-Jun-06" (delivery dates) and "6/2/06" (PQ/PO dates). Values such as
# "Date Not Captured" or "Pre-PQ Process" become NULL. The regex guards keep this safe with ANSI mode on.
_DATE_RE = r"^\d{1,2}-[A-Za-z]{3}-\d{2}$"
_US_DATE_RE = r"^\d{1,2}/\d{1,2}/\d{2}$"
_NUMBER_RE = r"^-?\d+(\.\d+)?$"


class QuarantineThresholdExceeded(RuntimeError):
    pass


def clean_str(col: str) -> Column:
    trimmed = F.trim(F.col(col))
    return F.when(trimmed == "", None).otherwise(trimmed)


def parse_date(col: str) -> Column:
    c = F.trim(F.col(col))
    return F.when(c.rlike(_DATE_RE), F.to_date(c, "d-MMM-yy")).when(
        c.rlike(_US_DATE_RE), F.to_date(c, "M/d/yy")
    )


def parse_number(col: str, dtype: str = "double") -> Column:
    c = F.regexp_replace(F.trim(F.col(col)), ",", "")
    return F.when(c.rlike(_NUMBER_RE), c.cast(dtype))


def deduplicate(bronze: DataFrame) -> DataFrame:
    """Keep the most recently ingested version of every shipment line."""
    w = Window.partitionBy("id").orderBy(F.col("_ingest_ts").desc(), F.col("_source_file").desc())
    return bronze.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def conform(df: DataFrame) -> DataFrame:
    typed = df.select(
        parse_number("id", "long").alias("shipment_id"),
        clean_str("project_code").alias("project_code"),
        clean_str("pq").alias("price_quote_no"),
        clean_str("po_so").alias("purchase_order_no"),
        clean_str("asn_dn").alias("asn_no"),
        clean_str("country").alias("country"),
        clean_str("managed_by").alias("managed_by"),
        clean_str("fulfill_via").alias("fulfill_via"),
        clean_str("vendor_inco_term").alias("inco_term"),
        clean_str("shipment_mode").alias("shipment_mode"),
        parse_date("pq_first_sent_to_client_date").alias("pq_sent_date"),
        parse_date("po_sent_to_vendor_date").alias("po_sent_date"),
        parse_date("scheduled_delivery_date").alias("scheduled_delivery_date"),
        parse_date("delivered_to_client_date").alias("delivered_date"),
        parse_date("delivery_recorded_date").alias("delivery_recorded_date"),
        clean_str("product_group").alias("product_group"),
        clean_str("sub_classification").alias("sub_classification"),
        clean_str("vendor").alias("vendor"),
        clean_str("item_description").alias("item_description"),
        clean_str("molecule_test_type").alias("molecule_test_type"),
        clean_str("brand").alias("brand"),
        clean_str("dosage_form").alias("dosage_form"),
        parse_number("unit_of_measure_per_pack", "int").alias("units_per_pack"),
        parse_number("line_item_quantity", "long").alias("line_item_quantity"),
        parse_number("line_item_value").alias("line_item_value_usd"),
        parse_number("pack_price").alias("pack_price"),
        parse_number("unit_price").alias("unit_price"),
        clean_str("manufacturing_site").alias("manufacturing_site"),
        (clean_str("first_line_designation") == "Yes").alias("is_first_line"),
        parse_number("weight_kilograms").alias("weight_kg"),
        parse_number("freight_cost_usd").alias("freight_cost_usd"),
        # keep the text when freight was not given as a number, e.g. "Freight Included in Commodity Cost"
        F.when(parse_number("freight_cost_usd").isNull(), clean_str("freight_cost_usd")).alias(
            "freight_cost_note"
        ),
        parse_number("line_item_insurance_usd").alias("insurance_usd"),
        F.col("_ingest_ts"),
        F.col("_batch_id"),
    )
    return add_delivery_metrics(typed)


def add_delivery_metrics(df: DataFrame) -> DataFrame:
    delay = F.datediff("delivered_date", "scheduled_delivery_date")
    return (
        df.withColumn("delay_days", delay)
        .withColumn("is_on_time", F.when(delay.isNotNull(), delay <= 0))
        .withColumn("lead_time_days", F.datediff("delivered_date", "po_sent_date"))
        .withColumn(
            "freight_cost_per_kg",
            F.when(F.col("weight_kg") > 0, F.round(F.col("freight_cost_usd") / F.col("weight_kg"), 4)),
        )
        .withColumn(
            "material_key",
            F.xxhash64(
                F.coalesce("item_description", F.lit("")),
                F.coalesce("brand", F.lit("")),
                F.coalesce("dosage_form", F.lit("")),
            ),
        )
        .withColumn("vendor_key", F.xxhash64(F.coalesce("vendor", F.lit(""))))
        .withColumn("country_key", F.xxhash64(F.coalesce("country", F.lit(""))))
    )


def build_silver(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    checked = apply_row_rules(conform(deduplicate(bronze)), SILVER_SHIPMENT_RULES)
    return split_valid_quarantine(checked)


def run(spark: SparkSession, cfg: PipelineConfig) -> dict:
    bronze = read_table(spark, cfg, "bronze", BRONZE_TABLE)
    checked = apply_row_rules(conform(deduplicate(bronze)), SILVER_SHIPMENT_RULES).cache()
    valid, quarantine = split_valid_quarantine(checked)

    write_table(valid, cfg, "silver", SILVER_TABLE)
    write_table(quarantine, cfg, "silver", QUARANTINE_TABLE)

    dq = summarize_rules(checked, SILVER_SHIPMENT_RULES, "silver", SILVER_TABLE)
    write_table(results_to_df(spark, dq), cfg, "ops", "dq_results", mode="append")

    total = checked.count()
    quarantined = quarantine.count()
    checked.unpersist()

    ratio = quarantined / total if total else 0.0
    if ratio > cfg.max_quarantine_ratio:
        raise QuarantineThresholdExceeded(
            f"{quarantined}/{total} rows quarantined ({ratio:.1%}), "
            f"limit is {cfg.max_quarantine_ratio:.1%}"
        )
    return {
        "layer": "silver",
        "table": SILVER_TABLE,
        "rows": total - quarantined,
        "quarantined": quarantined,
        "failed_checks": [r["check_name"] for r in dq if not r["passed"]],
    }
