"""Gold: star schema and KPI tables consumed by Power BI."""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from sc_pipeline.config import PipelineConfig
from sc_pipeline.io import read_table, write_table
from sc_pipeline.quality.checks import (
    check_not_empty,
    check_referential,
    check_unique,
    results_to_df,
)
from sc_pipeline.silver.transform import SILVER_TABLE


class GoldQualityError(RuntimeError):
    pass


def date_key(col: str) -> Column:
    return F.date_format(col, "yyyyMMdd").cast("int")


def build_dim_material(silver: DataFrame) -> DataFrame:
    return silver.groupBy("material_key").agg(
        F.first("item_description", ignorenulls=True).alias("item_description"),
        F.first("product_group", ignorenulls=True).alias("product_group"),
        F.first("sub_classification", ignorenulls=True).alias("sub_classification"),
        F.first("molecule_test_type", ignorenulls=True).alias("molecule_test_type"),
        F.first("brand", ignorenulls=True).alias("brand"),
        F.first("dosage_form", ignorenulls=True).alias("dosage_form"),
        F.first("units_per_pack", ignorenulls=True).alias("units_per_pack"),
    )


def build_dim_vendor(silver: DataFrame) -> DataFrame:
    return silver.groupBy("vendor_key").agg(
        F.first("vendor", ignorenulls=True).alias("vendor"),
        F.min("po_sent_date").alias("first_po_date"),
        F.max("po_sent_date").alias("last_po_date"),
    )


def build_dim_country(silver: DataFrame) -> DataFrame:
    return silver.groupBy("country_key").agg(F.first("country", ignorenulls=True).alias("country"))


def build_dim_date(silver: DataFrame) -> DataFrame:
    date_cols = ["pq_sent_date", "po_sent_date", "scheduled_delivery_date", "delivered_date"]
    bounds = silver.select(
        F.least(*[F.min(c) for c in date_cols]).alias("start"),
        F.greatest(*[F.max(c) for c in date_cols]).alias("end"),
    )
    days = bounds.select(F.explode(F.sequence("start", "end")).alias("date"))
    return days.select(
        date_key("date").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMM").alias("month_name"),
        F.date_format("date", "yyyy-MM").alias("year_month"),
        F.weekofyear("date").alias("iso_week"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
    )


def build_fact_shipment(silver: DataFrame) -> DataFrame:
    return silver.select(
        "shipment_id",
        "material_key",
        "vendor_key",
        "country_key",
        date_key("po_sent_date").alias("po_sent_date_key"),
        date_key("scheduled_delivery_date").alias("scheduled_date_key"),
        date_key("delivered_date").alias("delivered_date_key"),
        "purchase_order_no",
        "shipment_mode",
        "inco_term",
        "fulfill_via",
        "line_item_quantity",
        "line_item_value_usd",
        "unit_price",
        "weight_kg",
        "freight_cost_usd",
        "insurance_usd",
        "delay_days",
        "is_on_time",
        "lead_time_days",
        "freight_cost_per_kg",
    )


def _delivery_kpis() -> list[Column]:
    delivered = F.col("delay_days").isNotNull()
    return [
        F.count("*").alias("shipment_lines"),
        F.sum(F.when(delivered, 1).otherwise(0)).alias("delivered_lines"),
        F.round(
            F.try_divide(
                F.sum(F.when(F.col("is_on_time"), 1).otherwise(0)),
                F.sum(F.when(delivered, 1).otherwise(0)),
            ),
            4,
        ).alias("on_time_rate"),
        F.round(F.avg("delay_days"), 2).alias("avg_delay_days"),
        F.percentile_approx("delay_days", 0.9).alias("p90_delay_days"),
        F.round(F.avg("lead_time_days"), 1).alias("avg_lead_time_days"),
        F.sum("line_item_quantity").alias("total_quantity"),
        F.round(F.sum("line_item_value_usd"), 2).alias("total_value_usd"),
        F.round(F.sum("freight_cost_usd"), 2).alias("total_freight_usd"),
        # freight per kg only over lines where both values are known
        F.round(
            F.try_divide(
                F.sum(F.when(F.col("weight_kg") > 0, F.col("freight_cost_usd"))),
                F.sum(F.when(F.col("freight_cost_usd").isNotNull(), F.col("weight_kg"))),
            ),
            4,
        ).alias("freight_cost_per_kg"),
    ]


def build_kpi_vendor_monthly(silver: DataFrame) -> DataFrame:
    return (
        silver.withColumn("month", F.trunc("scheduled_delivery_date", "month"))
        .groupBy("vendor_key", "vendor", "month")
        .agg(*_delivery_kpis())
    )


def build_kpi_material_group_monthly(silver: DataFrame) -> DataFrame:
    return (
        silver.withColumn("month", F.trunc("scheduled_delivery_date", "month"))
        .groupBy("product_group", "shipment_mode", "month")
        .agg(*_delivery_kpis())
    )


def build_gold(silver: DataFrame) -> dict[str, DataFrame]:
    return {
        "dim_material": build_dim_material(silver),
        "dim_vendor": build_dim_vendor(silver),
        "dim_country": build_dim_country(silver),
        "dim_date": build_dim_date(silver),
        "fact_shipment": build_fact_shipment(silver),
        "kpi_vendor_monthly": build_kpi_vendor_monthly(silver),
        "kpi_material_group_monthly": build_kpi_material_group_monthly(silver),
    }


def validate_gold(tables: dict[str, DataFrame]) -> list[dict]:
    fact = tables["fact_shipment"]
    results = [
        check_not_empty(fact, "gold", "fact_shipment"),
        check_unique(fact, ["shipment_id"], "gold", "fact_shipment"),
        check_unique(tables["dim_material"], ["material_key"], "gold", "dim_material"),
        check_unique(tables["dim_vendor"], ["vendor_key"], "gold", "dim_vendor"),
        check_unique(tables["dim_date"], ["date_key"], "gold", "dim_date"),
        check_referential(fact, tables["dim_material"], "material_key", "gold", "fact_shipment", "dim_material"),
        check_referential(fact, tables["dim_vendor"], "vendor_key", "gold", "fact_shipment", "dim_vendor"),
        check_referential(fact, tables["dim_country"], "country_key", "gold", "fact_shipment", "dim_country"),
    ]
    dates = tables["dim_date"].select(F.col("date_key").alias("scheduled_date_key"))
    results.append(
        check_referential(fact, dates, "scheduled_date_key", "gold", "fact_shipment", "dim_date")
    )
    return results


def run(spark: SparkSession, cfg: PipelineConfig) -> dict:
    silver = read_table(spark, cfg, "silver", SILVER_TABLE).cache()
    tables = build_gold(silver)

    results = validate_gold(tables)
    write_table(results_to_df(spark, results), cfg, "ops", "dq_results", mode="append")
    failed = [r["check_name"] for r in results if not r["passed"]]
    if failed:
        silver.unpersist()
        raise GoldQualityError(f"gold checks failed, nothing published: {failed}")

    for name, df in tables.items():
        write_table(df, cfg, "gold", name)
    silver.unpersist()
    return {"layer": "gold", "tables": sorted(tables), "rows_fact": tables["fact_shipment"].count()}
