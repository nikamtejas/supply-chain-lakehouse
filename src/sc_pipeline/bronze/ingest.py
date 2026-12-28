"""Bronze: land raw CSV files as-is (all strings) plus ingestion metadata."""
from __future__ import annotations

import re
import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from sc_pipeline.config import PipelineConfig
from sc_pipeline.io import write_table

BRONZE_TABLE = "shipments_raw"


def to_snake_case(name: str) -> str:
    """'PO / SO #' -> 'po_so', 'Weight (Kilograms)' -> 'weight_kilograms'."""
    cleaned = re.sub(r"[^0-9a-zA-Z]+", "_", name.strip()).strip("_")
    return cleaned.lower()


def normalize_columns(df: DataFrame) -> DataFrame:
    return df.toDF(*[to_snake_case(c) for c in df.columns])


def read_landing(spark: SparkSession, path: str) -> DataFrame:
    # Everything stays a string in bronze; typing happens in silver.
    return (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .option("multiLine", "true")
        .option("escape", '"')
        .csv(path)
    )


def add_ingest_metadata(df: DataFrame, batch_id: str) -> DataFrame:
    return (
        df.withColumn("_source_file", F.input_file_name())
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_ingest_date", F.current_date())
        .withColumn("_batch_id", F.lit(batch_id))
    )


def run(spark: SparkSession, cfg: PipelineConfig, source_path: str | None = None) -> dict:
    batch_id = uuid.uuid4().hex[:12]
    raw = read_landing(spark, source_path or cfg.landing)
    bronze = add_ingest_metadata(normalize_columns(raw), batch_id)

    target = write_table(
        bronze, cfg, "bronze", BRONZE_TABLE, mode="append", partition_by=["_ingest_date"]
    )
    rows = spark.read.format(cfg.table_format).load(target).where(
        F.col("_batch_id") == batch_id
    ).count()
    return {"layer": "bronze", "table": BRONZE_TABLE, "batch_id": batch_id, "rows": rows}
