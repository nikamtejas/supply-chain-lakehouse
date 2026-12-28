from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from sc_pipeline.config import PipelineConfig


def read_table(spark: SparkSession, cfg: PipelineConfig, layer: str, table: str) -> DataFrame:
    return spark.read.format(cfg.table_format).load(cfg.path(layer, table))


def write_table(
    df: DataFrame,
    cfg: PipelineConfig,
    layer: str,
    table: str,
    mode: str = "overwrite",
    partition_by: list[str] | None = None,
) -> str:
    target = cfg.path(layer, table)
    writer = df.write.format(cfg.table_format).mode(mode)
    if cfg.table_format == "delta" and mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(target)
    return target
