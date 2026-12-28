from __future__ import annotations

from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from sc_pipeline.quality.rules import ERROR, WARN, Rule

RESULT_SCHEMA = T.StructType(
    [
        T.StructField("run_ts", T.TimestampType()),
        T.StructField("layer", T.StringType()),
        T.StructField("table_name", T.StringType()),
        T.StructField("check_name", T.StringType()),
        T.StructField("severity", T.StringType()),
        T.StructField("total_rows", T.LongType()),
        T.StructField("failed_rows", T.LongType()),
        T.StructField("pass_rate", T.DoubleType()),
        T.StructField("passed", T.BooleanType()),
    ]
)


def _passes(rule: Rule):
    return F.coalesce(F.expr(rule.expression), F.lit(False))


def _failed_names(rules: list[Rule]):
    flags = F.array(*[F.when(~_passes(r), F.lit(r.name)) for r in rules])
    return F.filter(flags, lambda x: x.isNotNull())


def apply_row_rules(df: DataFrame, rules: list[Rule]) -> DataFrame:
    """Add _dq_errors / _dq_warnings arrays with the names of failed rules."""
    errors = [r for r in rules if r.severity == ERROR]
    warns = [r for r in rules if r.severity == WARN]
    empty = F.array().cast("array<string>")
    return df.withColumn("_dq_errors", _failed_names(errors) if errors else empty).withColumn(
        "_dq_warnings", _failed_names(warns) if warns else empty
    )


def split_valid_quarantine(checked: DataFrame) -> tuple[DataFrame, DataFrame]:
    is_valid = F.size("_dq_errors") == 0
    valid = checked.where(is_valid).drop("_dq_errors")
    quarantine = checked.where(~is_valid).withColumn("_quarantined_ts", F.current_timestamp())
    return valid, quarantine


def summarize_rules(
    df: DataFrame, rules: list[Rule], layer: str, table: str, run_ts: datetime | None = None
) -> list[dict]:
    run_ts = run_ts or datetime.now(timezone.utc)
    aggs = [F.count(F.lit(1)).alias("__total")] + [
        F.sum(F.when(_passes(r), 0).otherwise(1)).alias(r.name) for r in rules
    ]
    row = df.agg(*aggs).collect()[0]
    total = int(row["__total"])
    out = []
    for r in rules:
        failed = int(row[r.name] or 0)
        out.append(_result(run_ts, layer, table, r.name, r.severity, total, failed))
    return out


def check_unique(df: DataFrame, keys: list[str], layer: str, table: str) -> dict:
    total = df.count()
    dupes = total - df.dropDuplicates(keys).count()
    return _result(None, layer, table, f"unique_{'_'.join(keys)}", ERROR, total, dupes)


def check_not_empty(df: DataFrame, layer: str, table: str) -> dict:
    total = df.count()
    return _result(None, layer, table, "not_empty", ERROR, total, 0 if total else 1)


def check_referential(
    fact: DataFrame, dim: DataFrame, key: str, layer: str, table: str, dim_name: str
) -> dict:
    total = fact.count()
    orphans = fact.select(key).join(dim.select(key), on=key, how="left_anti").count()
    return _result(None, layer, table, f"fk_{key}_in_{dim_name}", ERROR, total, orphans)


def results_to_df(spark: SparkSession, results: list[dict]) -> DataFrame:
    return spark.createDataFrame(results, schema=RESULT_SCHEMA)


def _result(run_ts, layer, table, name, severity, total, failed) -> dict:
    pass_rate = 1.0 if total == 0 else round(1 - failed / total, 6)
    return {
        "run_ts": run_ts or datetime.now(timezone.utc),
        "layer": layer,
        "table_name": table,
        "check_name": name,
        "severity": severity,
        "total_rows": int(total),
        "failed_rows": int(failed),
        "pass_rate": float(pass_rate),
        "passed": failed == 0,
    }
