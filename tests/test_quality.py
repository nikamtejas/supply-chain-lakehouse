from sc_pipeline.quality.checks import (
    apply_row_rules,
    check_referential,
    check_unique,
    split_valid_quarantine,
    summarize_rules,
)
from sc_pipeline.quality.rules import ERROR, WARN, Rule

RULES = [
    Rule("qty_positive", "qty > 0", ERROR),
    Rule("price_known", "price IS NOT NULL", WARN),
]


def test_null_counts_as_failure(spark):
    df = spark.createDataFrame([(1, 5, 1.0), (2, None, 2.0), (3, 4, None)], "id int, qty int, price double")
    checked = apply_row_rules(df, RULES)
    valid, quarantine = split_valid_quarantine(checked)
    assert [r.id for r in quarantine.collect()] == [2]
    assert valid.count() == 2

    summary = {r["check_name"]: r for r in summarize_rules(df, RULES, "test", "t")}
    assert summary["qty_positive"]["failed_rows"] == 1
    assert summary["price_known"]["failed_rows"] == 1
    assert not summary["qty_positive"]["passed"]


def test_unique_and_referential(spark):
    fact = spark.createDataFrame([(1, 10), (2, 10), (2, 99)], "id int, dim_key int")
    dim = spark.createDataFrame([(10,)], "dim_key int")
    assert check_unique(fact, ["id"], "gold", "f")["failed_rows"] == 1
    assert check_referential(fact, dim, "dim_key", "gold", "f", "d")["failed_rows"] == 1
