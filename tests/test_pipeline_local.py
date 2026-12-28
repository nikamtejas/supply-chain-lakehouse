import shutil

from sc_pipeline.bronze import ingest
from sc_pipeline.gold import marts
from sc_pipeline.silver import transform


def test_end_to_end_parquet(spark, local_cfg, sample_csv):
    shutil.copy(sample_csv, local_cfg.landing)
    assert ingest.run(spark, local_cfg)["rows"] == 302
    silver = transform.run(spark, local_cfg)
    assert silver["quarantined"] == 4
    gold = marts.run(spark, local_cfg)
    assert gold["rows_fact"] == silver["rows"]

    dq = spark.read.parquet(local_cfg.path("ops", "dq_results"))
    assert dq.where("layer = 'gold' AND NOT passed").count() == 0
