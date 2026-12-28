# Databricks notebook source
# MAGIC %md
# MAGIC ## 01 - Bronze ingest
# MAGIC Loads new CSV drops from `landing/shipments` into `bronze/shipments_raw` (append, all columns as string).

# COMMAND ----------

# MAGIC %run ./00_setup_adls

# COMMAND ----------

import os, sys

sys.path.insert(0, os.path.abspath("../src"))

from sc_pipeline.bronze import ingest
from sc_pipeline.config import load_config

cfg = load_config(os.path.abspath("../conf/pipeline.yml"))
result = ingest.run(spark, cfg)
print(result)

# COMMAND ----------

display(spark.read.format(cfg.table_format).load(cfg.path("bronze", "shipments_raw")).limit(20))
