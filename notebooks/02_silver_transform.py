# Databricks notebook source
# MAGIC %md
# MAGIC ## 02 - Silver
# MAGIC Deduplicates, types and validates shipment lines. Rows failing an `error` rule go to
# MAGIC `silver/shipments_quarantine`; rule results are appended to `ops/dq_results`.

# COMMAND ----------

# MAGIC %run ./00_setup_adls

# COMMAND ----------

import os, sys

sys.path.insert(0, os.path.abspath("../src"))

from sc_pipeline.config import load_config
from sc_pipeline.silver import transform

cfg = load_config(os.path.abspath("../conf/pipeline.yml"))
result = transform.run(spark, cfg)
print(result)

# COMMAND ----------

# MAGIC %md Quarantined rows and the rules they broke

# COMMAND ----------

q = spark.read.format(cfg.table_format).load(cfg.path("silver", "shipments_quarantine"))
display(q.select("shipment_id", "vendor", "country", "line_item_quantity", "_dq_errors"))
