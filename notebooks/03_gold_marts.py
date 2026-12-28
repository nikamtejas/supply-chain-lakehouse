# Databricks notebook source
# MAGIC %md
# MAGIC ## 03 - Gold
# MAGIC Builds the star schema (`fact_shipment`, `dim_*`) and KPI tables for Power BI.
# MAGIC Nothing is published if key or referential checks fail.

# COMMAND ----------

# MAGIC %run ./00_setup_adls

# COMMAND ----------

import os, sys

sys.path.insert(0, os.path.abspath("../src"))

from sc_pipeline.config import load_config
from sc_pipeline.gold import marts

cfg = load_config(os.path.abspath("../conf/pipeline.yml"))
result = marts.run(spark, cfg)
print(result)

# COMMAND ----------

display(
    spark.read.format(cfg.table_format)
    .load(cfg.path("gold", "kpi_vendor_monthly"))
    .orderBy("month", "vendor")
)
