# Databricks notebook source
# MAGIC %md
# MAGIC ## 04 - Data quality report
# MAGIC Latest run per check plus the trend over the last 30 days.

# COMMAND ----------

# MAGIC %run ./00_setup_adls

# COMMAND ----------

import os, sys

sys.path.insert(0, os.path.abspath("../src"))

from pyspark.sql import Window, functions as F

from sc_pipeline.config import load_config

cfg = load_config(os.path.abspath("../conf/pipeline.yml"))
dq = spark.read.format(cfg.table_format).load(cfg.path("ops", "dq_results"))

# COMMAND ----------

w = Window.partitionBy("layer", "table_name", "check_name").orderBy(F.col("run_ts").desc())
latest = dq.withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn")
display(latest.orderBy("passed", "severity", "check_name"))

# COMMAND ----------

trend = (
    dq.where(F.col("run_ts") >= F.date_sub(F.current_date(), 30))
    .groupBy(F.to_date("run_ts").alias("run_date"), "check_name")
    .agg(F.min("pass_rate").alias("pass_rate"))
)
display(trend.orderBy("run_date"))
