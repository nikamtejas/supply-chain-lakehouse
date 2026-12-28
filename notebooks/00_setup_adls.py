# Databricks notebook source
# MAGIC %md
# MAGIC ## 00 - ADLS access
# MAGIC Connects the cluster to Azure Data Lake Storage Gen2 with a service principal.
# MAGIC Client id, tenant and secret live in the secret scope `sc-kv` (backed by Azure Key Vault).
# MAGIC With Unity Catalog and an external location this notebook is not needed.

# COMMAND ----------

dbutils.widgets.text("storage_account", "sclakehousedev")
dbutils.widgets.text("secret_scope", "sc-kv")

account = dbutils.widgets.get("storage_account")
scope = dbutils.widgets.get("secret_scope")

# COMMAND ----------

host = f"{account}.dfs.core.windows.net"
tenant_id = dbutils.secrets.get(scope, "sp-tenant-id")

spark.conf.set(f"fs.azure.account.auth.type.{host}", "OAuth")
spark.conf.set(
    f"fs.azure.account.oauth.provider.type.{host}",
    "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
)
spark.conf.set(f"fs.azure.account.oauth2.client.id.{host}", dbutils.secrets.get(scope, "sp-client-id"))
spark.conf.set(f"fs.azure.account.oauth2.client.secret.{host}", dbutils.secrets.get(scope, "sp-client-secret"))
spark.conf.set(
    f"fs.azure.account.oauth2.client.endpoint.{host}",
    f"https://login.microsoftonline.com/{tenant_id}/oauth2/token",
)

# COMMAND ----------

display(dbutils.fs.ls(f"abfss://lakehouse@{host}/landing/shipments"))
