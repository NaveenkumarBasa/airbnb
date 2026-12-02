# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Setup Catalog
# MAGIC
# MAGIC Creates the environment catalog (`airbnb_dev_<user>`, `airbnb_qa` or `airbnb`), the `raw` / `bronze` / `silver` / `gold` schemas and the `raw.landing` volume used by the streaming pipeline. Safe to re-run.

# COMMAND ----------

dbutils.widgets.text("catalog", "airbnb_dev")
dbutils.widgets.text("managed_location", "abfss://unity-catalog-storage@dbstorageds6suvlpd7xuy.dfs.core.windows.net/7405611138208346")

catalog = dbutils.widgets.get("catalog")
managed_location = dbutils.widgets.get("managed_location")

# COMMAND ----------

spark.sql(f"""
CREATE CATALOG IF NOT EXISTS `{catalog}`
MANAGED LOCATION '{managed_location}'
COMMENT 'Airbnb medallion (streaming) sourced from ADLS2 rawfiles/airbnb'
""")

for schema in ["raw", "bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")

spark.sql(f"""
CREATE VOLUME IF NOT EXISTS `{catalog}`.raw.landing
COMMENT 'Landing zone for files copied from ADLS2 rawfiles/airbnb'
""")
