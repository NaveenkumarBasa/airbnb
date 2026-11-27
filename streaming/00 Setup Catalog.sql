-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 00 Setup Catalog
-- MAGIC
-- MAGIC Creates the `airbnb` catalog, the `raw` / `bronze` / `silver` schemas and the `raw.landing` volume used by the streaming pipeline. Safe to re-run.

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS airbnb
MANAGED LOCATION 'abfss://unity-catalog-storage@dbstorageds6suvlpd7xuy.dfs.core.windows.net/7405611138208346'
COMMENT 'Airbnb medallion (streaming) sourced from ADLS2 rawfiles/airbnb';

CREATE SCHEMA IF NOT EXISTS airbnb.raw;
CREATE SCHEMA IF NOT EXISTS airbnb.bronze;
CREATE SCHEMA IF NOT EXISTS airbnb.silver;

CREATE VOLUME IF NOT EXISTS airbnb.raw.landing
COMMENT 'Landing zone for files copied from ADLS2 rawfiles/airbnb';
