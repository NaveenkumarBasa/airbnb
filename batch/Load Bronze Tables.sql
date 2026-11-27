-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Load Bronze Tables
-- MAGIC
-- MAGIC Loads the raw Airbnb CSVs from `/Volumes/airbnb_db/default/raw_files/<name>/` into bronze Delta tables in `airbnb_db.default`.
-- MAGIC All columns are kept as strings (raw), plus `_source_file` and `_ingested_at` audit columns. Re-running fully reloads each table.

-- COMMAND ----------

-- DBTITLE 1,bronze_listings
CREATE OR REPLACE TABLE airbnb_db.default.bronze_listings
COMMENT 'Bronze: raw listings.csv from /Volumes/airbnb_db/default/raw_files/listings/'
AS SELECT
  *,
  _metadata.file_path AS _source_file,
  current_timestamp() AS _ingested_at
FROM read_files(
  '/Volumes/airbnb_db/default/raw_files/listings/',
  format => 'csv',
  header => true,
  multiLine => true,
  escape => '"',
  inferColumnTypes => false
);

-- COMMAND ----------

-- DBTITLE 1,bronze_calendar
CREATE OR REPLACE TABLE airbnb_db.default.bronze_calendar
COMMENT 'Bronze: raw calendar.csv from /Volumes/airbnb_db/default/raw_files/calendar/'
AS SELECT
  *,
  _metadata.file_path AS _source_file,
  current_timestamp() AS _ingested_at
FROM read_files(
  '/Volumes/airbnb_db/default/raw_files/calendar/',
  format => 'csv',
  header => true,
  multiLine => true,
  escape => '"',
  inferColumnTypes => false
);

-- COMMAND ----------

-- DBTITLE 1,bronze_reviews
CREATE OR REPLACE TABLE airbnb_db.default.bronze_reviews
COMMENT 'Bronze: raw reviews.csv from /Volumes/airbnb_db/default/raw_files/reviews/'
AS SELECT
  *,
  _metadata.file_path AS _source_file,
  current_timestamp() AS _ingested_at
FROM read_files(
  '/Volumes/airbnb_db/default/raw_files/reviews/',
  format => 'csv',
  header => true,
  multiLine => true,
  escape => '"',
  inferColumnTypes => false
);

-- COMMAND ----------

-- DBTITLE 1,bronze_neighbourhoods
CREATE OR REPLACE TABLE airbnb_db.default.bronze_neighbourhoods
COMMENT 'Bronze: raw neighbourhoods.csv from /Volumes/airbnb_db/default/raw_files/neighbourhoods/'
AS SELECT
  *,
  _metadata.file_path AS _source_file,
  current_timestamp() AS _ingested_at
FROM read_files(
  '/Volumes/airbnb_db/default/raw_files/neighbourhoods/',
  format => 'csv',
  header => true,
  multiLine => true,
  escape => '"',
  inferColumnTypes => false
);

-- COMMAND ----------

-- DBTITLE 1,Row counts
SELECT 'bronze_listings' AS table_name, count(*) AS row_count FROM airbnb_db.default.bronze_listings
UNION ALL SELECT 'bronze_calendar', count(*) FROM airbnb_db.default.bronze_calendar
UNION ALL SELECT 'bronze_reviews', count(*) FROM airbnb_db.default.bronze_reviews
UNION ALL SELECT 'bronze_neighbourhoods', count(*) FROM airbnb_db.default.bronze_neighbourhoods;