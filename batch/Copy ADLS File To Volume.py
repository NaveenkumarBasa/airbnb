# Databricks notebook source
# DBTITLE 1,ADLS to Volume Copy
# MAGIC %md
# MAGIC # Copy ADLS2 File to Volume
# MAGIC
# MAGIC Copies a file from Azure Data Lake Storage Gen2 into a Unity Catalog volume over HTTPS using a SAS token.
# MAGIC The SAS token is read from the Databricks secret `adls/rawfiles-sas` (never hard-code it).
# MAGIC
# MAGIC This is the script used to copy `reviews.csv` from `rawfiles/airbnb` to `/Volumes/airbnb_db/default/raw_files/reviews/`.

# COMMAND ----------

# DBTITLE 1,Parameters
dbutils.widgets.text("storage_account", "rawfiles")
dbutils.widgets.text("container", "airbnb")
dbutils.widgets.text("source_path", "reviews.csv")
dbutils.widgets.text("target_file", "/Volumes/airbnb_db/default/raw_files/reviews/reviews.csv")

storage_account = dbutils.widgets.get("storage_account")
container = dbutils.widgets.get("container")
source_path = dbutils.widgets.get("source_path").lstrip("/")
target_file = dbutils.widgets.get("target_file")

sas = dbutils.secrets.get(scope="adls", key="rawfiles-sas").lstrip("?")

# COMMAND ----------

# DBTITLE 1,Copy file from ADLS2
import os, shutil, requests

source_url = f"https://{storage_account}.blob.core.windows.net/{container}/{source_path}"
os.makedirs(os.path.dirname(target_file), exist_ok=True)

with requests.get(f"{source_url}?{sas}", stream=True, timeout=600) as r:
    r.raise_for_status()
    source_size = int(r.headers.get("Content-Length", -1))
    with open(target_file, "wb") as f:
        shutil.copyfileobj(r.raw, f, length=8 * 1024 * 1024)

target_size = os.path.getsize(target_file)
assert source_size in (-1, target_size), f"Size mismatch: source {source_size} vs target {target_size}"

print(f"Source: {source_url} ({source_size} bytes)")
print(f"Target: {target_file} ({target_size} bytes)")
display(dbutils.fs.ls(os.path.dirname(target_file)))

# COMMAND ----------

dbutils.secrets.list("adls")