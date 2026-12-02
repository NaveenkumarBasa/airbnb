# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Ingest ADLS to Landing
# MAGIC
# MAGIC Copies every CSV in ADLS2 `rawfiles/airbnb` into `<landing_path>/<entity>/<entity>_<last-modified>.csv` (default `/Volumes/airbnb_dev/raw/landing`).
# MAGIC A file is copied only when that version (by last-modified time) hasn't landed yet, so Auto Loader in the pipeline sees each new version once.
# MAGIC The SAS token is read from the Databricks secret `<secret_scope>/<secret_key>` (default `adls/rawfiles-sas`).

# COMMAND ----------

# DBTITLE 1,Parameters
dbutils.widgets.text("storage_account", "rawfiles")
dbutils.widgets.text("container", "airbnb")
dbutils.widgets.text("landing_path", "/Volumes/airbnb_dev/raw/landing")
dbutils.widgets.text("secret_scope", "adls")
dbutils.widgets.text("secret_key", "rawfiles-sas")

storage_account = dbutils.widgets.get("storage_account")
container = dbutils.widgets.get("container")
landing_path = dbutils.widgets.get("landing_path").rstrip("/")

sas = dbutils.secrets.get(scope=dbutils.widgets.get("secret_scope"), key=dbutils.widgets.get("secret_key")).lstrip("?")
base_url = f"https://{storage_account}.blob.core.windows.net/{container}"

# COMMAND ----------

# DBTITLE 1,List source files
import requests
import xml.etree.ElementTree as ET
from email.utils import parsedate_to_datetime

blobs, marker = [], ""
while True:
    url = f"{base_url}?restype=container&comp=list&{sas}" + (f"&marker={marker}" if marker else "")
    r = requests.get(url, timeout=60)
    r.raise_for_status()
    root = ET.fromstring(r.content)
    for b in root.iter("Blob"):
        props = b.find("Properties")
        blobs.append({
            "name": b.findtext("Name"),
            "last_modified": parsedate_to_datetime(props.findtext("Last-Modified")),
            "size": int(props.findtext("Content-Length")),
        })
    marker = root.findtext("NextMarker")
    if not marker:
        break

csv_blobs = [b for b in blobs if b["name"].lower().endswith(".csv")]
print(f"Found {len(csv_blobs)} CSV files in {base_url}")

# COMMAND ----------

# DBTITLE 1,Copy new file versions to landing
import os, shutil

results = []
for b in csv_blobs:
    entity = os.path.splitext(os.path.basename(b["name"]))[0].lower()
    version = b["last_modified"].strftime("%Y%m%dT%H%M%SZ")
    target = f"{landing_path}/{entity}/{entity}_{version}.csv"

    if os.path.exists(target) and os.path.getsize(target) == b["size"]:
        results.append((b["name"], target, b["size"], "skipped (already landed)"))
        continue

    os.makedirs(os.path.dirname(target), exist_ok=True)
    try:
        with requests.get(f"{base_url}/{b['name']}?{sas}", stream=True, timeout=600) as r:
            r.raise_for_status()
            with open(target, "wb") as f:
                shutil.copyfileobj(r.raw, f, length=8 * 1024 * 1024)
        size = os.path.getsize(target)
        assert size == b["size"], f"Size mismatch for {b['name']}: source {b['size']} vs target {size}"
    except Exception:
        if os.path.exists(target):
            os.remove(target)
        raise
    results.append((b["name"], target, size, "copied"))

display(spark.createDataFrame(results, "source STRING, target STRING, bytes LONG, status STRING"))
