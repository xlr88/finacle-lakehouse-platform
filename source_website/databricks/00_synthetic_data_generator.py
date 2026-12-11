# Databricks notebook source
# MAGIC %md
# MAGIC # 00_synthetic_data_generator (config-driven)
# MAGIC
# MAGIC Runs at **05:30 IST** from the Databricks Job (later ADF).
# MAGIC 1. Reads the control file the website writes: `finacle-raw/_control/simulator_config.json`
# MAGIC 2. `enabled = false` → exits with `SKIPPED` (no files, nothing for Bronze)
# MAGIC 3. `enabled = true`  → generates the day with the **same `datagen` package** the website uses,
# MAGIC    lands manifest → customers → accounts → transactions in `finacle-raw`, with the immutability guard.
# MAGIC
# MAGIC `datagen` is stdlib-only, so nothing needs installing on serverless.

# COMMAND ----------

# Cell 1 — Widgets
dbutils.widgets.text("processing_date", "")          # blank -> yesterday (IST)
dbutils.widgets.text("storage_account", "finacledataadls")
dbutils.widgets.text("raw_container", "finacle-raw")
dbutils.widgets.text("datagen_path", "")             # repo root that contains datagen/ ; blank -> parent of this folder
dbutils.widgets.dropdown("ignore_control_file", "false", ["false", "true"])
print("✅ Widgets initialised")

# COMMAND ----------

# Cell 2 — Import the shared datagen package
import json
import os
import sys
from datetime import date, datetime, timedelta, timezone

datagen_path = dbutils.widgets.get("datagen_path").strip() or os.path.abspath(os.path.join(os.getcwd(), ".."))
if datagen_path not in sys.path:
    sys.path.insert(0, datagen_path)

import datagen
from datagen import build_day, default_config, from_json
from datagen.config import CONTROL_PATH

print(f"datagen {datagen.__version__} imported from {datagen_path}")

# COMMAND ----------

# Cell 3 — Config: processing_date + control file
IST = timezone(timedelta(hours=5, minutes=30))
raw_date = dbutils.widgets.get("processing_date").strip()
processing_date = (date.fromisoformat(raw_date) if raw_date
                   else datetime.now(IST).date() - timedelta(days=1))

storage_account = dbutils.widgets.get("storage_account")
raw_container = dbutils.widgets.get("raw_container")
raw_root = f"abfss://{raw_container}@{storage_account}.dfs.core.windows.net/"
control_uri = raw_root + CONTROL_PATH

control_source = "defaults"
cfg = default_config()
if dbutils.widgets.get("ignore_control_file") == "false":
    try:
        cfg = from_json(dbutils.fs.head(control_uri, 1_000_000))
        control_source = control_uri
    except Exception as exc:  # file missing -> defaults (normal_day)
        print(f"⚠️  No readable control file ({type(exc).__name__}) -> using defaults (normal_day)")

print(f"processing_date : {processing_date}")
print(f"control source  : {control_source}")
print(f"enabled         : {cfg['enabled']}")
print(f"preset          : {cfg['preset']}")

# COMMAND ----------

# Cell 4 — Skip if generation is switched off
if not cfg["enabled"]:
    summary = {"processing_date": processing_date.isoformat(), "status": "SKIPPED",
               "reason": "enabled = false in control file", "control_source": control_source}
    print(json.dumps(summary, indent=2))
    dbutils.jobs.taskValues.set(key="status", value="SKIPPED")
    dbutils.notebook.exit(json.dumps(summary))

# COMMAND ----------

# Cell 5 — Generate the day (pure Python, same code as the website)
day = build_day(processing_date, cfg["batch"], cfg["preset"])
counts = day.manifest["counts"]
print(f"base_rows         : {counts['base_rows']}")
print(f"data_rows_written : {counts['data_rows_written']}")
print(f"transaction_files : {counts['transaction_files']}")
print(f"expected          : {json.dumps(day.manifest['expected'])}")

# COMMAND ----------

# Cell 6 — Land files in finacle-raw (immutability guard per dataset folder)
def folder_has_files(uri: str) -> bool:
    try:
        return any(not f.name.endswith("/") for f in dbutils.fs.ls(uri))
    except Exception:
        return False


report = []
folders = day.dataset_folders()
groups = [("manifest", [day.manifest_file]), ("customers", [day.customers_file]),
          ("accounts", [day.accounts_file]), ("transactions", day.transaction_files)]   # transactions last

for name, files in groups:
    folder_uri = raw_root + folders[name]
    if not files:
        report.append((name, "NOT_WRITTEN", "file_mode = missing"))
        continue
    if folder_has_files(folder_uri):
        report.append((name, "SKIPPED", "raw is immutable - folder already has files"))
        continue
    for path, text in files:
        dbutils.fs.put(raw_root + path, text, overwrite=False)
    report.append((name, "UPLOADED", f"{len(files)} file(s) -> {folder_uri}"))

for r in report:
    print(f"{r[0]:<13} {r[1]:<12} {r[2]}")

# COMMAND ----------

# Cell 7 — Summary & exit (ADF / Job reads this)
summary = {
    "processing_date": processing_date.isoformat(),
    "status": "SUCCESS",
    "preset": cfg["preset"],
    "control_source": control_source,
    "rows_generated": counts["data_rows_written"],
    "transaction_files": counts["transaction_files"],
    "expected": day.manifest["expected"],
    "landing": {name: status for name, status, _ in report},
}
print(json.dumps(summary, indent=2))
dbutils.jobs.taskValues.set(key="status", value="SUCCESS")
dbutils.jobs.taskValues.set(key="rows_generated", value=counts["data_rows_written"])
dbutils.notebook.exit(json.dumps(summary))