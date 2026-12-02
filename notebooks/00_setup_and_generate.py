# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup and sample data
# MAGIC Creates the Unity Catalog schemas and a landing volume, then writes one week of
# MAGIC synthetic fab data (with known, injected defects) into the volume.
# MAGIC
# MAGIC On **Databricks Free Edition** keep `catalog = workspace` (the default catalog there).

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("days", "7")
dbutils.widgets.text("lots_per_day", "30")
dbutils.widgets.text("seed", "42")

catalog = dbutils.widgets.get("catalog")
landing = f"/Volumes/{catalog}/landing/raw/fab"

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from fablake.generate import GenConfig, generate

# COMMAND ----------

for schema in ["landing", "bronze", "silver", "quarantine", "gold", "ops"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.landing.raw")
os.makedirs(landing, exist_ok=True)

# COMMAND ----------

manifest = generate(landing, GenConfig(days=int(dbutils.widgets.get("days")),
                                       lots_per_day=int(dbutils.widgets.get("lots_per_day")),
                                       seed=int(dbutils.widgets.get("seed"))))
display(spark.createDataFrame(
    [(k, v["landing_rows"], v["defect_rows"], v["duplicates"], v["expected_silver_rows"])
     for k, v in manifest.items() if k != "config"],
    "entity string, landing_rows long, injected_defects long, injected_duplicates long, expected_silver_rows long"))
