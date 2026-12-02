# Databricks notebook source
# MAGIC %md
# MAGIC Shared setup, pulled into the other notebooks with `%run ./_common`.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from fablake.config import PipelineConfig
from fablake.pipeline import run
from fablake.storage import Storage

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("run_id", "")
catalog = dbutils.widgets.get("catalog")

cfg = PipelineConfig(
    landing_path=f"/Volumes/{catalog}/landing/raw/fab",
    storage_mode="catalog",
    catalog=catalog,
    table_format="delta",
    use_cache=False,  # serverless compute does not support DataFrame.cache()
)
storage = Storage(spark, cfg)
run_id = dbutils.widgets.get("run_id") or None
