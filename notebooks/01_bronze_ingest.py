# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: raw ingest
# MAGIC Loads new landing files into `bronze.*` Delta tables, append-only, with
# MAGIC `_source_file`, `_ingested_at` and `_batch_id` lineage columns.
# MAGIC Files already listed in `bronze._ingest_manifest` are skipped, so re-runs are safe.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

summary = run(cfg, ["bronze"], spark=spark, run_id=run_id)
display(spark.createDataFrame(summary["bronze"]))

# COMMAND ----------

display(spark.table(f"{catalog}.bronze._ingest_manifest").orderBy("source", "file_name"))
