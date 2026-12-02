# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: type, validate, de-duplicate, reconcile
# MAGIC Bad rows go to `quarantine.*` along with the rules they broke. The run fails if
# MAGIC bronze rows ≠ silver + quarantined + duplicates removed.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

summary = run(cfg, ["silver"], spark=spark, run_id=run_id)
display(spark.createDataFrame(
    [{k: v for k, v in r.items() if k != "failed_rules"} for r in summary["silver"]]))

# COMMAND ----------

# MAGIC %md ### Rejected rows by reason

# COMMAND ----------

display(spark.sql(f"""
  SELECT reason, COUNT(*) AS rows
  FROM {catalog}.quarantine.process_events
  LATERAL VIEW EXPLODE(dq_failed_rules) r AS reason
  GROUP BY reason ORDER BY rows DESC"""))

# COMMAND ----------

# Delta keeps every version, so a bad load can be inspected or rolled back.
display(spark.sql(f"DESCRIBE HISTORY {catalog}.silver.process_events").select(
    "version", "timestamp", "operation", "operationMetrics"))
