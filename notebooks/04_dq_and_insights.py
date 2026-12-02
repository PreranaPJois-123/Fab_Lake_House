# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Data-quality report and analyst queries
# MAGIC Runs every query in `sql/gold_insights.sql` against this catalog.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

from fablake.pipeline import load_sql, render_sql

queries = load_sql(os.path.abspath("../sql/gold_insights.sql"))
for name, stmt in queries:
    print(f"--- {name}")
    display(spark.sql(render_sql(storage, stmt)))

# COMMAND ----------

# MAGIC %md ### Reconciliation history

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {catalog}.ops.reconciliation ORDER BY checked_at DESC"))
