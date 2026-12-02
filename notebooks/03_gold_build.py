# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold: yield, SPC and tool health
# MAGIC Builds the business tables and prints the tool-health board.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

summary = run(cfg, ["gold"], spark=spark, run_id=run_id)
print(summary["gold"]["tool_status_counts"])

# COMMAND ----------

display(spark.table(f"{catalog}.gold.tool_health")
        .orderBy("health_status", "yield_delta_pp")
        .select("tool_id", "tool_type", "health_status", "yield_delta_pp", "yield_delta_pp_adjusted",
                "ooc_parameters", "recommendation"))

# COMMAND ----------

# MAGIC %md ### SPC chart data: ETCH-02 chamber temperature vs control limits

# COMMAND ----------

display(spark.table(f"{catalog}.gold.sensor_spc")
        .filter("tool_id = 'ETCH-02' AND parameter = 'temperature_c'")
        .orderBy("process_date")
        .select("process_date", "daily_mean", "ucl", "lcl", "baseline_mean", "shift_sigma", "out_of_control"))
