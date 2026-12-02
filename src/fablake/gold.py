"""Gold layer: business-ready tables for yield engineering and tool health.

* ``wafer_yield``         one row per tested wafer with product and yield
* ``product_daily_yield`` die-weighted yield per product per lot-start day
* ``tool_daily_yield``    yield of wafers each tool processed, compared with its
                          peer tools of the same type that day (commonality analysis)
* ``sensor_spc``          statistical process control per tool/sensor/day: control
                          limits from a baseline window, daily mean, sigma shift,
                          out-of-control flag, rolling 3-day mean
* ``lot_summary``         lot cycle time, percentile rank within product, lot yield
* ``tool_health``         one row per tool with a status (OK / WATCH / ALERT /
                          NO_DATA) and a plain-language recommendation
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .config import PipelineConfig
from .storage import Storage

log = logging.getLogger(__name__)
SENSORS = ["temperature_c", "pressure_torr", "rf_power_w", "gas_flow_sccm"]


def _div(a: str, b: str):
    """Null-safe division (ANSI mode raises on divide-by-zero)."""
    return F.expr(f"try_divide({a}, {b})")


def wafer_yield(tests: DataFrame, lots: DataFrame) -> DataFrame:
    return tests.join(lots.select("lot_id", "product_id"), "lot_id", "left").select(
        "wafer_id", "lot_id", "product_id", F.to_date("test_ts").alias("test_date"),
        "total_die", "good_die", _div("good_die", "total_die").alias("yield"))


def product_daily_yield(wy: DataFrame, lots: DataFrame) -> DataFrame:
    return (
        wy.join(lots.select("lot_id", F.to_date("start_ts").alias("lot_start_date")), "lot_id")
        .groupBy("lot_start_date", "product_id")
        .agg(F.countDistinct("lot_id").alias("lots"), F.count("*").alias("wafers"),
             F.sum("good_die").alias("good_die"), F.sum("total_die").alias("total_die"))
        .withColumn("yield", _div("good_die", "total_die"))
    )


def _exposure(events: DataFrame, tools: DataFrame, wy: DataFrame) -> DataFrame:
    """Which tool processed which wafer, joined to that wafer's final yield."""
    return (
        events.select("wafer_id", "tool_id", F.to_date("event_ts").alias("process_date"))
        .dropDuplicates(["wafer_id", "tool_id"])
        .join(tools.select("tool_id", "tool_type"), "tool_id")
        .join(wy.select("wafer_id", "yield"), "wafer_id")
    )


def _peer_compare(df: DataFrame, part: list[str]) -> DataFrame:
    """Compare each tool with the other tools of its type (self excluded)."""
    w = Window.partitionBy(*part)
    return (
        df.withColumn("_type_sum", F.sum("yield_sum").over(w))
        .withColumn("_type_n", F.sum("wafers").over(w))
        .withColumn("avg_yield", _div("yield_sum", "wafers"))
        .withColumn("peer_avg_yield", F.expr("try_divide(_type_sum - yield_sum, _type_n - wafers)"))
        .withColumn("yield_delta_pp", F.round((F.col("avg_yield") - F.col("peer_avg_yield")) * 100, 2))
        .drop("_type_sum", "_type_n")
    )


def tool_daily_yield(expo: DataFrame) -> DataFrame:
    daily = expo.groupBy("process_date", "tool_type", "tool_id").agg(
        F.count("*").alias("wafers"), F.sum("yield").alias("yield_sum"))
    out = _peer_compare(daily, ["process_date", "tool_type"])
    rank_w = Window.partitionBy("process_date", "tool_type").orderBy(F.col("avg_yield").asc())
    return out.withColumn("rank_worst_in_type", F.rank().over(rank_w)).drop("yield_sum")


def sensor_spc(events: DataFrame, baseline_dates: list, cfg: PipelineConfig) -> DataFrame:
    stack = ", ".join(f"'{s}', {s}" for s in SENSORS)
    long = events.select(
        "tool_id", F.to_date("event_ts").alias("process_date"),
        F.expr(f"stack({len(SENSORS)}, {stack}) AS (parameter, value)"))
    base = (
        long.filter(F.col("process_date").isin(baseline_dates))
        .groupBy("tool_id", "parameter")
        .agg(F.avg("value").alias("baseline_mean"), F.stddev_samp("value").alias("baseline_std"),
             F.count("*").alias("baseline_n"))
        .withColumn("ucl", F.col("baseline_mean") + cfg.spc_sigma * F.col("baseline_std"))
        .withColumn("lcl", F.col("baseline_mean") - cfg.spc_sigma * F.col("baseline_std"))
    )
    beyond = (F.col("value") > F.col("ucl")) | (F.col("value") < F.col("lcl"))
    daily = (
        long.join(base, ["tool_id", "parameter"])
        .groupBy("tool_id", "parameter", "process_date", "baseline_mean", "baseline_std", "ucl", "lcl")
        .agg(F.avg("value").alias("daily_mean"), F.count("*").alias("n"),
             F.sum(F.when(beyond, 1).otherwise(0)).alias("ooc_count"))
        .withColumn("ooc_rate", _div("ooc_count", "n"))
        .withColumn("shift_sigma", F.round(_div("daily_mean - baseline_mean", "baseline_std"), 2))
        .withColumn("is_baseline", F.col("process_date").isin(baseline_dates))
    )
    roll = Window.partitionBy("tool_id", "parameter").orderBy("process_date").rowsBetween(-2, 0)
    mean_out = (F.col("daily_mean") > F.col("ucl")) | (F.col("daily_mean") < F.col("lcl"))
    rate_out = (F.col("ooc_count") >= cfg.spc_min_ooc_count) & (F.col("ooc_rate") > cfg.spc_ooc_rate)
    return (
        daily.withColumn("rolling_3d_mean", F.avg("daily_mean").over(roll))
        .withColumn("out_of_control", ~F.col("is_baseline") & (mean_out | rate_out))
    )


def lot_summary(lots: DataFrame, wy: DataFrame) -> DataFrame:
    lot_y = wy.groupBy("lot_id").agg(
        F.count("*").alias("wafers_tested"), F.sum("good_die").alias("good_die"),
        F.sum("total_die").alias("total_die"))
    w = Window.partitionBy("product_id").orderBy("cycle_time_h")
    return (
        lots.filter(F.col("end_ts").isNotNull())
        .select("lot_id", "product_id", "priority", "start_ts", "end_ts",
                F.round((F.unix_timestamp("end_ts") - F.unix_timestamp("start_ts")) / 3600, 2)
                .alias("cycle_time_h"))
        .join(lot_y, "lot_id", "left")
        .withColumn("lot_yield", _div("good_die", "total_die"))
        .withColumn("cycle_time_pct_rank", F.round(F.percent_rank().over(w), 3))
        .withColumn("is_slow_lot", F.col("cycle_time_pct_rank") >= 0.95)
    )


def tool_health(tools: DataFrame, expo: DataFrame, spc: DataFrame, window_dates: list,
                cfg: PipelineConfig) -> DataFrame:
    win = expo.filter(F.col("process_date").isin(window_dates))
    ooc = (
        spc.filter(F.col("process_date").isin(window_dates) & F.col("out_of_control"))
        .groupBy("tool_id")
        .agg(F.array_sort(F.collect_set("parameter")).alias("ooc_parameters"),
             F.max(F.abs("shift_sigma")).alias("max_abs_shift_sigma"))
    )

    def _yield(df: DataFrame, suffix: str = "") -> DataFrame:
        agg = df.groupBy("tool_type", "tool_id").agg(
            F.count("*").alias("wafers"), F.sum("yield").alias("yield_sum"))
        out = _peer_compare(agg, ["tool_type"]).select(
            "tool_id", "wafers", "avg_yield", "peer_avg_yield", "yield_delta_pp")
        return out if not suffix else out.select(
            "tool_id", F.col("yield_delta_pp").alias(f"yield_delta_pp{suffix}"))

    # Confounding control: a healthy tool can look bad just because it received many
    # wafers that an alarmed tool had already damaged. For each tool, also measure
    # yield on wafers that never passed through an SPC-alarmed tool.
    exposed = (
        win.join(ooc.select("tool_id"), "tool_id").select("wafer_id").distinct()
        .withColumn("_via_alarmed", F.lit(1))
    )
    tagged = win.join(exposed, "wafer_id", "left").fillna(0, ["_via_alarmed"])
    share = tagged.groupBy("tool_id").agg(
        F.round(F.avg("_via_alarmed"), 3).alias("share_wafers_via_alarmed_tools"))
    y = (
        _yield(win)
        .join(_yield(tagged.filter(F.col("_via_alarmed") == 0), "_adjusted"), "tool_id", "left")
        .join(share, "tool_id", "left")
    )

    t = tools.select("tool_id", "tool_type", "fab_area", "status").join(y, "tool_id", "left").join(
        ooc, "tool_id", "left")
    has_ooc = F.coalesce(F.size("ooc_parameters") > 0, F.lit(False))
    # Alarmed tools are judged on raw yield; everyone else on confounding-adjusted yield.
    judged = F.when(has_ooc, F.col("yield_delta_pp")).otherwise(
        F.coalesce(F.col("yield_delta_pp_adjusted"), F.col("yield_delta_pp")))
    low_yield = F.coalesce(judged <= cfg.yield_alert_pp, F.lit(False))
    status = (
        F.when(F.col("wafers").isNull(), "NO_DATA")
        .when(has_ooc & low_yield, "ALERT")
        .when(has_ooc | low_yield, "WATCH")
        .otherwise("OK")
    )
    rec = (
        F.when(F.col("health_status") == "ALERT", F.format_string(
            "Hold tool and inspect: %s out of control (max shift %.1f sigma); "
            "yield %.2f pp vs peer tools", F.array_join("ooc_parameters", ", "),
            F.col("max_abs_shift_sigma"), F.col("yield_delta_pp")))
        .when((F.col("health_status") == "WATCH") & has_ooc, F.format_string(
            "Monitor: %s out of control, yield not yet affected", F.array_join("ooc_parameters", ", ")))
        .when(F.col("health_status") == "WATCH", F.format_string(
            "Investigate yield: %.2f pp vs peer tools (excluding wafers from alarmed tools), "
            "sensors in control", F.coalesce(F.col("yield_delta_pp_adjusted"), F.col("yield_delta_pp"))))
        .when(F.col("health_status") == "NO_DATA", F.lit("No wafers processed in window"))
        .otherwise(F.lit("No action"))
    )
    return (
        t.withColumn("health_status", status)
        .withColumn("recommendation", rec)
        .withColumn("window_start", F.lit(min(window_dates)))
        .withColumn("window_end", F.lit(max(window_dates)))
    )


def run_gold(storage: Storage, cfg: PipelineConfig) -> dict:
    events = storage.read("silver", "process_events")
    tests = storage.read("silver", "wafer_tests")
    lots = storage.read("silver", "lots")
    tools = storage.read("silver", "tools")

    dates = sorted(r["d"] for r in events.select(F.to_date("event_ts").alias("d")).distinct().collect())
    if len(dates) <= cfg.spc_baseline_days:
        raise ValueError(f"need more than {cfg.spc_baseline_days} days of events for SPC, got {len(dates)}")
    baseline_dates = dates[: cfg.spc_baseline_days]
    window_dates = dates[-cfg.health_window_days:]

    wy = wafer_yield(tests, lots)
    storage.write(wy, "gold", "wafer_yield")
    wy = storage.read("gold", "wafer_yield")
    expo = _exposure(events, tools, wy)

    spc = sensor_spc(events, baseline_dates, cfg)
    storage.write(spc, "gold", "sensor_spc")
    spc = storage.read("gold", "sensor_spc")

    outputs = {
        "product_daily_yield": product_daily_yield(wy, lots),
        "tool_daily_yield": tool_daily_yield(expo),
        "lot_summary": lot_summary(lots, wy),
        "tool_health": tool_health(tools, expo, spc, window_dates, cfg),
    }
    for name, df in outputs.items():
        storage.write(df, "gold", name)

    health = storage.read("gold", "tool_health").groupBy("health_status").count().collect()
    summary = {
        "baseline_dates": [str(d) for d in baseline_dates],
        "health_window": [str(d) for d in window_dates],
        "tool_status_counts": {r["health_status"]: r["count"] for r in health},
        "alerts": [r.asDict() for r in storage.read("gold", "tool_health")
                   .filter(F.col("health_status").isin("ALERT", "WATCH"))
                   .select("tool_id", "health_status", "recommendation").collect()],
    }
    log.info("gold summary: %s", summary)
    return summary
