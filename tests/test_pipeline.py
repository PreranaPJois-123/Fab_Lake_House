"""End-to-end checks against a full pipeline run on generated data."""

import csv
import os

import pytest
from pyspark.sql import functions as F

from fablake.pipeline import load_sql, render_sql

ENTITIES = ["tools", "lots", "process_events", "wafer_tests"]


def _silver(run, entity):
    return next(s for s in run["summary"]["silver"] if s["entity"] == entity)


def test_run_succeeds(pipeline_run):
    assert pipeline_run["summary"]["status"] == "SUCCEEDED"


@pytest.mark.parametrize("entity", ENTITIES)
def test_bronze_lands_every_row(pipeline_run, entity):
    st, m = pipeline_run["storage"], pipeline_run["manifest"]
    assert st.read("bronze", entity).count() == m[entity]["landing_rows"]


@pytest.mark.parametrize("entity", ENTITIES)
def test_reconciles(pipeline_run, entity):
    s = _silver(pipeline_run, entity)
    assert s["reconciled"]
    assert s["bronze_rows"] == s["silver_rows"] + s["quarantined_rows"] + s["duplicates_removed"]


@pytest.mark.parametrize("entity", ENTITIES)
def test_exactly_the_injected_defects_are_quarantined(pipeline_run, entity):
    s, m = _silver(pipeline_run, entity), pipeline_run["manifest"][entity]
    assert s["quarantined_rows"] == m["defect_rows"]
    assert s["duplicates_removed"] == m["duplicates"]
    assert s["silver_rows"] == m["expected_silver_rows"]


def test_event_rule_failures_match_injected_defects(pipeline_run):
    d = pipeline_run["manifest"]["process_events"]["defects"]
    assert _silver(pipeline_run, "process_events")["failed_rules"] == {
        "tool_id_not_null": d["null_tool_id"],
        "tool_exists": d["null_tool_id"] + d["unknown_tool_id"],
        "pressure_in_range": d["negative_pressure"],
        "temperature_in_range": d["temperature_out_of_range"],
        "event_ts_valid": d["bad_timestamp"],
        "lot_exists": d["orphan_lot_id"],
    }


def test_wafer_test_rule_failures(pipeline_run):
    d = pipeline_run["manifest"]["wafer_tests"]["defects"]
    f = _silver(pipeline_run, "wafer_tests")["failed_rules"]
    assert f["json_valid"] == d["malformed_json"]
    assert f["wafer_id_not_null"] == d["malformed_json"] + d["null_wafer_id"]
    assert f["good_die_le_total"] == d["malformed_json"] + d["good_gt_total"]


def test_lot_rule_failures(pipeline_run):
    d = pipeline_run["manifest"]["lots"]["defects"]
    assert _silver(pipeline_run, "lots")["failed_rules"] == {
        "wafer_count_in_range": d["invalid_wafer_count"], "end_after_start": d["end_before_start"]}


@pytest.mark.parametrize("entity,key", [("process_events", "event_id"), ("wafer_tests", "wafer_id"),
                                        ("lots", "lot_id"), ("tools", "tool_id")])
def test_silver_keys_unique_and_not_null(pipeline_run, entity, key):
    df = pipeline_run["storage"].read("silver", entity)
    assert df.filter(F.col(key).isNull()).count() == 0
    assert df.select(key).distinct().count() == df.count()


def test_silver_types(pipeline_run):
    types = dict(pipeline_run["storage"].read("silver", "process_events").dtypes)
    assert types["event_ts"] == "timestamp"
    assert types["temperature_c"] == "double"
    assert types["step_seq"] == "int"


def test_quarantine_records_reasons(pipeline_run):
    q = pipeline_run["storage"].read("quarantine", "process_events")
    assert q.filter(F.size("dq_failed_rules") == 0).count() == 0
    assert "_run_id" in q.columns


def test_exploded_child_tables(pipeline_run):
    st = pipeline_run["storage"]
    assert st.read("silver", "tool_chambers").count() == st.read("silver", "tools").agg(
        F.sum(F.size("chambers"))).first()[0]
    assert st.read("silver", "wafer_bins").count() == 6 * st.read("silver", "wafer_tests").count()


# ---------- Gold: does the pipeline find the drifting tool? ----------

def test_drift_tool_is_the_only_alert(pipeline_run):
    rows = pipeline_run["storage"].read("gold", "tool_health").collect()
    health = {r.tool_id: r.health_status for r in rows}
    assert health.pop("ETCH-02") == "ALERT"
    assert health.pop("CMP-05") == "NO_DATA"  # idle tool
    assert set(health.values()) == {"OK"}


def test_spc_flags_drift_temperature_only(pipeline_run):
    spc = pipeline_run["storage"].read("gold", "sensor_spc")
    ooc = {(r.tool_id, r.parameter) for r in spc.filter("out_of_control").collect()}
    assert ooc == {("ETCH-02", "temperature_c")}
    last = spc.filter("tool_id = 'ETCH-02' AND parameter = 'temperature_c'").orderBy(
        F.desc("process_date")).first()
    assert last.out_of_control and last.shift_sigma > 3


def test_baseline_days_never_flagged(pipeline_run):
    spc = pipeline_run["storage"].read("gold", "sensor_spc")
    assert spc.filter("is_baseline AND out_of_control").count() == 0


def test_drift_tool_yield_drops_vs_peers(pipeline_run):
    row = pipeline_run["storage"].read("gold", "tool_health").filter("tool_id = 'ETCH-02'").first()
    assert row.yield_delta_pp < -2
    assert "temperature_c" in row.recommendation


def test_confounding_adjustment(pipeline_run):
    """Downstream tools share ETCH-02's bad wafers; adjusted yield should clear them."""
    h = pipeline_run["storage"].read("gold", "tool_health").filter(
        "tool_id != 'ETCH-02' AND wafers IS NOT NULL")
    assert h.filter(F.abs("yield_delta_pp_adjusted") > 2).count() == 0


def test_yield_values_in_range(pipeline_run):
    wy = pipeline_run["storage"].read("gold", "wafer_yield")
    assert wy.filter((F.col("yield") < 0) | (F.col("yield") > 1) | F.col("yield").isNull()).count() == 0


# ---------- Ops, SQL and exports ----------

def test_ops_tables_written(pipeline_run):
    st = pipeline_run["storage"]
    assert st.read("ops", "dq_results").count() > 0
    assert st.read("ops", "reconciliation").filter("NOT reconciled").count() == 0
    runs = st.read("ops", "pipeline_runs").collect()
    assert runs and runs[-1].status == "SUCCEEDED"


@pytest.mark.parametrize("name,stmt", load_sql(os.path.join(os.path.dirname(__file__), "..", "sql",
                                                            "gold_insights.sql")))
def test_insight_queries_run(pipeline_run, spark, name, stmt):
    rows = spark.sql(render_sql(pipeline_run["storage"], stmt)).collect()
    assert rows, f"{name} returned no rows"


def test_sustained_shift_query_finds_drift(pipeline_run, spark):
    stmt = dict(load_sql(os.path.join(os.path.dirname(__file__), "..", "sql", "gold_insights.sql")))
    rows = spark.sql(render_sql(pipeline_run["storage"], stmt["consecutive_ooc_days"])).collect()
    assert {r.tool_id for r in rows} == {"ETCH-02"}


def test_csv_exports(pipeline_run):
    files = pipeline_run["summary"]["exports"]
    assert len(files) == 6
    with open(next(f for f in files if f.endswith("tool_health.csv"))) as fh:
        rows = list(csv.DictReader(fh))
    assert any(r["tool_id"] == "ETCH-02" and r["health_status"] == "ALERT" for r in rows)
