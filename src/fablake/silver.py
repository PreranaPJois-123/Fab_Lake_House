"""Silver layer: typed, validated, de-duplicated, conformed tables.

For each entity the steps are the same:

1. **Type**: parse JSON / cast strings with ``try_*`` functions, so a bad value
   becomes NULL instead of failing the job (Spark 4 runs in ANSI mode by default).
2. **Validate**: apply the entity's rules. Rows breaking an ``error`` rule go to
   ``quarantine.<entity>`` along with the rules they broke.
3. **De-duplicate**: keep the latest ingested version of each business key, so
   upstream re-sends don't double count.
4. **Reconcile**: bronze rows = silver rows + quarantined rows + duplicates removed.
   A mismatch fails the run.

Silver is rebuilt deterministically from all of Bronze on every run. That keeps
it idempotent and simple to reason about at this data volume.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .quality import DQResult, Rule, apply_rules, with_ref_flag
from .storage import Storage

log = logging.getLogger(__name__)
TS = "'yyyy-MM-dd HH:mm:ss'"
TOOL_TYPES = ("LITHO", "ETCH", "CVD", "CMP", "IMPLANT")

TOOLS_SCHEMA = (
    "tool_id STRING, tool_type STRING, fab_area STRING, vendor STRING, install_date STRING, "
    "status STRING, chambers ARRAY<STRUCT<chamber_id: STRING, max_rf_power_w: DOUBLE>>, "
    "_corrupt_record STRING"
)
TESTS_SCHEMA = (
    "wafer_id STRING, lot_id STRING, tester_id STRING, test_ts STRING, "
    "summary STRUCT<total_die: INT, good_die: INT>, "
    "bins ARRAY<STRUCT<bin: INT, category: STRING, count: INT>>, _corrupt_record STRING"
)
JSON_OPTS = {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"}

RULES: dict[str, list[Rule]] = {
    "tools": [
        Rule("json_valid", "_corrupt_record IS NULL", description="line parsed as JSON"),
        Rule("tool_id_not_null", "tool_id IS NOT NULL"),
        Rule("tool_type_valid", f"tool_type IN {TOOL_TYPES}"),
    ],
    "lots": [
        Rule("lot_id_not_null", "lot_id IS NOT NULL"),
        Rule("product_id_not_null", "product_id IS NOT NULL"),
        Rule("wafer_count_in_range", "wafer_count BETWEEN 1 AND 25", description="a FOUP holds 25 wafers"),
        Rule("start_ts_valid", "start_ts IS NOT NULL"),
        Rule("end_after_start", "end_ts IS NULL OR end_ts >= start_ts"),
    ],
    "process_events": [
        Rule("event_id_not_null", "event_id IS NOT NULL"),
        Rule("tool_id_not_null", "tool_id IS NOT NULL"),
        Rule("event_ts_valid", "event_ts IS NOT NULL", description="timestamp parsed"),
        Rule("temperature_in_range", "temperature_c BETWEEN 0 AND 1000"),
        Rule("pressure_in_range", "pressure_torr > 0 AND pressure_torr <= 800"),
        Rule("rf_power_non_negative", "rf_power_w >= 0"),
        Rule("tool_exists", "_ref_tool", description="tool_id found in silver.tools"),
        Rule("lot_exists", "_ref_lot", description="lot_id found in silver.lots"),
        Rule("gas_flow_typical", "gas_flow_sccm BETWEEN 1 AND 1000", severity="warn"),
    ],
    "wafer_tests": [
        Rule("json_valid", "_corrupt_record IS NULL"),
        Rule("wafer_id_not_null", "wafer_id IS NOT NULL"),
        Rule("lot_id_not_null", "lot_id IS NOT NULL"),
        Rule("test_ts_valid", "test_ts IS NOT NULL"),
        Rule("total_die_positive", "total_die > 0"),
        Rule("good_die_le_total", "good_die >= 0 AND good_die <= total_die"),
        Rule("lot_exists", "_ref_lot"),
        Rule("bins_sum_to_total", "aggregate(bins, 0, (acc, b) -> acc + b.count) = total_die",
             severity="warn"),
    ],
}
KEYS = {"tools": ["tool_id"], "lots": ["lot_id"], "process_events": ["event_id"], "wafer_tests": ["wafer_id"]}
LINEAGE = ["_source_file", "_ingested_at", "_batch_id"]


@dataclass
class EntityResult:
    entity: str
    bronze_rows: int
    silver_rows: int
    quarantined_rows: int
    duplicates_removed: int
    dq: DQResult = field(repr=False)

    @property
    def reconciled(self) -> bool:
        return self.bronze_rows == self.silver_rows + self.quarantined_rows + self.duplicates_removed


# ---------- typing ----------

def _ts(col: str):
    return F.expr(f"try_to_timestamp({col}, {TS})")


def _try_cast(col: str, typ: str):
    return F.expr(f"try_cast({col} AS {typ})")


def type_tools(bronze: DataFrame) -> DataFrame:
    p = F.from_json("raw", TOOLS_SCHEMA, JSON_OPTS).alias("p")
    return bronze.select(p, *LINEAGE).select(
        "p.tool_id", "p.tool_type", "p.fab_area", "p.vendor",
        F.expr("try_cast(p.install_date AS DATE)").alias("install_date"),
        "p.status", "p.chambers", "p._corrupt_record", *LINEAGE)


def type_lots(bronze: DataFrame) -> DataFrame:
    return bronze.select(
        F.trim("lot_id").alias("lot_id"), F.trim("product_id").alias("product_id"),
        _try_cast("wafer_count", "INT").alias("wafer_count"), F.upper(F.trim("priority")).alias("priority"),
        _ts("start_ts").alias("start_ts"), _ts("end_ts").alias("end_ts"), *LINEAGE)


def type_events(bronze: DataFrame) -> DataFrame:
    return bronze.select(
        F.trim("event_id").alias("event_id"), F.trim("lot_id").alias("lot_id"),
        F.trim("wafer_id").alias("wafer_id"), _try_cast("step_seq", "INT").alias("step_seq"),
        F.trim("step_name").alias("step_name"), F.trim("tool_id").alias("tool_id"),
        F.trim("chamber_id").alias("chamber_id"), _ts("event_ts").alias("event_ts"),
        *[_try_cast(c, "DOUBLE").alias(c)
          for c in ("temperature_c", "pressure_torr", "rf_power_w", "gas_flow_sccm")],
        *LINEAGE)


def type_wafer_tests(bronze: DataFrame) -> DataFrame:
    p = F.from_json("raw", TESTS_SCHEMA, JSON_OPTS).alias("p")
    return bronze.select(p, *LINEAGE).select(
        "p.wafer_id", "p.lot_id", "p.tester_id", _ts("p.test_ts").alias("test_ts"),
        F.col("p.summary.total_die").alias("total_die"), F.col("p.summary.good_die").alias("good_die"),
        "p.bins", "p._corrupt_record", *LINEAGE)


# ---------- validate + dedupe + write ----------

def _process(storage: Storage, run_id: str, entity: str, typed: DataFrame,
             drop_cols: list[str], partition_by: list[str] | None = None) -> EntityResult:
    dq = apply_rules(typed, RULES[entity], cache=storage.cfg.use_cache)
    w = Window.partitionBy(*KEYS[entity]).orderBy(F.col("_ingested_at").desc(), F.col("_source_file").desc())
    silver = (
        dq.valid.withColumn("__rn", F.row_number().over(w)).filter("__rn = 1")
        .drop("__rn", *drop_cols)
    )
    quarantine = dq.quarantine.withColumn("_run_id", F.lit(run_id)).withColumn(
        "_quarantined_at", F.current_timestamp())

    storage.write(silver, "silver", entity, partition_by=partition_by)
    storage.write(quarantine, "quarantine", entity)

    silver_rows = storage.read("silver", entity).count()
    q_rows = storage.read("quarantine", entity).count()
    valid_rows = dq.rows_checked - q_rows
    res = EntityResult(entity, dq.rows_checked, silver_rows, q_rows, valid_rows - silver_rows, dq)
    if storage.cfg.use_cache:
        dq.flagged.unpersist()
    log.info("silver.%s: %s", entity, res)
    return res


def build_tools(storage: Storage, run_id: str) -> EntityResult:
    res = _process(storage, run_id, "tools", type_tools(storage.read("bronze", "tools")), ["_corrupt_record"])
    chambers = storage.read("silver", "tools").select(
        "tool_id", F.explode("chambers").alias("c")).select(
        "tool_id", "c.chamber_id", "c.max_rf_power_w")
    storage.write(chambers, "silver", "tool_chambers")
    return res


def build_lots(storage: Storage, run_id: str) -> EntityResult:
    return _process(storage, run_id, "lots", type_lots(storage.read("bronze", "lots")), [])


def build_events(storage: Storage, run_id: str) -> EntityResult:
    typed = type_events(storage.read("bronze", "process_events"))
    typed = with_ref_flag(typed, storage.read("silver", "tools"), "tool_id", "_ref_tool")
    typed = with_ref_flag(typed, storage.read("silver", "lots"), "lot_id", "_ref_lot")
    typed = typed.withColumn("event_date", F.to_date("event_ts"))
    return _process(storage, run_id, "process_events", typed, ["_ref_tool", "_ref_lot"],
                    partition_by=["event_date"])


def build_wafer_tests(storage: Storage, run_id: str) -> EntityResult:
    typed = type_wafer_tests(storage.read("bronze", "wafer_tests"))
    typed = with_ref_flag(typed, storage.read("silver", "lots"), "lot_id", "_ref_lot")
    res = _process(storage, run_id, "wafer_tests", typed, ["_ref_lot", "_corrupt_record"])
    bins = storage.read("silver", "wafer_tests").select(
        "wafer_id", "lot_id", F.explode("bins").alias("b")).select(
        "wafer_id", "lot_id", F.col("b.bin").alias("bin"), F.col("b.category").alias("category"),
        F.col("b.count").alias("die_count"))
    storage.write(bins, "silver", "wafer_bins")
    return res


def run_silver(storage: Storage, run_id: str) -> list[EntityResult]:
    # Order matters: events and tests check referential integrity against tools and lots.
    return [build_tools(storage, run_id), build_lots(storage, run_id),
            build_events(storage, run_id), build_wafer_tests(storage, run_id)]
