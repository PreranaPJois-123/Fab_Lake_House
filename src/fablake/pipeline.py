"""Pipeline orchestration and CLI.

    python -m fablake.pipeline --conf conf/local.yml
    python -m fablake.pipeline --conf conf/local.yml --layers bronze
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from .azure import is_azure
from .bronze import run_bronze
from .config import PipelineConfig
from .gold import run_gold
from .silver import run_silver
from .storage import Storage, get_spark

log = logging.getLogger("fablake")
LAYERS = ("bronze", "silver", "gold")
GOLD_TABLES = ["wafer_yield", "product_daily_yield", "tool_daily_yield", "sensor_spc",
               "lot_summary", "tool_health"]


class ReconciliationError(RuntimeError):
    pass


_DQ_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()), T.StructField("entity", T.StringType()),
    T.StructField("rule", T.StringType()), T.StructField("severity", T.StringType()),
    T.StructField("rows_checked", T.LongType()), T.StructField("rows_failed", T.LongType()),
    T.StructField("pass_rate", T.DoubleType()), T.StructField("evaluated_at", T.TimestampType()),
])
_RECON_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()), T.StructField("entity", T.StringType()),
    T.StructField("bronze_rows", T.LongType()), T.StructField("silver_rows", T.LongType()),
    T.StructField("quarantined_rows", T.LongType()), T.StructField("duplicates_removed", T.LongType()),
    T.StructField("reconciled", T.BooleanType()), T.StructField("checked_at", T.TimestampType()),
])
_RUNS_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()), T.StructField("layers", T.StringType()),
    T.StructField("status", T.StringType()), T.StructField("started_at", T.TimestampType()),
    T.StructField("finished_at", T.TimestampType()), T.StructField("summary_json", T.StringType()),
])


def new_run_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def run(cfg: PipelineConfig, layers: list[str] | None = None, spark: SparkSession | None = None,
        run_id: str | None = None) -> dict:
    layers = list(layers or LAYERS)
    bad = set(layers) - set(LAYERS)
    if bad:
        raise ValueError(f"unknown layers: {sorted(bad)}")
    on_adls = cfg.storage_mode == "path" and (is_azure(cfg.base_path) or is_azure(cfg.landing_path))
    spark = spark or get_spark(cfg.table_format, azure=on_adls)
    storage = Storage(spark, cfg)
    run_id = run_id or new_run_id()
    started = _now()
    summary: dict = {"run_id": run_id, "layers": layers}
    status = "FAILED"
    try:
        if "bronze" in layers:
            summary["bronze"] = run_bronze(storage, cfg.landing_path, run_id)
        if "silver" in layers:
            results = run_silver(storage, run_id)
            now = _now()
            dq_rows = [(run_id, r.entity, m.rule, m.severity, m.rows_checked, m.rows_failed,
                        float(m.pass_rate), now) for r in results for m in r.dq.metrics]
            recon_rows = [(run_id, r.entity, r.bronze_rows, r.silver_rows, r.quarantined_rows,
                           r.duplicates_removed, r.reconciled, now) for r in results]
            storage.write(spark.createDataFrame(dq_rows, _DQ_SCHEMA), "ops", "dq_results", mode="append")
            storage.write(spark.createDataFrame(recon_rows, _RECON_SCHEMA), "ops", "reconciliation",
                          mode="append")
            summary["silver"] = [
                {"entity": r.entity, "bronze_rows": r.bronze_rows, "silver_rows": r.silver_rows,
                 "quarantined_rows": r.quarantined_rows, "duplicates_removed": r.duplicates_removed,
                 "reconciled": r.reconciled,
                 "failed_rules": {m.rule: m.rows_failed for m in r.dq.metrics if m.rows_failed}}
                for r in results
            ]
            broken = [r.entity for r in results if not r.reconciled]
            if broken:
                raise ReconciliationError(f"row counts do not reconcile for: {broken}")
        if "gold" in layers:
            summary["gold"] = run_gold(storage, cfg)
            if cfg.export_csv_path:
                summary["exports"] = export_gold_csv(storage, cfg.export_csv_path)
        status = "SUCCEEDED"
        return summary
    finally:
        summary["status"] = status
        try:
            storage.write(spark.createDataFrame(
                [(run_id, ",".join(layers), status, started, _now(), json.dumps(summary, default=str))],
                _RUNS_SCHEMA), "ops", "pipeline_runs", mode="append")
        except Exception:  # never hide the original error behind a logging failure
            log.exception("could not record pipeline run")


def export_gold_csv(storage: Storage, out_dir: str) -> list[str]:
    """Write each Gold table to a single CSV, e.g. for a Power BI / Excel import."""
    os.makedirs(out_dir, exist_ok=True)
    written = []
    for name in GOLD_TABLES:
        df = storage.read("gold", name)
        simple = [f.name for f in df.schema.fields
                  if not isinstance(f.dataType, (T.ArrayType, T.StructType, T.MapType))]
        path = os.path.join(out_dir, f"{name}.csv")
        with open(path, "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(simple)
            for row in df.select(*simple).toLocalIterator():
                w.writerow(["" if v is None else v for v in row])
        written.append(path)
    return written


_SQL_REF = re.compile(r"\{(bronze|silver|gold|quarantine|ops)\}\.([A-Za-z_][A-Za-z0-9_]*)")


def load_sql(path: str | Path) -> list[tuple[str, str]]:
    """Split a .sql file into (name, statement) pairs using ``-- name:`` headers."""
    text = Path(path).read_text()
    out = []
    for block in re.split(r"^-- name:\s*", text, flags=re.M)[1:]:
        name, _, body = block.partition("\n")
        stmt = body.strip().rstrip(";").strip()
        if stmt:
            out.append((name.strip(), stmt))
    return out


def render_sql(storage: Storage, stmt: str) -> str:
    return _SQL_REF.sub(lambda m: storage.sql_name(m.group(1), m.group(2)), stmt)


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description="Run the fab lakehouse pipeline.")
    ap.add_argument("--conf", default="conf/local.yml")
    ap.add_argument("--layers", default="bronze,silver,gold")
    ap.add_argument("--landing-path")
    ap.add_argument("--base-path")
    ap.add_argument("--export-csv-path")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    cfg = PipelineConfig.load(a.conf, landing_path=a.landing_path, base_path=a.base_path,
                              export_csv_path=a.export_csv_path)
    summary = run(cfg, [x.strip() for x in a.layers.split(",") if x.strip()])
    print(json.dumps(summary, indent=2, default=str))


if __name__ == "__main__":
    main()
