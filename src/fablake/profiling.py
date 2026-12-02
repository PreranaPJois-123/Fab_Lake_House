# ruff: noqa: E501  (long SQL fragments and report sentences read better unwrapped)
"""Generic Bronze -> Silver -> Gold processing for uploaded company datasets (PySpark + Spark SQL).

It follows the same conventions as the fab pipeline and reuses its building blocks:

* **Bronze** keeps the records as uploaded (CSV/XLSX values as strings, Parquet types as-is) plus
  the lineage columns ``_source_file``, ``_ingested_at``, ``_batch_id``. The original file is kept
  byte for byte in the company's landing folder.
* **Silver** standardises column names, turns null tokens ("", "NA", "null", ...) into NULL, infers
  and casts types with ``try_*`` functions, validates with the declarative rules of ``quality.py``
  (an empty row is quarantined; a value that does not fit its column's type is tagged as a
  ``dq_warnings`` entry), drops columns that are entirely empty and removes exact duplicate rows.
  Missing values are counted and reported, never imputed: inventing values would change the
  statistics. ``bronze = silver + quarantined + duplicates`` must hold, or the run fails.
* **Gold** is produced with Spark SQL over a temp view of Silver: a per-column profile (counts,
  min/max, mean, median, standard deviation, quartiles, skewness), category distributions,
  histograms, a correlation matrix, IQR / z-score outlier counts, a time trend when a date column
  exists, a sample for scatter plots, and a summary with rule-based findings.

Statistics only: there is no machine learning or generative AI anywhere in this module.
Progress is reported through a callback at each real processing step (see ``STAGES``).
"""

from __future__ import annotations

import json
import logging
import math
import re
import time
import unicodedata
import uuid
from collections.abc import Callable
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from .config import PipelineConfig
from .quality import Rule, apply_rules
from .storage import Storage
from .workspace import DatasetMeta, Workspace, WorkspaceError, _now

log = logging.getLogger(__name__)

PROFILE_VERSION = "2"
STAGES = [
    "Reading uploaded dataset",
    "Validating dataset structure",
    "Processing data using PySpark",
    "Cleaning and transforming records",
    "Processing Bronze → Silver → Gold layers",
    "Performing SQL aggregations",
    "Calculating statistical metrics",
    "Generating charts and visualizations",
    "Preparing the final analytical report",
]
LINEAGE = ["_source_file", "_ingested_at", "_batch_id"]
RESERVED = {"dq_warnings", "dq_failed_rules"}
NULL_TOKENS = ("", "na", "n/a", "null", "none", "nan", "-", "--", "?", "#n/a", "missing")
TS_PATTERNS = ["yyyy-M-d H:m:s", "yyyy-M-d'T'H:m:s", "yyyy-M-d H:m", "yyyy-M-d", "yyyy/M/d H:m:s", "yyyy/M/d",
               "M/d/yyyy H:m:s", "M/d/yyyy H:m", "M/d/yyyy", "d/M/yyyy", "d.M.yyyy", "d-M-yyyy"]
BOOL_TRUE, BOOL_FALSE = ("true", "yes", "y", "t"), ("false", "no", "n", "f")
NUMERIC_KINDS = {"integer", "decimal"}
TYPE_THRESHOLD = 0.95        # share of non-null values that must parse for a column to get that type
EXACT_DISTINCT_MAX_ROWS = 500_000
TOP_N, MAX_CAT_COLS, MAX_HIST_COLS, HIST_BINS = 15, 20, 24, 20
MAX_CORR_COLS, MAX_TREND_METRICS, SAMPLE_ROWS, SAMPLE_COLS = 12, 4, 2000, 8
_ID_NAME = re.compile(r"(^|_)(id|key|code|uuid|guid|number|no|num)$")


class ProcessingError(RuntimeError):
    def __init__(self, stage: int, message: str):
        super().__init__(message)
        self.stage = stage


# ---------------------------------------------------------------- helpers

def q(name: str) -> str:
    """Quote an identifier for Spark SQL."""
    return "`" + name.replace("`", "``") + "`"


def standardize(names: list[str]) -> list[str]:
    """snake_case, ASCII, unique, starting with a letter: 'Unit Price ($)' -> 'unit_price'."""
    out: list[str] = []
    for i, n in enumerate(names):
        s = unicodedata.normalize("NFKD", str(n)).encode("ascii", "ignore").decode()
        s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", s)
        s = re.sub(r"[^A-Za-z0-9]+", "_", s).strip("_").lower() or f"column_{i + 1}"
        if not s[0].isalpha():
            s = f"c_{s}"
        if s in RESERVED:
            s = f"{s}_src"
        base, k = s, 2
        while s in out:
            s, k = f"{base}_{k}", k + 1
        out.append(s)
    return out


def _num(x):
    """Spark/Python number -> JSON-safe float (NaN / inf -> None)."""
    if x is None:
        return None
    try:
        f = float(x)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _lit(x: float) -> str:
    return f"CAST({x!r} AS DOUBLE)"


class Progress:
    """Turns real processing steps into events for a UI. No timers, no estimated percentages:
    ``fraction`` is completed stages / total stages, refined only by counted sub-steps."""

    def __init__(self, callback: Callable[[dict], None] | None):
        self.cb = callback
        self.index = -1
        self.timings: list[dict] = []
        self.t0 = time.time()

    def _emit(self, status: str, detail: str, fraction: float) -> None:
        if not self.cb:
            return
        stages = []
        for i, label in enumerate(STAGES):
            t = next((x for x in self.timings if x["index"] == i), None)
            if t is None:
                state = "pending"
            elif t["end"] is None:
                state = "failed" if status == "failed" else "active"
            else:
                state = "done"
            secs = None if t is None else ((t["end"] or time.time()) - t["start"])
            stages.append({"label": label, "state": state, "seconds": secs})
        self.cb({"status": status, "index": self.index, "label": STAGES[self.index] if self.index >= 0 else "",
                 "detail": detail, "fraction": max(0.0, min(1.0, fraction)), "stages": stages,
                 "elapsed": time.time() - self.t0})

    def stage(self, i: int, detail: str = "") -> None:
        now = time.time()
        if self.timings and self.timings[-1]["end"] is None:
            self.timings[-1]["end"] = now
        self.index = i
        self.timings.append({"index": i, "label": STAGES[i], "start": now, "end": None})
        self._emit("running", detail, i / len(STAGES))

    def detail(self, text: str, done: int | None = None, total: int | None = None) -> None:
        within = (done / total) if done is not None and total else 0.0
        self._emit("running", text, (self.index + within) / len(STAGES))

    def finish(self, detail: str = "") -> None:
        if self.timings and self.timings[-1]["end"] is None:
            self.timings[-1]["end"] = time.time()
        self._emit("done", detail, 1.0)

    def fail(self, detail: str) -> None:
        self._emit("failed", detail, self.index / len(STAGES) if self.index >= 0 else 0.0)

    def timings_json(self) -> str:
        return json.dumps([{"stage": t["label"], "seconds": round((t["end"] or time.time()) - t["start"], 3)}
                           for t in self.timings])


# ---------------------------------------------------------------- bronze

def _read_source(spark: SparkSession, ws: Workspace, meta: DatasetMeta) -> DataFrame:
    path = str(ws.source_path(meta))
    if meta.kind == "csv":
        enc = {"utf-8-sig": "UTF-8", "utf-8": "UTF-8", "cp1252": "windows-1252"}.get(meta.encoding or "", "UTF-8")
        if meta.encoding == "latin-1":
            enc = "ISO-8859-1"
        df = (spark.read.option("header", True).option("inferSchema", False).option("multiLine", True)
              .option("escape", '"').option("sep", meta.delimiter or ",").option("encoding", enc)
              .option("mode", "PERMISSIVE").csv(path))
        first = df.columns[0] if df.columns else None
        if first and first.startswith("﻿"):
            df = df.withColumnRenamed(first, first.lstrip("﻿"))
        return df
    if meta.kind == "parquet":
        return spark.read.parquet(path)
    if meta.kind == "xlsx":
        return _read_xlsx(spark, path, meta.sheet)
    raise WorkspaceError(f"Unsupported dataset kind: {meta.kind}")


def _cell(v) -> str | None:
    if v is None or v == "":
        return None
    if isinstance(v, datetime):
        return v.isoformat(sep=" ")
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v)


def _read_xlsx(spark: SparkSession, path: str, sheet: str | None) -> DataFrame:
    """Excel has no Spark reader: stream the sheet with openpyxl and hand Spark string rows."""
    from openpyxl import load_workbook

    wb = load_workbook(path, read_only=True, data_only=True)
    ws = wb[sheet] if sheet else wb.worksheets[0]
    header, rows = None, []
    for values in ws.iter_rows(values_only=True):
        if not any(v not in (None, "") for v in values):
            continue
        if header is None:
            vals = list(values)
            while vals and vals[-1] in (None, ""):
                vals.pop()
            header = [("" if v is None else str(v).strip()) for v in vals]
            continue
        cells = [_cell(v) for v in values[: len(header)]]
        rows.append(tuple(cells + [None] * (len(header) - len(cells))))
    wb.close()
    if header is None:
        raise WorkspaceError("The sheet has no header row.")
    names, seen = [], set()
    for i, h in enumerate(header):  # Spark needs unique, non-empty names
        n = h or f"_c{i}"
        base, k = n, 2
        while n.lower() in seen:
            n, k = f"{base}_{k}", k + 1
        seen.add(n.lower())
        names.append(n)
    schema = T.StructType([T.StructField(n, T.StringType()) for n in names])
    return spark.createDataFrame(rows, schema)


# ---------------------------------------------------------------- type inference

def _clean_num(c: str):
    return F.expr(f"try_cast(regexp_replace({q(c)}, '[$€£¥₹,%\\\\s]', '') AS DOUBLE)")


def _parse_ts(c: str):
    col = F.col(q(c))
    return F.coalesce(F.try_to_timestamp(col), *[F.try_to_timestamp(col, F.lit(p)) for p in TS_PATTERNS])


def _infer(df: DataFrame, cols: list[str], exact: bool) -> dict[str, dict]:
    """One aggregation pass that measures how well each column parses as each type."""
    dist = (lambda c: F.countDistinct(c)) if exact else (lambda c: F.approx_count_distinct(c, 0.01))
    aggs = []
    for i, c in enumerate(cols):
        col = F.col(q(c))
        dt = df.schema[c].dataType
        aggs += [F.count(col).alias(f"nn{i}"), dist(col).alias(f"nd{i}")]
        if isinstance(dt, T.StringType):
            num = _clean_num(c)
            aggs += [F.count(num).alias(f"num{i}"),
                     F.count(F.when(num == F.floor(num), 1)).alias(f"int{i}"),
                     F.count(_parse_ts(c)).alias(f"ts{i}"),
                     F.count(F.when(F.lower(col).isin(*BOOL_TRUE, *BOOL_FALSE), 1)).alias(f"bool{i}"),
                     F.avg(F.length(col)).alias(f"len{i}")]
    row = df.agg(*aggs).first()
    out = {}
    for i, c in enumerate(cols):
        dt = df.schema[c].dataType
        nn, nd = int(row[f"nn{i}"] or 0), int(row[f"nd{i}"] or 0)
        info = {"non_null": nn, "distinct": nd, "source_type": dt.simpleString()}
        if nn == 0:
            kind = "empty"
        elif isinstance(dt, T.StringType):
            num, intn, ts, bl = (int(row[f"{k}{i}"] or 0) for k in ("num", "int", "ts", "bool"))
            avg_len = float(row[f"len{i}"] or 0)
            if bl == nn:
                kind = "boolean"
            elif num / nn >= TYPE_THRESHOLD:
                kind = "integer" if intn == num else "decimal"
            elif ts / nn >= TYPE_THRESHOLD:
                kind = "datetime"
            elif nd == nn and nn > 1 and avg_len <= 64:
                kind = "identifier"
            elif nd <= max(50, 0.5 * nn) and avg_len <= 64:
                kind = "categorical"
            else:
                kind = "text"
            info["avg_len"] = avg_len
        elif isinstance(dt, (T.ByteType, T.ShortType, T.IntegerType, T.LongType)):
            kind = "integer"
        elif isinstance(dt, (T.FloatType, T.DoubleType, T.DecimalType)):
            kind = "decimal"
        elif isinstance(dt, (T.DateType, T.TimestampType, T.TimestampNTZType)):
            kind = "datetime"
        elif isinstance(dt, T.BooleanType):
            kind = "boolean"
        else:
            kind = "text"
        if kind == "integer" and nn > 1 and nd >= 0.9 * nn and _ID_NAME.search(c):  # keys, not measures
            kind = "identifier"
        info["kind"] = kind
        out[c] = info
    return out


def _typed_column(c: str, kind: str, dt: T.DataType):
    """Expression casting a normalised column to its inferred kind (NULL when a value does not fit)."""
    col = F.col(q(c))
    if not isinstance(dt, T.StringType):
        if kind == "datetime":
            return col.cast("timestamp")
        return col
    if kind == "integer":
        return F.expr(f"try_cast(try_cast(regexp_replace({q(c)}, '[$€£¥₹,%\\\\s]', '') AS DOUBLE) AS BIGINT)")
    if kind == "decimal":
        return _clean_num(c)
    if kind == "datetime":
        return _parse_ts(c)
    if kind == "boolean":
        lc = F.lower(col)
        return F.when(lc.isin(*BOOL_TRUE), True).when(lc.isin(*BOOL_FALSE), False)
    return col


# ---------------------------------------------------------------- gold schemas

PROFILE_SCHEMA = T.StructType([T.StructField(n, t) for n, t in [
    ("column", T.StringType()), ("source_name", T.StringType()), ("position", T.IntegerType()),
    ("kind", T.StringType()), ("source_type", T.StringType()), ("non_null", T.LongType()),
    ("nulls", T.LongType()), ("null_pct", T.DoubleType()), ("distinct", T.LongType()),
    ("type_mismatch", T.LongType()), ("min", T.DoubleType()), ("max", T.DoubleType()),
    ("mean", T.DoubleType()), ("median", T.DoubleType()), ("std", T.DoubleType()), ("q1", T.DoubleType()),
    ("q3", T.DoubleType()), ("skewness", T.DoubleType()), ("kurtosis", T.DoubleType()), ("sum", T.DoubleType()),
    ("min_text", T.StringType()), ("max_text", T.StringType()), ("true_count", T.LongType()),
    ("avg_len", T.DoubleType()), ("iqr_low", T.DoubleType()), ("iqr_high", T.DoubleType()),
    ("outliers_iqr", T.LongType()), ("outliers_z", T.LongType())]])
CAT_SCHEMA = "column string, value string, count long, pct double, rank int"
HIST_SCHEMA = "column string, bin int, lo double, hi double, count long"
CORR_SCHEMA = "col_a string, col_b string, r double, n long"
TREND_SCHEMA = "date_column string, grain string, period string, metric string, agg string, value double"
RUN_SCHEMA = T.StructType([T.StructField(n, t) for n, t in [
    ("run_id", T.StringType()), ("dataset_id", T.StringType()), ("filename", T.StringType()),
    ("status", T.StringType()), ("started_at", T.TimestampType()), ("finished_at", T.TimestampType()),
    ("duration_s", T.DoubleType()), ("bronze_rows", T.LongType()), ("silver_rows", T.LongType()),
    ("stages_json", T.StringType()), ("error", T.StringType())]])
DQ_SCHEMA = ("run_id string, dataset_id string, rule string, severity string, rows_checked long, "
             "rows_failed long, pass_rate double, evaluated_at timestamp")
RECON_SCHEMA = ("run_id string, dataset_id string, bronze_rows long, silver_rows long, quarantined_rows long, "
                "duplicates_removed long, reconciled boolean, checked_at timestamp")


# ---------------------------------------------------------------- main entry point

def process_dataset(spark: SparkSession, ws: Workspace, company: str, dataset_id: str,
                    progress: Callable[[dict], None] | None = None, force: bool = False) -> dict:
    """Run Bronze -> Silver -> Gold for one uploaded dataset. Returns the Gold summary as a dict.

    Already-processed datasets are not processed again unless ``force`` is set.
    """
    meta = ws.dataset(company, dataset_id)
    st = Storage(spark, PipelineConfig(base_path=str(ws.lakehouse_path(company)), table_format="parquet"))
    if (not force and meta.status == "processed" and meta.profile_version == PROFILE_VERSION
            and st.exists("gold", f"{dataset_id}__summary")):
        return {"cached": True, **load_summary(st, dataset_id)}
    if ws.is_locked(meta):
        raise WorkspaceError("This dataset is already being processed.")

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]
    started = datetime.now(timezone.utc)
    meta.status, meta.processing_started, meta.error = "processing", _now(), None
    ws.save(meta)
    pg = Progress(progress)
    counts: dict = {}
    try:
        summary = _run(spark, st, ws, meta, run_id, pg, counts)
        meta.status, meta.processed_at, meta.last_run_id = "processed", _now(), run_id
        meta.profile_version, meta.silver_rows = PROFILE_VERSION, summary["silver_rows"]
        meta.quality_score, meta.notes = summary["quality_score"], summary["notes"]
        ws.save(meta)
        _log_run(spark, st, run_id, meta, "SUCCEEDED", started, pg, counts, None)
        pg.finish(f"{summary['silver_rows']:,} clean rows · quality score {summary['quality_score']:.1%}")
        return {"cached": False, **summary}
    except Exception as exc:
        msg = str(exc).strip().splitlines()[0][:500] if str(exc).strip() else type(exc).__name__
        meta.status, meta.error = "failed", f"{STAGES[max(pg.index, 0)]}: {msg}"
        ws.save(meta)
        _log_run(spark, st, run_id, meta, "FAILED", started, pg, counts, meta.error)
        pg.fail(msg)
        if isinstance(exc, (WorkspaceError, ProcessingError)):
            raise
        raise ProcessingError(max(pg.index, 0), msg) from exc
    finally:
        cur = ws.dataset(company, dataset_id) if ws._meta_path(company, dataset_id).exists() else None
        if cur is not None and cur.status == "processing":  # interrupted (e.g. the browser tab closed)
            cur.status, cur.error = "failed", "Processing was interrupted before it finished."
            ws.save(cur)


def _run(spark: SparkSession, st: Storage, ws: Workspace, meta: DatasetMeta, run_id: str,
         pg: Progress, counts: dict) -> dict:
    ds = meta.dataset_id
    notes: list[str] = []

    # 1 ---- read
    pg.stage(0, f"{meta.label} · {meta.kind.upper()} · {meta.size_bytes / 1e6:.2f} MB")
    raw = _read_source(spark, ws, meta)

    # 2 ---- validate structure
    pg.stage(1, f"{len(raw.columns)} columns found")
    src_cols = [c for c in raw.columns if c not in LINEAGE]
    if not src_cols:
        raise ProcessingError(1, "The dataset has no columns.")
    clash = [c for c in raw.columns if c in LINEAGE]
    if clash:
        raw = raw.select(*[F.col(q(c)).alias(f"{c}_src") if c in LINEAGE else F.col(q(c)) for c in raw.columns])
        src_cols = raw.columns
        notes.append(f"Source columns {clash} clash with lineage names and were renamed with a _src suffix.")
    blank = [c for c in src_cols if re.fullmatch(r"_c\d+", c)]
    if blank:
        notes.append(f"{len(blank)} column(s) had no header name and were named by position.")
    if meta.ragged_rows:
        notes.append(f"{meta.ragged_rows:,} row(s) had a different number of fields than the header; "
                     "missing fields became NULL and extra fields were ignored.")

    # 3 ---- PySpark: land Bronze
    pg.stage(2, "Writing Bronze (Parquet) with lineage columns")
    bronze = (raw.withColumn("_source_file", F.lit(meta.label)).withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_batch_id", F.lit(run_id)))
    st.write(bronze, "bronze", ds)  # one immutable file per dataset: overwrite keeps reruns idempotent
    bronze = st.read("bronze", ds)
    bronze_rows = bronze.count()
    counts["bronze_rows"] = bronze_rows
    if bronze_rows == 0:
        raise ProcessingError(2, "The dataset contains no data rows.")
    if bronze_rows != meta.rows:
        notes.append(f"Spark read {bronze_rows:,} rows; the upload check counted {meta.rows:,}. "
                     "Quoted values that span several lines are one record to Spark.")
    pg.detail(f"Bronze: {bronze_rows:,} rows × {len(src_cols)} columns")

    # 4 ---- clean & transform
    pg.stage(3, "Standardising column names and null tokens")
    std = standardize(src_cols)
    renamed = {s: c for s, c in zip(std, src_cols, strict=True) if s != c}
    norm_sel = []
    for c, s in zip(src_cols, std, strict=True):
        dt = bronze.schema[c].dataType
        col = F.col(q(c))
        if isinstance(dt, T.StringType):
            v = F.trim(col)
            norm_sel.append(F.when(F.lower(v).isin(*NULL_TOKENS), None).otherwise(v).alias(s))
        elif isinstance(dt, (T.StructType, T.ArrayType, T.MapType)):
            norm_sel.append(F.to_json(col).alias(s))
        elif isinstance(dt, T.BinaryType):
            norm_sel.append(F.base64(col).alias(s))
        else:
            norm_sel.append(col.alias(s))
    norm = bronze.select(*norm_sel, *LINEAGE)
    pg.detail("Inferring column types (one Spark aggregation pass)")
    info = _infer(norm, std, exact=bronze_rows <= EXACT_DISTINCT_MAX_ROWS)
    empty_cols = [c for c in std if info[c]["kind"] == "empty"]
    business = [c for c in std if c not in empty_cols]
    if not business:
        raise ProcessingError(3, "Every column is empty.")

    typed_sel, raw_cols, rules = [], [], []
    for c in std:
        kind, dt = info[c]["kind"], norm.schema[c].dataType
        expr = _typed_column(c, kind, dt)
        typed_sel.append(expr.alias(c))
        converted = isinstance(dt, T.StringType) and kind in NUMERIC_KINDS | {"datetime", "boolean"}
        if converted:
            raw_cols.append(f"__raw_{c}")
            typed_sel.append(F.col(q(c)).alias(f"__raw_{c}"))
            rules.append(Rule(f"type_{c}", f"{q('__raw_' + c)} IS NULL OR {q(c)} IS NOT NULL", "warn",
                              description=f"value parses as {kind}"))
    present = [q(f"__raw_{c}") if f"__raw_{c}" in raw_cols else q(c) for c in std]
    rules.insert(0, Rule("row_not_empty", " OR ".join(f"{p} IS NOT NULL" for p in present),
                         description="at least one non-empty value"))
    typed = norm.select(*typed_sel, *LINEAGE)
    pg.detail(f"Validating {len(rules)} rule(s)")
    dq = apply_rules(typed, rules, cache=st.cfg.use_cache)
    mismatch = {r.name[5:]: dq.failed(r.name) for r in rules if r.name.startswith("type_")}
    for c in std:
        info[c]["type_mismatch"] = mismatch.get(c, 0)
    valid = dq.valid.drop(*raw_cols, *empty_cols)
    silver = valid.dropDuplicates(business)
    quarantine = (dq.quarantine.drop(*raw_cols).withColumn("_run_id", F.lit(run_id))
                  .withColumn("_quarantined_at", F.current_timestamp()))

    # 5 ---- write Silver / Quarantine, reconcile
    pg.stage(4, "Writing Silver and Quarantine (Parquet)")
    st.write(silver, "silver", ds)
    st.write(quarantine, "quarantine", ds)
    if st.cfg.use_cache:
        dq.flagged.unpersist()
    silver = st.read("silver", ds)
    silver_rows = silver.count()
    q_rows = st.read("quarantine", ds).count()
    dups = dq.rows_checked - q_rows - silver_rows
    counts["silver_rows"] = silver_rows
    reconciled = bronze_rows == silver_rows + q_rows + dups and dups >= 0
    now = datetime.now(timezone.utc)
    st.write(spark.createDataFrame([(run_id, ds, m.rule, m.severity, m.rows_checked, m.rows_failed,
                                     float(m.pass_rate), now) for m in dq.metrics], DQ_SCHEMA),
             "ops", "dq_results", mode="append")
    st.write(spark.createDataFrame([(run_id, ds, bronze_rows, silver_rows, q_rows, dups, reconciled, now)],
                                   RECON_SCHEMA), "ops", "reconciliation", mode="append")
    if not reconciled:
        raise ProcessingError(4, f"Row counts do not reconcile: bronze {bronze_rows} ≠ silver {silver_rows} + "
                                 f"quarantined {q_rows} + duplicates {dups}.")
    if silver_rows == 0:
        raise ProcessingError(4, "No valid rows remain after cleaning.")
    pg.detail(f"Silver: {silver_rows:,} rows · quarantined {q_rows:,} · duplicates removed {dups:,}")

    view = f"silver_{ds}_{run_id.replace('-', '_')}"
    silver.createOrReplaceTempView(view)
    try:
        return _gold(spark, st, meta, run_id, pg, view, silver_rows, bronze_rows, q_rows, dups, std, src_cols,
                     info, empty_cols, business, renamed, notes, dq)
    finally:
        spark.catalog.dropTempView(view)


def _gold(spark, st, meta, run_id, pg, view, silver_rows, bronze_rows, q_rows, dups, std, src_cols,
          info, empty_cols, business, renamed, notes, dq) -> dict:
    ds = meta.dataset_id
    exact = silver_rows <= EXACT_DISTINCT_MAX_ROWS
    kinds = {c: info[c]["kind"] for c in business}
    numeric = [c for c in business if kinds[c] in NUMERIC_KINDS]
    dates = [c for c in business if kinds[c] == "datetime"]
    cats = [c for c in business if kinds[c] in ("categorical", "boolean")]

    # 6 ---- SQL aggregations: profile, categories, trend
    pg.stage(5, f"Profile query over {len(business)} columns")
    parts = ["COUNT(*) AS n_rows"]
    for i, c in enumerate(business):
        k, col = kinds[c], q(c)
        parts += [f"COUNT({col}) AS nn{i}",
                  f"{'COUNT(DISTINCT ' + col + ')' if exact else 'APPROX_COUNT_DISTINCT(' + col + ', 0.01)'} AS nd{i}"]
        if k in NUMERIC_KINDS:
            x = f"CAST({col} AS DOUBLE)"
            parts += [f"MIN({x}) AS mn{i}", f"MAX({x}) AS mx{i}", f"AVG({x}) AS av{i}", f"STDDEV_SAMP({x}) AS sd{i}",
                      f"PERCENTILE_APPROX({x}, ARRAY(0.25, 0.5, 0.75), 10000) AS qs{i}",
                      f"SKEWNESS({x}) AS sk{i}", f"KURTOSIS({x}) AS ku{i}", f"TRY_SUM({x}) AS su{i}"]
        elif k == "datetime":
            parts += [f"DATE_FORMAT(MIN({col}), 'yyyy-MM-dd HH:mm:ss') AS tmn{i}",
                      f"DATE_FORMAT(MAX({col}), 'yyyy-MM-dd HH:mm:ss') AS tmx{i}",
                      f"(UNIX_TIMESTAMP(MAX({col})) - UNIX_TIMESTAMP(MIN({col}))) AS span{i}"]
        elif k == "boolean":
            parts.append(f"SUM(CASE WHEN {col} THEN 1 ELSE 0 END) AS tr{i}")
        else:
            parts += [f"MIN({col}) AS tmn{i}", f"MAX({col}) AS tmx{i}", f"AVG(LENGTH({col})) AS ln{i}"]
    prow = spark.sql(f"SELECT {', '.join(parts)} FROM {view}").first()
    prof: dict[str, dict] = {}
    for i, c in enumerate(business):
        nn = int(prow[f"nn{i}"] or 0)
        p = {"column": c, "source_name": src_cols[std.index(c)], "position": std.index(c) + 1, "kind": kinds[c],
             "source_type": info[c]["source_type"], "non_null": nn, "nulls": silver_rows - nn,
             "null_pct": (silver_rows - nn) / silver_rows, "distinct": int(prow[f"nd{i}"] or 0),
             "type_mismatch": int(info[c].get("type_mismatch", 0))}
        if kinds[c] in NUMERIC_KINDS:
            qs = prow[f"qs{i}"] or [None, None, None]
            p.update(min=_num(prow[f"mn{i}"]), max=_num(prow[f"mx{i}"]), mean=_num(prow[f"av{i}"]),
                     std=_num(prow[f"sd{i}"]), q1=_num(qs[0]), median=_num(qs[1]), q3=_num(qs[2]),
                     skewness=_num(prow[f"sk{i}"]), kurtosis=_num(prow[f"ku{i}"]), sum=_num(prow[f"su{i}"]))
        elif kinds[c] == "datetime":
            p.update(min_text=prow[f"tmn{i}"], max_text=prow[f"tmx{i}"], span_s=_num(prow[f"span{i}"]))
        elif kinds[c] == "boolean":
            p["true_count"] = int(prow[f"tr{i}"] or 0)
        else:
            p.update(min_text=prow[f"tmn{i}"], max_text=prow[f"tmx{i}"], avg_len=_num(prow[f"ln{i}"]))
        prof[c] = p

    cat_cols = sorted(cats, key=lambda c: prof[c]["distinct"])[:MAX_CAT_COLS]
    cat_rows = []
    if cat_cols:
        pg.detail(f"Category distributions for {len(cat_cols)} column(s)", 1, 3)
        stack = ", ".join(f"{i}, CAST({q(c)} AS STRING)" for i, c in enumerate(cat_cols))
        sql = f"""
            SELECT ci, val, cnt, rk FROM (
              SELECT ci, val, cnt, ROW_NUMBER() OVER (PARTITION BY ci ORDER BY cnt DESC, val) AS rk FROM (
                SELECT ci, val, COUNT(*) AS cnt
                FROM (SELECT STACK({len(cat_cols)}, {stack}) AS (ci, val) FROM {view})
                WHERE val IS NOT NULL GROUP BY ci, val))
            WHERE rk <= {TOP_N}"""
        for r in spark.sql(sql).collect():
            c = cat_cols[r["ci"]]
            cat_rows.append((c, r["val"], int(r["cnt"]), r["cnt"] / max(prof[c]["non_null"], 1), int(r["rk"])))

    trend_rows, trend_info = [], None
    date_cands = [c for c in dates if prof[c]["distinct"] >= 2 and prof[c].get("span_s")]
    if date_cands:
        d = max(date_cands, key=lambda c: prof[c]["non_null"])
        span_days = prof[d]["span_s"] / 86400
        grain = ("hour" if span_days <= 3 else "day" if span_days <= 120 else "week" if span_days <= 3 * 365
                 else "month" if span_days <= 30 * 365 else "year")
        metrics = sorted([c for c in numeric if kinds[c] != "identifier"],
                         key=lambda c: -prof[c]["non_null"])[:MAX_TREND_METRICS]
        pg.detail(f"Time trend on '{d}' by {grain}", 2, 3)
        mparts = "".join(f", TRY_SUM(CAST({q(m)} AS DOUBLE)) AS s{j}, AVG(CAST({q(m)} AS DOUBLE)) AS a{j}"
                         for j, m in enumerate(metrics))
        sql = (f"SELECT DATE_FORMAT(DATE_TRUNC('{grain}', {q(d)}), 'yyyy-MM-dd HH:mm:ss') AS period, "
               f"COUNT(*) AS n{mparts} FROM {view} WHERE {q(d)} IS NOT NULL GROUP BY 1 ORDER BY 1")
        for r in spark.sql(sql).collect():
            trend_rows.append((d, grain, r["period"], "_rows", "count", float(r["n"])))
            for j, m in enumerate(metrics):
                trend_rows += [(d, grain, r["period"], m, "sum", _num(r[f"s{j}"])),
                               (d, grain, r["period"], m, "avg", _num(r[f"a{j}"]))]
        trend_info = {"date_column": d, "grain": grain, "metrics": metrics}

    # 7 ---- statistics: outliers, correlation, histograms
    pg.stage(6, "Outliers (IQR and z-score)")
    out_parts, out_cols = [], []
    for c in numeric:
        p = prof[c]
        if None in (p.get("q1"), p.get("q3")):
            continue
        iqr = p["q3"] - p["q1"]
        lo, hi = p["q1"] - 1.5 * iqr, p["q3"] + 1.5 * iqr
        p["iqr_low"], p["iqr_high"] = lo, hi
        x = f"CAST({q(c)} AS DOUBLE)"
        j = len(out_cols)
        out_parts.append(f"SUM(CASE WHEN {x} < {_lit(lo)} OR {x} > {_lit(hi)} THEN 1 ELSE 0 END) AS o{j}")
        if p.get("std"):
            out_parts.append(f"SUM(CASE WHEN ABS({x} - {_lit(p['mean'])}) > 3 * {_lit(p['std'])} "
                             f"THEN 1 ELSE 0 END) AS z{j}")
        out_cols.append(c)
    if out_parts:
        orow = spark.sql(f"SELECT {', '.join(out_parts)} FROM {view}").first().asDict()
        for j, c in enumerate(out_cols):
            prof[c]["outliers_iqr"] = int(orow.get(f"o{j}") or 0)
            prof[c]["outliers_z"] = int(orow[f"z{j}"] or 0) if f"z{j}" in orow else 0

    stat_cols = [c for c in numeric if kinds[c] != "identifier" and (prof[c].get("std") or 0) > 0]
    corr_cols = sorted(stat_cols, key=lambda c: -prof[c]["non_null"])[:MAX_CORR_COLS]
    corr_rows = []
    if len(corr_cols) >= 2:
        pairs = [(a, b) for i, a in enumerate(corr_cols) for b in corr_cols[i + 1:]]
        pg.detail(f"Correlation matrix: {len(corr_cols)} columns, {len(pairs)} pairs", 1, 3)
        cp = []
        for j, (a, b) in enumerate(pairs):
            xa, xb = f"CAST({q(a)} AS DOUBLE)", f"CAST({q(b)} AS DOUBLE)"
            cp += [f"CORR({xa}, {xb}) AS r{j}",
                   f"COUNT(CASE WHEN {q(a)} IS NOT NULL AND {q(b)} IS NOT NULL THEN 1 END) AS n{j}"]
        crow = spark.sql(f"SELECT {', '.join(cp)} FROM {view}").first()
        corr_rows = [(a, b, _num(crow[f"r{j}"]), int(crow[f"n{j}"] or 0)) for j, (a, b) in enumerate(pairs)]

    hist_cols = [c for c in numeric if kinds[c] != "identifier" and prof[c].get("max") is not None
                 and prof[c]["max"] > prof[c]["min"]][:MAX_HIST_COLS]
    hist_rows = []
    if hist_cols:
        pg.detail(f"Histograms for {len(hist_cols)} numeric column(s)", 2, 3)
        specs, stack = [], []
        for j, c in enumerate(hist_cols):
            lo, hi = prof[c]["min"], prof[c]["max"]
            if kinds[c] == "integer" and hi - lo + 1 <= HIST_BINS:
                bins, top = int(hi - lo + 1), hi + 1
            else:
                bins, top = HIST_BINS, hi
            specs.append((c, lo, top, bins))
            x = f"CAST({q(c)} AS DOUBLE)"
            # LEAST() skips NULLs, so guard explicitly: missing values must not land in the top bin
            stack.append(f"{j}, CASE WHEN {x} IS NULL THEN NULL "
                         f"ELSE LEAST(WIDTH_BUCKET({x}, {_lit(lo)}, {_lit(top)}, {bins}), {bins}) END")
        sql = (f"SELECT ci, b, COUNT(*) AS cnt FROM (SELECT STACK({len(stack)}, {', '.join(stack)}) AS (ci, b) "
               f"FROM {view}) WHERE b IS NOT NULL GROUP BY ci, b")
        got = {(r["ci"], r["b"]): int(r["cnt"]) for r in spark.sql(sql).collect()}
        for j, (c, lo, top, bins) in enumerate(specs):
            w = (top - lo) / bins
            for b in range(1, bins + 1):
                hist_rows.append((c, b, lo + (b - 1) * w, lo + b * w, got.get((j, b), 0)))

    # 8 ---- chart-ready Gold tables
    pg.stage(7, "Writing chart-ready Gold tables")
    prof_rows = [tuple(p.get(f.name) for f in PROFILE_SCHEMA.fields) for p in prof.values()]
    st.write(spark.createDataFrame(prof_rows, PROFILE_SCHEMA), "gold", f"{ds}__profile")
    st.write(spark.createDataFrame(cat_rows, CAT_SCHEMA), "gold", f"{ds}__categories")
    st.write(spark.createDataFrame(hist_rows, HIST_SCHEMA), "gold", f"{ds}__histogram")
    st.write(spark.createDataFrame(corr_rows, CORR_SCHEMA), "gold", f"{ds}__correlation")
    st.write(spark.createDataFrame(trend_rows, TREND_SCHEMA), "gold", f"{ds}__trend")
    pg.detail("Sampling rows for scatter plots", 5, 6)
    sample_cols = sorted(stat_cols, key=lambda c: -prof[c]["non_null"])[:SAMPLE_COLS]
    group = next((c for c in cat_cols if 2 <= prof[c]["distinct"] <= 6), None)
    if sample_cols:
        frac = min(1.0, 3 * SAMPLE_ROWS / silver_rows)
        sel = [F.col(q(c)).cast("double").alias(c) for c in sample_cols]
        if group:
            sel.append(F.col(q(group)).cast("string").alias(group))
        sample = spark.table(view).sample(fraction=frac, seed=42).select(*sel).limit(SAMPLE_ROWS)
        st.write(sample, "gold", f"{ds}__sample")

    # 9 ---- summary + findings
    pg.stage(8, "Computing quality score and findings")
    total_cells = silver_rows * len(business)
    missing = sum(p["nulls"] for p in prof.values())
    typed_checked = sum(prof[c]["non_null"] + prof[c]["type_mismatch"] for c in business
                        if prof[c]["type_mismatch"] or kinds[c] in NUMERIC_KINDS | {"datetime", "boolean"})
    mism = sum(p["type_mismatch"] for p in prof.values())
    comp = {
        "completeness": 1 - missing / total_cells if total_cells else 1.0,
        "uniqueness": 1 - dups / bronze_rows,
        "validity": 1 - mism / typed_checked if typed_checked else 1.0,
        "row_validity": 1 - q_rows / bronze_rows,
    }
    score = sum(comp.values()) / len(comp)
    kind_counts: dict[str, int] = {}
    for c in business:
        kind_counts[kinds[c]] = kind_counts.get(kinds[c], 0) + 1
    if empty_cols:
        notes.append(f"{len(empty_cols)} column(s) were completely empty and were dropped: {', '.join(empty_cols)}.")
    summary = {
        "dataset_id": ds, "company": meta.company, "filename": meta.label, "kind": meta.kind,
        "size_bytes": meta.size_bytes, "run_id": run_id, "processed_at": _now(), "profile_version": PROFILE_VERSION,
        "bronze_rows": bronze_rows, "silver_rows": silver_rows, "quarantined_rows": q_rows,
        "duplicates_removed": dups, "columns_in": len(src_cols), "columns_out": len(business),
        "empty_columns": empty_cols, "missing_cells": missing, "total_cells": total_cells,
        "type_mismatch_cells": mism, "quality_components": comp, "quality_score": score,
        "kind_counts": kind_counts, "renamed_columns": renamed, "trend": trend_info, "notes": notes,
        "dq_rules": [{"rule": m.rule, "severity": m.severity, "rows_failed": m.rows_failed,
                      "pass_rate": float(m.pass_rate)} for m in dq.metrics],
    }
    summary["findings"] = findings(summary, list(prof.values()), corr_rows, cat_rows, trend_rows)
    st.write(spark.createDataFrame([(ds, json.dumps(summary, default=str))], "dataset_id string, summary_json string"),
             "gold", f"{ds}__summary")
    pg.detail("Report ready", 1, 1)
    return summary


def findings(summary: dict, profile: list[dict], corr: list, cats: list, trend: list) -> list[dict]:
    """Deterministic, rule-based statements drawn from the computed statistics (no AI involved)."""
    out = []

    def add(level, title, text):
        out.append({"level": level, "title": title, "text": text})

    comp = summary["quality_components"]["completeness"]
    worst = max(profile, key=lambda p: p["null_pct"], default=None)
    if worst and worst["nulls"]:
        add("warn" if worst["null_pct"] >= 0.2 else "info", "Missing values",
            f"{1 - comp:.1%} of cells are empty. '{worst['column']}' has the most gaps: "
            f"{worst['nulls']:,} of {summary['silver_rows']:,} rows ({worst['null_pct']:.1%}).")
    else:
        add("good", "Complete data", "No missing values in any column after cleaning.")
    if summary["duplicates_removed"]:
        add("warn" if summary["duplicates_removed"] / summary["bronze_rows"] >= 0.05 else "info", "Duplicates",
            f"{summary['duplicates_removed']:,} exact duplicate rows "
            f"({summary['duplicates_removed'] / summary['bronze_rows']:.1%}) were removed.")
    mm = max(profile, key=lambda p: p["type_mismatch"], default=None)
    if mm and mm["type_mismatch"]:
        add("warn", "Type mismatches",
            f"'{mm['column']}' is {mm['kind']} but {mm['type_mismatch']:,} value(s) could not be parsed and are NULL.")
    strong = sorted([c for c in corr if c[2] is not None and abs(c[2]) >= 0.5 and c[3] >= 10],
                    key=lambda c: -abs(c[2]))
    if strong:
        a, b, r, n = strong[0]
        add("info", "Strongest correlation",
            f"'{a}' and '{b}' have Pearson r = {r:+.2f} over {n:,} rows "
            f"({'positive' if r > 0 else 'negative'}; correlation is not causation).")
    num = [p for p in profile if p.get("outliers_iqr")]
    if num:
        o = max(num, key=lambda p: p["outliers_iqr"] / max(p["non_null"], 1))
        add("info", "Outliers",
            f"'{o['column']}' has {o['outliers_iqr']:,} value(s) outside the 1.5×IQR fences "
            f"[{o['iqr_low']:.4g}, {o['iqr_high']:.4g}] ({o['outliers_iqr'] / o['non_null']:.1%}); "
            f"{o.get('outliers_z') or 0:,} are more than 3σ from the mean.")
    skewed = [p for p in profile if p.get("skewness") is not None and abs(p["skewness"]) >= 1]
    if skewed:
        s = max(skewed, key=lambda p: abs(p["skewness"]))
        add("info", "Skewed distribution",
            f"'{s['column']}' is {'right' if s['skewness'] > 0 else 'left'}-skewed (skewness {s['skewness']:.2f}); "
            f"its median {s['median']:.4g} is a better 'typical' value than the mean {s['mean']:.4g}.")
    dom = [c for c in cats if c[4] == 1 and c[3] >= 0.6]
    if dom:
        c = max(dom, key=lambda x: x[3])
        add("info", "Dominant category", f"'{c[1]}' accounts for {c[3]:.1%} of non-empty values in '{c[0]}'.")
    rows = [t for t in trend if t[3] == "_rows"]
    if len(rows) >= 5:
        full = rows[1:-1]  # the first and last period may only be partly covered by the data
        first, last = full[0][5], full[-1][5]
        if first:
            add("info", "Trend",
                f"Records per {rows[0][1]} on '{rows[0][0]}' went from {first:,.0f} ({full[0][2][:10]}) to "
                f"{last:,.0f} ({full[-1][2][:10]}), {(last - first) / first:+.1%} across {len(full)} periods "
                "(first and last period excluded as they may be partial).")
    return out


def _log_run(spark, st, run_id, meta, status, started, pg, counts, error) -> None:
    try:
        fin = datetime.now(timezone.utc)
        st.write(spark.createDataFrame(
            [(run_id, meta.dataset_id, meta.label, status, started, fin, (fin - started).total_seconds(),
              counts.get("bronze_rows"), counts.get("silver_rows"), pg.timings_json(), error)], RUN_SCHEMA),
            "ops", "processing_runs", mode="append")
    except Exception:  # never hide the original error behind a logging failure
        log.exception("could not record processing run")


def load_summary(st: Storage, dataset_id: str) -> dict:
    row = st.read("gold", f"{dataset_id}__summary").first()
    return json.loads(row["summary_json"]) if row else {}
