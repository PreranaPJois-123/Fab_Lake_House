"""Read-only access to the outputs of the fab-lakehouse pipeline.

Nothing here writes to disk. Paths come from the same ``conf/local.yml`` the pipeline uses, so the
dashboard always reads exactly what ``python -m fablake.pipeline`` produced:

* ``<base_path>/<layer>/<table>``  Parquet tables (Bronze, Silver, Quarantine, Gold, Ops)
* ``<export_csv_path>/*.csv``       Gold CSV exports
* ``<landing_path>/_meta/generation_manifest.json``  defects the generator injected

When a table is missing (pipeline not run yet) the loaders return ``None`` and the pages show an
empty state instead of inventing numbers.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
import pyarrow.dataset as ds
import streamlit as st
import yaml

ROOT = Path(__file__).resolve().parents[2]
CONF_FILE = Path(os.environ.get("FABLAKE_CONF", ROOT / "conf" / "local.yml"))
LAYERS = ["bronze", "silver", "quarantine", "gold", "ops"]


def _conf() -> dict:
    try:
        return yaml.safe_load(CONF_FILE.read_text()) or {}
    except OSError:
        return {}


def _resolve(p: str | None, default: str) -> Path:
    path = Path(p or default)
    return path if path.is_absolute() else ROOT / path


CONF = _conf()
LAKE = _resolve(CONF.get("base_path"), "data/lakehouse")
EXPORTS = _resolve(CONF.get("export_csv_path"), "data/exports")
LANDING = _resolve(CONF.get("landing_path"), "data/landing")
TABLE_FORMAT = CONF.get("table_format", "parquet")


@dataclass
class TableInfo:
    layer: str
    name: str
    path: Path
    rows: int
    files: int
    size_bytes: int
    partitions: list[str]
    schema: list[tuple[str, str]]
    is_delta: bool


def data_version() -> float:
    """Changes whenever the pipeline writes a new run, so cached reads refresh after a rerun."""
    runs = LAKE / "ops" / "pipeline_runs"
    if not runs.exists():
        return 0.0
    return max((f.stat().st_mtime for f in runs.rglob("*") if f.is_file()), default=0.0)


def _is_delta(path: Path) -> bool:
    return (path / "_delta_log").is_dir()


def _dataset(path: Path) -> ds.Dataset:
    # Spark writes _SUCCESS / .crc side files; the default ignore_prefixes ('.', '_') skips them.
    return ds.dataset(path, format="parquet", partitioning="hive")


def table_path(layer: str, table: str) -> Path:
    return LAKE / layer / table


def list_tables(layer: str) -> list[str]:
    d = LAKE / layer
    if not d.is_dir():
        return []
    return sorted(p.name for p in d.iterdir() if p.is_dir() and not p.name.startswith("."))


@st.cache_data(show_spinner=False)
def table_info(layer: str, table: str, _v: float = 0.0) -> TableInfo | None:
    path = table_path(layer, table)
    if not path.is_dir():
        return None
    files = [f for f in path.rglob("*.parquet")]
    parts = sorted({p.name for p in path.iterdir() if p.is_dir() and "=" in p.name})
    if _is_delta(path):
        return TableInfo(layer, table, path, -1, len(files), sum(f.stat().st_size for f in files),
                         parts, [], True)
    try:
        dset = _dataset(path)
    except Exception:
        return None
    return TableInfo(layer, table, path, dset.count_rows(), len(files),
                     sum(f.stat().st_size for f in files), parts,
                     [(f.name, str(f.type)) for f in dset.schema], False)


def _clean(df: pd.DataFrame) -> pd.DataFrame:
    """Turn Arrow list columns into readable strings and Arrow dates into pandas datetimes."""
    for c in df.columns:
        s = df[c]
        if s.dtype == object and len(s) and s.map(lambda v: hasattr(v, "__len__") and not isinstance(v, str)
                                                  and not isinstance(v, (bytes, dict))).any():
            df[c] = s.map(_fmt_list)
    return df


def _fmt_list(v):
    if v is None or isinstance(v, float):
        return v
    try:
        items = list(v)
    except TypeError:
        return v
    return ", ".join(str(x) if not isinstance(x, dict) else json.dumps(x) for x in items)


@st.cache_data(show_spinner=False)
def read(layer: str, table: str, columns: tuple[str, ...] | None = None, _v: float = 0.0,
         raw_lists: bool = False) -> pd.DataFrame | None:
    """Read a lakehouse table into pandas. Returns None if it does not exist or is a Delta table."""
    path = table_path(layer, table)
    if not path.is_dir() or _is_delta(path):
        return None
    try:
        df = _dataset(path).to_table(columns=list(columns) if columns else None).to_pandas()
    except Exception:
        return None
    return df if raw_lists else _clean(df)


@st.cache_data(show_spinner=False)
def null_counts(layer: str, table: str, _v: float = 0.0) -> pd.DataFrame | None:
    """Null count per column, computed on the Arrow table (no sampling)."""
    path = table_path(layer, table)
    if not path.is_dir() or _is_delta(path):
        return None
    t = _dataset(path).to_table()
    return pd.DataFrame({"column": t.column_names,
                         "nulls": [t.column(c).null_count for c in t.column_names],
                         "rows": t.num_rows})


@st.cache_data(show_spinner=False)
def manifest(_v: float = 0.0) -> dict | None:
    f = LANDING / "_meta" / "generation_manifest.json"
    try:
        return json.loads(f.read_text())
    except (OSError, ValueError):
        return None


def export_files() -> list[Path]:
    if not EXPORTS.is_dir():
        return []
    return sorted(p for p in EXPORTS.iterdir() if p.suffix.lower() in {".csv", ".png"})


@st.cache_data(show_spinner=False)
def read_csv(path: str, _v: float = 0.0) -> pd.DataFrame:
    return pd.read_csv(path)


def landing_files() -> list[Path]:
    if not LANDING.is_dir():
        return []
    return sorted(p for p in LANDING.iterdir() if p.is_file())


def lake_available() -> bool:
    return (LAKE / "gold").is_dir() and (LAKE / "ops").is_dir()


def run_started_utc(run_id: str):
    """Start time encoded in the run ID (``YYYYmmddTHHMMSS-xxxxxx``, generated in UTC by the pipeline).

    ``ops.pipeline_runs.started_at`` is written from a naive UTC datetime that Spark interprets in the
    machine's local time zone, so on a non-UTC machine the stored value is shifted. The run ID is not.
    """
    from datetime import datetime
    try:
        return datetime.strptime(str(run_id)[:15], "%Y%m%dT%H%M%S")
    except ValueError:
        return None


def latest_run(v: float) -> dict | None:
    runs = read("ops", "pipeline_runs", _v=v)
    if runs is None or runs.empty:
        return None
    r = runs.sort_values("started_at").iloc[-1].to_dict()
    try:
        r["summary"] = json.loads(r.get("summary_json") or "{}")
    except ValueError:
        r["summary"] = {}
    return r
