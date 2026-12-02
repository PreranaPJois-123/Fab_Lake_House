"""Company workspace access for the dashboard.

Uploads and processing go through ``fablake.workspace`` / ``fablake.profiling`` (PySpark). The pages
only ever read the small Gold / Ops tables those produce (profiles, distributions, a capped scatter
sample), never the uploaded rows themselves, so large datasets are not pushed into the browser.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import streamlit as st

from utils.data import ROOT

if str(ROOT / "src") not in sys.path:  # works without `pip install -e .` too
    sys.path.insert(0, str(ROOT / "src"))

from fablake import profiling  # noqa: E402,F401  (re-exported for the pages)
from fablake.workspace import MAX_COMPANY_NAME, DatasetMeta, Workspace, WorkspaceError, inspect_file  # noqa: E402,F401

WS_ROOT = Path(os.environ.get("FABLAKE_WORKSPACE", ROOT / "data" / "companies"))
GOLD_PARTS = ["summary", "profile", "categories", "histogram", "correlation", "trend", "sample"]


def ws() -> Workspace:
    return Workspace(WS_ROOT)


def _ensure_java() -> None:
    """Spark needs a JDK. Use JAVA_HOME if set, else the project-local JDK in .tools/ (see README)."""
    if os.environ.get("JAVA_HOME"):
        return
    for home in sorted((ROOT / ".tools").glob("jdk-*/Contents/Home")) + sorted((ROOT / ".tools").glob("jdk-*/bin/..")):
        if (home / "bin" / "java").exists():
            os.environ["JAVA_HOME"] = str(home.resolve())
            os.environ["PATH"] = f"{home.resolve() / 'bin'}{os.pathsep}{os.environ.get('PATH', '')}"
            return


@st.cache_resource(show_spinner=False)
def spark():
    """One local Spark session for the whole app (same builder as the fab pipeline)."""
    _ensure_java()
    from fablake.storage import get_spark
    return get_spark("parquet", app_name="fablake-workspaces")


def _table_path(company: str, layer: str, table: str) -> Path:
    return ws().lakehouse_path(company) / layer / table


@st.cache_data(show_spinner=False, max_entries=256)
def _read(path: str, stamp: str) -> pd.DataFrame | None:
    p = Path(path)
    if not p.exists():
        return None
    try:
        return pq.read_table(p).to_pandas()
    except Exception:
        return None


def gold(meta: DatasetMeta) -> dict:
    """All Gold tables of one processed dataset; the cache key is the run that produced them."""
    out = {}
    for part in GOLD_PARTS:
        out[part] = _read(str(_table_path(meta.company, "gold", f"{meta.dataset_id}__{part}")), meta.last_run_id or "")
    s = out.pop("summary")
    import json
    out["summary"] = json.loads(s.iloc[0]["summary_json"]) if s is not None and len(s) else None
    return out


def ops(company: str, table: str, stamp: str) -> pd.DataFrame | None:
    return _read(str(_table_path(company, "ops", table)), stamp)


def history_stamp(company: str) -> str:
    """Changes whenever a run is appended to the company's ops tables."""
    p = _table_path(company, "ops", "processing_runs")
    if not p.exists():
        return "none"
    return str(max((f.stat().st_mtime_ns for f in p.rglob("*.parquet")), default=0))


def fmt_bytes(n: int | float | None) -> str:
    if n is None:
        return "—"
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:,.0f} {unit}" if unit == "B" else f"{n:,.1f} {unit}"
        n /= 1024
    return f"{n:.1f} GB"


def fmt_num(x, digits: int = 4) -> str:
    if x is None or (isinstance(x, float) and pd.isna(x)):
        return "—"
    x = float(x)
    if x.is_integer() and abs(x) < 1e15:
        return f"{int(x):,}"
    return f"{x:,.{digits}g}" if abs(x) < 1e-3 or abs(x) >= 1e6 else f"{x:,.{max(digits - 2, 2)}f}"


KIND_LABEL = {"integer": "Integer", "decimal": "Decimal", "datetime": "Date / time", "boolean": "Boolean",
              "categorical": "Categorical", "text": "Free text", "identifier": "Identifier", "empty": "Empty"}
STATUS_BADGE = {"processed": "PASS", "failed": "FAILED", "processing": "WATCH", "uploaded": "NO_DATA"}
STATUS_LABEL = {"processed": "Processed", "failed": "Failed", "processing": "Processing", "uploaded": "Not processed"}
