"""Derived metrics. Every number here is computed from pipeline tables; nothing is hard-coded.

Definitions (shown in the UI next to each figure):

* **Wafers processed**  distinct wafers with at least one valid process event in Silver.
* **Wafers tested**     wafers with a valid wafer-sort record (Gold ``wafer_yield``).
* **Wafer yield**       die-weighted: sum(good_die) / sum(total_die).
* **Die fail rate**     share of tested die in non-PASS bins (Silver ``wafer_bins``).
* **Valid-record rate** 1 - quarantined / bronze rows, over all entities (Ops ``reconciliation``).
"""

from __future__ import annotations

from datetime import date

import pandas as pd
import streamlit as st

from . import data as D

SENSORS = ["temperature_c", "pressure_torr", "rf_power_w", "gas_flow_sccm"]
SENSOR_LABEL = {"temperature_c": "Temperature (°C)", "pressure_torr": "Pressure (Torr)",
                "rf_power_w": "RF power (W)", "gas_flow_sccm": "Gas flow (sccm)"}
STATUS_ORDER = {"ALERT": 0, "WATCH": 1, "OK": 2, "NO_DATA": 3}


@st.cache_data(show_spinner=False)
def events(_v: float) -> pd.DataFrame | None:
    df = D.read("silver", "process_events",
                ("event_id", "lot_id", "wafer_id", "step_seq", "step_name", "tool_id", "chamber_id",
                 "event_ts", *SENSORS), _v=_v)
    if df is None:
        return None
    df["process_date"] = pd.to_datetime(df["event_ts"]).dt.date
    return df


@st.cache_data(show_spinner=False)
def wafer_yield(_v: float) -> pd.DataFrame | None:
    wy = D.read("gold", "wafer_yield", _v=_v)
    lots = D.read("silver", "lots", ("lot_id", "start_ts"), _v=_v)
    if wy is None:
        return None
    wy["test_date"] = pd.to_datetime(wy["test_date"]).dt.date
    if lots is not None:
        lots = lots.assign(lot_start_date=pd.to_datetime(lots["start_ts"]).dt.date)[["lot_id", "lot_start_date"]]
        wy = wy.merge(lots, on="lot_id", how="left")
    return wy


@st.cache_data(show_spinner=False)
def lot_summary(_v: float) -> pd.DataFrame | None:
    ls = D.read("gold", "lot_summary", _v=_v)
    if ls is None:
        return None
    ls["lot_start_date"] = pd.to_datetime(ls["start_ts"]).dt.date
    return ls


@st.cache_data(show_spinner=False)
def spc(_v: float) -> pd.DataFrame | None:
    s = D.read("gold", "sensor_spc", _v=_v)
    if s is not None:
        s["process_date"] = pd.to_datetime(s["process_date"]).dt.date
    return s


@st.cache_data(show_spinner=False)
def tool_daily(_v: float) -> pd.DataFrame | None:
    t = D.read("gold", "tool_daily_yield", _v=_v)
    if t is not None:
        t["process_date"] = pd.to_datetime(t["process_date"]).dt.date
    return t


@st.cache_data(show_spinner=False)
def tool_health(_v: float) -> pd.DataFrame | None:
    h = D.read("gold", "tool_health", _v=_v)
    if h is None:
        return None
    h["_order"] = h["health_status"].map(STATUS_ORDER).fillna(9)
    return h.sort_values(["_order", "yield_delta_pp"], na_position="last").drop(columns="_order")


def die_yield(df: pd.DataFrame) -> float | None:
    tot = df["total_die"].sum() if df is not None and len(df) else 0
    return None if not tot else float(df["good_die"].sum() / tot)


def data_dates(v: float) -> tuple[date, date] | None:
    """Full span of dates present in the data (process events and wafer tests)."""
    ev, wy = events(v), wafer_yield(v)
    ds_ = []
    if ev is not None and len(ev):
        ds_ += [ev["process_date"].min(), ev["process_date"].max()]
    if wy is not None and len(wy):
        ds_ += [wy["test_date"].min(), wy["test_date"].max()]
    return (min(ds_), max(ds_)) if ds_ else None


def in_range(s: pd.Series, rng: tuple[date, date] | None) -> pd.Series:
    if not rng:
        return pd.Series(True, index=s.index)
    return (s >= rng[0]) & (s <= rng[1])


@st.cache_data(show_spinner=False)
def fail_bins(_v: float) -> pd.DataFrame | None:
    b = D.read("silver", "wafer_bins", _v=_v)
    if b is None:
        return None
    return b.groupby(["bin", "category"], as_index=False)["die_count"].sum().sort_values("bin")


def reconciliation(v: float) -> pd.DataFrame | None:
    r = D.read("ops", "reconciliation", _v=v)
    if r is None or r.empty:
        return None
    latest = r.sort_values("checked_at").groupby("entity").tail(1)
    order = {"tools": 0, "lots": 1, "process_events": 2, "wafer_tests": 3}
    return latest.sort_values("entity", key=lambda s: s.map(order)).reset_index(drop=True)


def dq_results(v: float) -> pd.DataFrame | None:
    r = D.read("ops", "dq_results", _v=v)
    if r is None or r.empty:
        return None
    return r


def valid_record_rate(rec: pd.DataFrame | None) -> float | None:
    if rec is None or rec["bronze_rows"].sum() == 0:
        return None
    return float(1 - rec["quarantined_rows"].sum() / rec["bronze_rows"].sum())


def daily_production(ev: pd.DataFrame, wy: pd.DataFrame | None) -> pd.DataFrame:
    """Wafers starting the route (step 1) per day, and wafers tested + yield per day."""
    started = (ev[ev["step_seq"] == 1].groupby("process_date")["wafer_id"].nunique()
               .rename("wafers_started"))
    out = started.to_frame()
    if wy is not None:
        t = wy.groupby("test_date").agg(wafers_tested=("wafer_id", "count"), good=("good_die", "sum"),
                                        total=("total_die", "sum"))
        t["yield"] = t["good"] / t["total"]
        out = out.join(t[["wafers_tested", "yield"]], how="outer")
    out.index.name = "date"
    return out.reset_index()


def tool_throughput(ev: pd.DataFrame) -> pd.DataFrame:
    """Wafer passes per tool, and each tool's share of its tool type's load."""
    g = ev.groupby(["step_name", "tool_id"]).agg(wafer_passes=("wafer_id", "nunique"),
                                                 lots=("lot_id", "nunique")).reset_index()
    g["share_of_type"] = g["wafer_passes"] / g.groupby("step_name")["wafer_passes"].transform("sum")
    return g.rename(columns={"step_name": "tool_type"})


def fmt_int(x) -> str:
    return "—" if x is None or pd.isna(x) else f"{int(x):,}"


def fmt_pct(x, digits: int = 2) -> str:
    return "—" if x is None or pd.isna(x) else f"{x * 100:.{digits}f}%"


def fmt_pp(x) -> str:
    return "—" if x is None or pd.isna(x) else f"{x:+.2f} pp"
