"""FAB-LAKEHOUSE: Semiconductor Manufacturing Intelligence Platform.

A read-only Streamlit front end over the outputs of the fab-lakehouse pipeline
(``python -m fablake.pipeline --conf conf/local.yml``); it never writes to that lakehouse.
The "Company Workspaces" pages upload company datasets into their own per-company lakehouses
(``data/companies/<company>/``) and process them with PySpark (``fablake.profiling``).

    streamlit run app/streamlit_app.py --server.port 8501
"""

from __future__ import annotations

import streamlit as st

st.set_page_config(page_title="FAB-LAKEHOUSE · Manufacturing Intelligence", page_icon="◎",
                   layout="wide", initial_sidebar_state="expanded")

from components import ui  # noqa: E402
from utils import data as D  # noqa: E402
from utils import metrics as M  # noqa: E402

ui.inject_css()

PAGES = {
    "Overview": [
        st.Page("views/executive.py", title="Executive Overview", icon=":material/space_dashboard:", default=True),
        st.Page("views/production.py", title="Production Analytics", icon=":material/factory:"),
    ],
    "Operations": [
        st.Page("views/tool_health.py", title="Tool Health Monitoring", icon=":material/precision_manufacturing:"),
        st.Page("views/anomaly.py", title="Anomaly Intelligence", icon=":material/troubleshoot:"),
    ],
    "Data Platform": [
        st.Page("views/data_quality.py", title="Data Quality Center", icon=":material/verified:"),
        st.Page("views/lakehouse.py", title="Lakehouse Explorer", icon=":material/account_tree:"),
        st.Page("views/reports.py", title="Reports & Exports", icon=":material/download:"),
    ],
    "Company Workspaces": [
        st.Page("views/workspace.py", title="Company Data Workspace", icon=":material/domain:"),
        st.Page("views/compare.py", title="Company Comparison", icon=":material/compare_arrows:"),
    ],
}
nav = st.navigation(PAGES, position="hidden")

v = D.data_version()
st.session_state["_data_version"] = v

with st.sidebar:
    ui.html_block(
        '<div class="brand"><div class="brand-mark">'
        '<svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="#fff" stroke-width="1.8">'
        '<circle cx="12" cy="12" r="8.5"/><path d="M12 3.5v17M3.5 12h17" opacity=".55"/>'
        '<rect x="8.5" y="8.5" width="7" height="7" rx="1" fill="rgba(255,255,255,.22)"/></svg></div>'
        '<div><div class="brand-name">FAB-LAKEHOUSE</div>'
        '<div class="brand-tag">Semiconductor Manufacturing<br>Intelligence Platform</div></div></div>')

    for section, pages in PAGES.items():
        ui.html_block(f'<div class="nav-section">{section}</div>')
        for p in pages:
            st.page_link(p, label=p.title, icon=p.icon)

    span = M.data_dates(v) if D.lake_available() else None
    if span:
        ui.html_block('<div class="side-label">Global date filter</div>')
        rng = st.date_input("Date range", value=span,
                            min_value=span[0], max_value=span[1], key="_date_widget",
                            label_visibility="collapsed", format="YYYY-MM-DD")
        if isinstance(rng, (tuple, list)) and len(rng) == 2:
            st.session_state["_date_range"] = (rng[0], rng[1])
        elif isinstance(rng, (tuple, list)) and len(rng) == 1:
            st.caption("Select an end date to apply the range.")

    run = D.latest_run(v) if D.lake_available() else None
    ui.html_block('<div class="side-label">Pipeline</div>')
    if run:
        dur = (run["finished_at"] - run["started_at"]).total_seconds()
        started = D.run_started_utc(run["run_id"])
        started_row = (f'<div class="row"><span>Started</span><span>{started:%Y-%m-%d %H:%M} UTC</span></div>'
                       if started else "")
        ui.html_block(
            '<div class="side-card">'
            f'<div class="row"><span>Last run</span>{ui.badge(run["status"])}</div>'
            f'<div class="row"><span>Run ID</span><span>{ui.esc(run["run_id"][:15])}</span></div>'
            + started_row +
            f'<div class="row"><span>Duration</span><span>{dur:.1f} s</span></div>'
            f'<div class="row"><span>Storage</span><span>{ui.esc(D.TABLE_FORMAT)} · local</span></div></div>')
    else:
        ui.html_block('<div class="side-card">No pipeline run found in <span class="mono">ops.pipeline_runs</span>.</div>')
    if st.button("Reload data", icon=":material/refresh:", width="stretch"):
        st.cache_data.clear()
        st.rerun()

nav.run()
