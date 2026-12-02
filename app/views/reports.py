import json
from datetime import datetime

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from components import charts as C
from components import ui
from utils import data as D
from utils import metrics as M
from utils import state

v, rng = state.version(), state.date_range()
ui.page_header("Data Platform", "Reports & Exports",
               "Gold CSV exports written by the pipeline (for Power BI / Excel), charts and the pipeline run log.",
               [("Export folder", str(D.EXPORTS.relative_to(D.ROOT)))])

files = D.export_files()
csvs = [f for f in files if f.suffix == ".csv"]
pngs = [f for f in files if f.suffix == ".png"]

tab_csv, tab_summary, tab_charts, tab_runs = st.tabs(["CSV exports", "Production summary", "Charts", "Pipeline runs"])

with tab_csv:
    if not csvs:
        ui.empty("No CSV exports found", "The pipeline writes them when <code>export_csv_path</code> is set in "
                 "<code>conf/local.yml</code>.")
    else:
        meta = []
        for f in csvs:
            df = D.read_csv(str(f), _v=v)
            meta.append(dict(file=f.name, rows=len(df), columns=len(df.columns), size_kb=f.stat().st_size / 1024,
                             modified=datetime.fromtimestamp(f.stat().st_mtime)))
        st.dataframe(pd.DataFrame(meta), hide_index=True, width="stretch", column_config={
            "file": "File", "rows": st.column_config.NumberColumn("Rows", format="localized"), "columns": "Columns",
            "size_kb": st.column_config.NumberColumn("Size (KB)", format="%.1f"),
            "modified": st.column_config.DatetimeColumn("Written", format="YYYY-MM-DD HH:mm")})
        c1, c2 = st.columns([2, 1])
        pick = c1.selectbox("Preview export", [f.name for f in csvs],
                            index=[f.name for f in csvs].index("tool_health.csv") if any(f.name == "tool_health.csv" for f in csvs) else 0)
        f = next(x for x in csvs if x.name == pick)
        with c2:
            st.write("")
            st.download_button(f"Download {pick}", f.read_bytes(), pick, "text/csv", icon=":material/download:",
                               width="stretch")
        st.dataframe(D.read_csv(str(f), _v=v), hide_index=True, width="stretch", height=420)
        with st.expander("Download all exports", icon=":material/folder_zip:"):
            cols = st.columns(3)
            for i, f in enumerate(csvs):
                cols[i % 3].download_button(f.name, f.read_bytes(), f.name, "text/csv", key=f"dl_{f.name}",
                                            icon=":material/description:", width="stretch")

with tab_summary:
    wy = M.wafer_yield(v)
    if wy is None:
        ui.empty("gold.wafer_yield not available")
    else:
        w = wy[M.in_range(wy["lot_start_date"], rng)]
        s = (w.groupby(["lot_start_date", "product_id"])
             .agg(lots=("lot_id", "nunique"), wafers=("wafer_id", "count"), good_die=("good_die", "sum"),
                  total_die=("total_die", "sum")).reset_index())
        s["yield"] = s["good_die"] / s["total_die"]
        st.caption(f"Lots started {state.range_label()}, grouped by day and product (Gold wafer_yield).")
        st.dataframe(s, hide_index=True, width="stretch", height=380, column_config={
            "lot_start_date": "Lot start date", "product_id": "Product",
            "good_die": st.column_config.NumberColumn("Good die", format="localized"),
            "total_die": st.column_config.NumberColumn("Die tested", format="localized"),
            "yield": st.column_config.NumberColumn("Yield", format="percent")})
        st.download_button("Download production summary (CSV)", s.to_csv(index=False).encode(),
                           "production_summary.csv", "text/csv", icon=":material/download:")

        fig = go.Figure()
        for p, col in C.PRODUCT_COLORS.items():
            d = s[s["product_id"] == p]
            if len(d):
                fig.add_scatter(x=d["lot_start_date"], y=d["yield"], name=p, mode="lines+markers", line_color=col,
                                hovertemplate=f"<b>{p}</b><br>%{{x|%b %d}}<br>%{{y:.2%}}<extra></extra>")
        C.pct_axis(fig).update_xaxes(tickformat="%b %d", dtick="D1")
        C.finish(fig, 340)
        with ui.card("rep_chart"):
            ui.card_head("Product yield by lot start date", "Use the camera icon for PNG, or download the interactive HTML")
            st.plotly_chart(fig, key="rep_chart_fig", config=C.CONFIG, width="stretch", theme=None)
            st.download_button("Download interactive chart (HTML)",
                               fig.to_html(include_plotlyjs="cdn", full_html=True).encode(),
                               "product_yield_chart.html", "text/html", icon=":material/insert_chart:")

with tab_charts:
    src = pngs or ([D.ROOT / "docs" / "etch02_drift.png"] if (D.ROOT / "docs" / "etch02_drift.png").exists() else [])
    if not src:
        ui.empty("No chart images found", "Render one with <code>python scripts/plot_drift.py --out "
                 "data/exports/etch02_drift.png</code>.")
    for p in src:
        with ui.card(f"png_{p.stem}"):
            ui.card_head(p.name, f"{p.relative_to(D.ROOT)} · rendered by scripts/plot_drift.py from Gold tables")
            st.image(str(p), width="stretch")
            st.download_button(f"Download {p.name}", p.read_bytes(), p.name, "image/png", key=f"dl_{p.name}",
                               icon=":material/image:")
    st.caption("Every interactive chart in the dashboard also has a PNG download in its toolbar (camera icon).")

with tab_runs:
    runs = D.read("ops", "pipeline_runs", _v=v)
    if runs is None or runs.empty:
        ui.empty("ops.pipeline_runs is empty")
    else:
        runs = runs.sort_values("started_at", ascending=False)
        runs["duration_s"] = (runs["finished_at"] - runs["started_at"]).dt.total_seconds()
        runs["started_utc"] = runs["run_id"].map(D.run_started_utc)
        st.dataframe(runs[["run_id", "status", "layers", "started_utc", "duration_s"]], hide_index=True,
                     width="stretch", column_config={
                         "started_utc": st.column_config.DatetimeColumn("Started (UTC, from run ID)",
                                                                        format="YYYY-MM-DD HH:mm:ss"),
                         "duration_s": st.column_config.NumberColumn("Duration (s)", format="%.1f")})
        st.caption("Start time is taken from the run ID. The stored started_at / finished_at are shifted by the "
                   "machine's UTC offset (naive UTC datetimes read as local time by Spark); durations are unaffected.")
        pick = st.selectbox("Run", runs["run_id"].tolist())
        r = runs[runs["run_id"] == pick].iloc[0]
        summ = json.loads(r["summary_json"] or "{}")
        c1, c2 = st.columns(2, gap="medium")
        with c1, ui.card("run_bronze"):
            ui.card_head("Bronze ingest", "Files found / newly loaded per source")
            if summ.get("bronze"):
                st.dataframe(pd.DataFrame(summ["bronze"]), hide_index=True, width="stretch")
            else:
                st.caption("Bronze not run in this execution.")
        with c2, ui.card("run_gold"):
            ui.card_head("Gold summary", "Baseline, health window and tool status counts")
            g = summ.get("gold") or {}
            if g:
                ui.html_block(
                    '<table class="tbl"><tbody>'
                    f'<tr><td>Baseline dates</td><td class="mono">{", ".join(g.get("baseline_dates", []))}</td></tr>'
                    f'<tr><td>Health window</td><td class="mono">{", ".join(g.get("health_window", []))}</td></tr>'
                    + "".join(f'<tr><td>{ui.badge(k)}</td><td class="mono">{n}</td></tr>'
                              for k, n in sorted(g.get("tool_status_counts", {}).items()))
                    + "</tbody></table>")
            else:
                st.caption("Gold not run in this execution.")
        with ui.card("run_silver"):
            ui.card_head("Silver results", "Rows, quarantine, duplicates and failed rules per entity")
            if summ.get("silver"):
                sv = pd.DataFrame(summ["silver"])
                sv["failed_rules"] = sv["failed_rules"].apply(lambda d: ", ".join(f"{k}: {n}" for k, n in d.items()))
                st.dataframe(sv, hide_index=True, width="stretch")
        with st.expander("Raw run summary (JSON)", icon=":material/data_object:"):
            st.json(summ, expanded=False)
        ingest = D.read("bronze", "_ingest_manifest", _v=v)
        if ingest is not None:
            with st.expander(f"Bronze ingest manifest · {len(ingest)} files", icon=":material/inventory_2:"):
                st.dataframe(ingest, hide_index=True, width="stretch")
