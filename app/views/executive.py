import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from components import charts as C
from components import ui
from utils import data as D
from utils import metrics as M
from utils import state

v, rng = state.version(), state.date_range()
ui.page_header("Overview", "Executive Overview",
               "Fab output, yield and equipment health for the selected period, computed from the Gold and "
               "Ops tables of the latest pipeline run.",
               [("Period", state.range_label())])

if not D.lake_available():
    ui.empty("No lakehouse data found")
    st.stop()

with st.spinner("Loading production data…"):
    ev, wy, health = M.events(v), M.wafer_yield(v), M.tool_health(v)
    rec, bins, tools = M.reconciliation(v), M.fail_bins(v), D.read("silver", "tools", _v=v)
if ev is None or wy is None:
    ui.empty("Silver or Gold tables are missing")
    st.stop()

evf = ev[M.in_range(ev["process_date"], rng)]
wyf = wy[M.in_range(wy["test_date"], rng)]
y = M.die_yield(wyf)
active = tools[tools["status"] == "ACTIVE"]["tool_id"].nunique() if tools is not None else None
running = evf["tool_id"].nunique()
dq = M.valid_record_rate(rec)
top_fail = None
if bins is not None:
    f = bins[bins["category"] != "PASS"].sort_values("die_count", ascending=False)
    top_fail = f.iloc[0]["category"] if len(f) else None

ui.kpis([
    dict(label="Wafers processed", value=M.fmt_int(evf["wafer_id"].nunique()), icon="wafer",
         sub=f"{M.fmt_int(evf['lot_id'].nunique())} lots with process events"),
    dict(label="Wafer yield", value=M.fmt_pct(y), icon="yield", tone="good",
         sub=f"Die-weighted · {M.fmt_int(len(wyf))} wafers tested"),
    dict(label="Production volume", value=M.fmt_int(wyf["total_die"].sum()), icon="box",
         sub=f"Die tested · {M.fmt_int(wyf['good_die'].sum())} good"),
    dict(label="Die fail rate", value=M.fmt_pct(None if y is None else 1 - y), icon="x", tone="warning",
         sub=f"Non-PASS bins · top mode {top_fail.replace('_', ' ').title() if top_fail else '—'}"),
    dict(label="Active tools", value=f"{running} / {active if active is not None else '—'}", icon="tool",
         tone="neutral", sub="Running in period / ACTIVE in master"),
    dict(label="Data quality score", value=M.fmt_pct(dq), icon="shield", tone="good",
         sub="Valid-record rate · latest run, all entities"),
])

alerts = health[health["health_status"] == "ALERT"] if health is not None else pd.DataFrame()
for _, a in alerts.iterrows():
    ui.callout("critical", f"{a['tool_id']} · ALERT", ui.esc(a["recommendation"]) +
               f' <span style="color:var(--text-3)">· health window {a["window_start"]:%b %d}–'
               f'{a["window_end"]:%b %d}</span>')

daily = M.daily_production(evf, wyf)
c1, c2 = st.columns(2, gap="medium")
with c1, ui.card("exec_prod"):
    ui.card_head("Daily production", "Wafers starting the route (step 1, LITHO) per process day")
    d = daily.dropna(subset=["wafers_started"])
    if d.empty:
        ui.empty("No process events in the selected period", "")
    else:
        fig = go.Figure(go.Bar(x=d["date"], y=d["wafers_started"], marker_color=C.SERIES[0],
                               marker_cornerradius=4, name="Wafers started",
                               hovertemplate="%{x|%b %d}<br><b>%{y:,}</b> wafers started<extra></extra>"))
        fig.update_xaxes(tickformat="%b %d", dtick="D1")
        fig.update_yaxes(title_text="Wafers")
        C.show(fig, "exec_prod", 290, legend=False)
with c2, ui.card("exec_yield"):
    ui.card_head("Daily wafer yield", "Die-weighted yield of wafers tested each day")
    d = daily.dropna(subset=["yield"])
    if d.empty:
        ui.empty("No wafer tests in the selected period", "")
    else:
        fig = go.Figure(go.Scatter(x=d["date"], y=d["yield"], mode="lines+markers", name="Yield",
                                   line_color=C.SERIES[0], customdata=d["wafers_tested"],
                                   hovertemplate="%{x|%b %d}<br><b>%{y:.2%}</b> yield"
                                                 "<br>%{customdata:,} wafers tested<extra></extra>"))
        lo = d.loc[d["yield"].idxmin()]
        fig.add_annotation(x=lo["date"], y=lo["yield"], text=f"Low {lo['yield']:.2%}", showarrow=False,
                           yshift=-16, font=dict(size=11, color=C.TEXT2))
        fig.update_xaxes(tickformat="%b %d", dtick="D1")
        C.pct_axis(fig, digits=1).update_yaxes(title_text="Yield")
        C.show(fig, "exec_yield", 290, legend=False)

# ---- tool ranking (Gold tool_health, fixed health window) ----
if health is not None:
    h = health[health["wafers"].notna()].copy()
    alarmed = h["ooc_parameters"].fillna("").astype(str).str.len() > 0
    h["judged_pp"] = h["yield_delta_pp"].where(alarmed, h["yield_delta_pp_adjusted"].fillna(h["yield_delta_pp"]))

    def rank_list(df: pd.DataFrame) -> str:
        rows = []
        for i, (_, r) in enumerate(df.iterrows(), 1):
            cls = "delta-up" if r["judged_pp"] >= 0 else "delta-down"
            rows.append(f'<div class="rank-row"><span class="rank-n">{i:02d}</span>'
                        f'<span class="rank-id">{ui.esc(r["tool_id"])}<small>{ui.esc(r["tool_type"])}</small></span>'
                        f'<span class="rank-v"><span class="{cls}">{r["judged_pp"]:+.2f} pp</span>'
                        f'&nbsp;&nbsp;{ui.badge(r["health_status"])}</span></div>')
        return "".join(rows)

    win = f'{h["window_start"].iloc[0]:%b %d}–{h["window_end"].iloc[0]:%b %d}'
    cap = (f"Yield vs peer tools of the same type, health window {win}. In-control tools are measured on "
           "wafers that never touched an alarmed tool (confounding-adjusted).")
    c1, c2 = st.columns(2, gap="medium")
    with c1, ui.card("exec_top"):
        ui.card_head("Top-performing tools", cap)
        ui.html_block(rank_list(h.sort_values("judged_pp", ascending=False).head(5)))
    with c2, ui.card("exec_bottom"):
        ui.card_head("Underperforming tools", cap)
        ui.html_block(rank_list(h.sort_values("judged_pp").head(5)))

# ---- performance summary per product ----
ls = M.lot_summary(v)
with ui.card("exec_summary"):
    ui.card_head("Manufacturing performance summary", "Per product, for lots started in the selected period")
    if ls is None:
        ui.empty("gold.lot_summary not available", "")
    else:
        lsf = ls[M.in_range(ls["lot_start_date"], rng)]
        wyp = wy[wy["lot_id"].isin(lsf["lot_id"])]
        g = wyp.groupby("product_id").agg(wafers=("wafer_id", "count"), good=("good_die", "sum"),
                                          total=("total_die", "sum"))
        g["yield"] = g["good"] / g["total"]
        lg = lsf.groupby("product_id").agg(lots=("lot_id", "count"), cycle_p50=("cycle_time_h", "median"),
                                          slow=("is_slow_lot", "sum"))
        tbl = lg.join(g, how="left").reset_index()
        st.dataframe(
            tbl[["product_id", "lots", "wafers", "total", "good", "yield", "cycle_p50", "slow"]],
            hide_index=True, width="stretch",
            column_config={
                "product_id": "Product", "lots": "Lots", "wafers": st.column_config.NumberColumn("Wafers tested", format="localized"),
                "total": st.column_config.NumberColumn("Die tested", format="localized"),
                "good": st.column_config.NumberColumn("Good die", format="localized"),
                "yield": st.column_config.ProgressColumn("Yield", format="percent", min_value=0.8, max_value=1.0),
                "cycle_p50": st.column_config.NumberColumn("Median cycle time (h)", format="%.2f"),
                "slow": st.column_config.NumberColumn("Slow lots (top 5%)"),
            })
