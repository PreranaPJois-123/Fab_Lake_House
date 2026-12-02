import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from components import charts as C
from components import ui
from utils import metrics as M
from utils import state

v, rng = state.version(), state.date_range()
health, spc, td, ev = M.tool_health(v), M.spc(v), M.tool_daily(v), M.events(v)

if health is None or spc is None:
    ui.page_header("Operations", "Tool Health Monitoring", "")
    ui.empty("gold.tool_health or gold.sensor_spc is not available")
    st.stop()

win = (health["window_start"].iloc[0], health["window_end"].iloc[0])
base = sorted(spc.loc[spc["is_baseline"], "process_date"].unique())
ui.page_header("Operations", "Tool Health Monitoring",
               "Equipment status from statistical process control and peer-tool yield comparison. Status is "
               "computed by the pipeline over its health window; charts follow the sidebar date range.",
               [("Health window", f"{win[0]:%b %d}–{win[1]:%b %d}"),
                ("SPC baseline", f"{base[0]:%b %d}–{base[-1]:%b %d}" if base else "—")])

counts = health["health_status"].value_counts()
ooc_days = spc[spc["out_of_control"]]
ui.kpis([
    dict(label="Tools monitored", value=M.fmt_int(len(health)), icon="tool", tone="neutral",
         sub=f"{health['tool_type'].nunique()} tool types · 4 sensors each"),
    dict(label="ALERT", value=M.fmt_int(counts.get("ALERT", 0)), icon="alert", tone="critical",
         sub="SPC out of control and yield ≤ −2 pp vs peers"),
    dict(label="WATCH", value=M.fmt_int(counts.get("WATCH", 0)), icon="pulse", tone="warning",
         sub="SPC out of control or low yield"),
    dict(label="OK", value=M.fmt_int(counts.get("OK", 0)), icon="check", tone="good", sub="In control, yield in line"),
    dict(label="NO DATA", value=M.fmt_int(counts.get("NO_DATA", 0)), icon="missing", tone="neutral",
         sub="No wafers processed in window"),
    dict(label="Out-of-control sensor-days", value=M.fmt_int(len(ooc_days)), icon="pulse", tone="warning",
         sub=f"{ooc_days['tool_id'].nunique()} tool(s) · whole run, excl. baseline"),
])

for _, a in health[health["health_status"] == "ALERT"].iterrows():
    ui.callout("critical", f"{a['tool_id']} · {a['tool_type']} · {a['fab_area']}", ui.esc(a["recommendation"]))

# ---- status board ----
with ui.card("th_board"):
    ui.card_head("Equipment status board", "Wafers processed and yield vs peers in the health window")
    rows_html = []
    for t in ["LITHO", "ETCH", "CVD", "CMP", "IMPLANT"]:
        tiles = []
        for _, r in health[health["tool_type"] == t].sort_values("tool_id").iterrows():
            st_ = r["health_status"]
            delta = "—" if pd.isna(r["yield_delta_pp"]) else f"{r['yield_delta_pp']:+.2f} pp"
            wafers = "—" if pd.isna(r["wafers"]) else f"{int(r['wafers']):,}"
            tiles.append(
                f'<div class="tool {st_.lower()}"><div class="tool-head"><span class="tool-id">{ui.esc(r["tool_id"])}'
                f'</span>{ui.badge(st_)}</div><div class="tool-meta"><span>{ui.esc(r["fab_area"])}</span>'
                f'<span>wafers <b>{wafers}</b></span></div><div class="tool-meta"><span>vs peers</span>'
                f'<b>{delta}</b></div></div>')
        if tiles:
            rows_html.append(f'<div class="tool-row"><div class="tool-type">{t}</div>{"".join(tiles)}</div>')
    ui.html_block(f'<div class="tool-grid">{"".join(rows_html)}</div>')

st.write("")
tab_spc, tab_perf, tab_util, tab_drift, tab_tbl = st.tabs(
    ["SPC monitor", "Equipment performance", "Tool utilization", "ETCH-02 drift analysis", "Tool comparison"])

# ---- SPC ----
with tab_spc:
    tool_ids = sorted(spc["tool_id"].unique())
    default = health.iloc[0]["tool_id"] if len(health) else tool_ids[0]
    c1, c2 = st.columns([1, 1])
    tool = c1.selectbox("Tool", tool_ids, index=tool_ids.index(default) if default in tool_ids else 0)
    param = c2.selectbox("Sensor", M.SENSORS, format_func=lambda p: M.SENSOR_LABEL[p])
    s = spc[(spc["tool_id"] == tool) & (spc["parameter"] == param)].sort_values("process_date")
    s = s[M.in_range(s["process_date"], rng)]
    with ui.card("th_spc"):
        ui.card_head(f"{tool} · {M.SENSOR_LABEL[param]} — control chart",
                     "Daily mean vs ±3σ limits from the baseline window. Red markers are out-of-control days "
                     "(mean outside limits, or >5% of readings and ≥3 readings beyond them).")
        if s.empty:
            ui.empty("No SPC rows for this tool in the selected period", "")
        else:
            ucl, lcl, mu = s["ucl"].iloc[0], s["lcl"].iloc[0], s["baseline_mean"].iloc[0]
            fig = go.Figure()
            fig.add_hrect(y0=lcl, y1=ucl, fillcolor="rgba(148,163,184,0.06)", line_width=0)
            for val, name, dash in [(ucl, "UCL +3σ", "dash"), (lcl, "LCL −3σ", "dash"), (mu, "Baseline mean", "dot")]:
                fig.add_hline(y=val, line=dict(color=C.AXIS, width=1, dash=dash),
                              annotation_text=name, annotation_position="right",
                              annotation_font=dict(size=10, color=C.TEXT3))
            # raw readings behind the daily mean
            if ev is not None:
                raw = ev[(ev["tool_id"] == tool) & M.in_range(ev["process_date"], rng)]
                fig.add_trace(go.Box(x=raw["process_date"], y=raw[param], name="Readings", boxpoints=False,
                                     marker_color="#3a4a6a", line_width=1, fillcolor="rgba(58,74,106,0.25)",
                                     hoverinfo="skip"))
            fig.add_scatter(x=s["process_date"], y=s["daily_mean"], mode="lines+markers", name="Daily mean",
                            line_color=C.SERIES[0],
                            marker=dict(color=[C.CRITICAL if o else C.SERIES[0] for o in s["out_of_control"]],
                                        size=[11 if o else 7 for o in s["out_of_control"]]),
                            customdata=s[["shift_sigma", "ooc_count", "n", "ooc_rate"]],
                            hovertemplate="%{x|%b %d}<br>Mean <b>%{y:.4g}</b><br>Shift %{customdata[0]:+.2f}σ"
                                          "<br>%{customdata[1]} of %{customdata[2]} readings beyond limits"
                                          "<extra></extra>")
            for _, r in s[s["out_of_control"]].iterrows():
                fig.add_annotation(x=r["process_date"], y=r["daily_mean"], text=f"{r['shift_sigma']:+.1f}σ",
                                   showarrow=False, yshift=14, font=dict(size=10, color=C.TEXT))
            fig.update_xaxes(tickformat="%b %d", dtick="D1", type="date")
            fig.update_yaxes(title_text=M.SENSOR_LABEL[param])
            fig.update_layout(margin=dict(r=90))
            C.show(fig, "th_spc_chart", 380)
            st.dataframe(s[["process_date", "n", "daily_mean", "rolling_3d_mean", "shift_sigma", "ooc_count",
                            "ooc_rate", "is_baseline", "out_of_control"]], hide_index=True, width="stretch",
                         column_config={"process_date": "Date", "n": "Readings",
                                        "daily_mean": st.column_config.NumberColumn("Daily mean", format="%.5g"),
                                        "rolling_3d_mean": st.column_config.NumberColumn("Rolling 3d", format="%.5g"),
                                        "shift_sigma": st.column_config.NumberColumn("Shift (σ)", format="%+.2f"),
                                        "ooc_count": "Beyond limits",
                                        "ooc_rate": st.column_config.NumberColumn("Beyond rate", format="percent"),
                                        "is_baseline": "Baseline", "out_of_control": "Out of control"})

# ---- performance heatmap ----
with tab_perf:
    with ui.card("th_heat"):
        ui.card_head("Daily yield vs peer tools (pp)",
                     "Gold tool_daily_yield: each tool's wafer yield minus the yield of the other tools of its "
                     "type that day. Blue is better than peers, red is worse.")
        if td is None:
            ui.empty("gold.tool_daily_yield not available", "")
        else:
            d = td[M.in_range(td["process_date"], rng)]
            order = (d[["tool_type", "tool_id"]].drop_duplicates()
                     .assign(o=lambda x: x["tool_type"].map({t: i for i, t in enumerate(C.TYPE_COLORS)}))
                     .sort_values(["o", "tool_id"])["tool_id"].tolist())
            piv = d.pivot_table(index="tool_id", columns="process_date", values="yield_delta_pp").reindex(order)
            wpiv = d.pivot_table(index="tool_id", columns="process_date", values="wafers").reindex(order)
            lim = float(max(abs(piv.min().min()), abs(piv.max().max()), 1))
            fig = go.Figure(go.Heatmap(
                z=piv.values, x=[c.strftime("%b %d") for c in piv.columns], y=piv.index, zmid=0, zmin=-lim, zmax=lim,
                colorscale=C.DIVERGING, xgap=2, ygap=2, customdata=wpiv.values,
                colorbar=dict(title=dict(text="pp", font=dict(size=11)), thickness=10, outlinewidth=0),
                hovertemplate="<b>%{y}</b> · %{x}<br>%{z:+.2f} pp vs peers<br>%{customdata:,} wafers<extra></extra>"))
            fig.update_yaxes(autorange="reversed", showgrid=False)
            C.show(fig, "th_heat_chart", 560, legend=False)

# ---- utilization ----
with tab_util:
    with ui.card("th_util"):
        ui.card_head("Tool load — wafer passes in the selected period",
                     "Distinct wafers each tool processed (Silver process_events). The data has no tool capacity "
                     "or uptime, so this is load and share of its tool type, not % utilization.")
        if ev is None:
            ui.empty("silver.process_events not available", "")
        else:
            tp = M.tool_throughput(ev[M.in_range(ev["process_date"], rng)])
            idle = sorted(set(health["tool_id"]) - set(tp["tool_id"]))
            fig = go.Figure()
            for t, col in C.TYPE_COLORS.items():
                d = tp[tp["tool_type"] == t].sort_values("tool_id")
                fig.add_bar(x=d["tool_id"], y=d["wafer_passes"], name=t, marker_color=col, marker_cornerradius=4,
                            customdata=d[["share_of_type", "lots"]],
                            hovertemplate="<b>%{x}</b><br>%{y:,} wafers · %{customdata[1]} lots"
                                          "<br>%{customdata[0]:.1%} of " + t + " load<extra></extra>")
            fig.update_yaxes(title_text="Wafers processed")
            C.show(fig, "th_util_chart", 340)
            if idle:
                ui.callout("info", "Idle equipment", f"{', '.join(idle)} processed no wafers in this period.")

# ---- ETCH-02 drift ----
with tab_drift:
    alert_tools = health.loc[health["health_status"] == "ALERT", "tool_id"].tolist()
    focus = alert_tools[0] if alert_tools else "ETCH-02"
    ftype = health.loc[health["tool_id"] == focus, "tool_type"]
    ftype = ftype.iloc[0] if len(ftype) else "ETCH"
    peers = sorted(health.loc[health["tool_type"] == ftype, "tool_id"])
    s = spc[(spc["parameter"] == "temperature_c") & spc["tool_id"].isin(peers)]
    s = s[M.in_range(s["process_date"], rng)]
    c1, c2 = st.columns(2, gap="medium")
    with c1, ui.card("th_drift_sigma"):
        ui.card_head(f"{ftype} chamber temperature shift (σ from baseline)",
                     f"{focus} against the other {ftype} tools; dashed line is the +3σ control limit")
        fig = go.Figure()
        for i, t in enumerate(peers):
            d = s[s["tool_id"] == t].sort_values("process_date")
            fig.add_scatter(x=d["process_date"], y=d["shift_sigma"], name=t, mode="lines+markers",
                            line=dict(color=C.SERIES[i], width=3 if t == focus else 1.5),
                            opacity=1 if t == focus else 0.7,
                            hovertemplate=f"<b>{t}</b><br>%{{x|%b %d}}<br>%{{y:+.2f}}σ<extra></extra>")
        fig.add_hline(y=3, line=dict(color=C.CRITICAL, width=1, dash="dash"))
        fig.add_hline(y=0, line=dict(color=C.AXIS, width=1))
        fig.update_xaxes(tickformat="%b %d", dtick="D1")
        fig.update_yaxes(title_text="Shift (σ)")
        C.show(fig, "th_drift_sigma_chart", 320)
    with c2, ui.card("th_drift_yield"):
        ui.card_head(f"Yield of wafers processed: {focus} vs peers", "Gold tool_daily_yield")
        if td is not None:
            d = td[(td["tool_id"] == focus) & M.in_range(td["process_date"], rng)].sort_values("process_date")
            fig = go.Figure()
            fig.add_scatter(x=d["process_date"], y=d["peer_avg_yield"], name=f"Other {ftype} tools",
                            mode="lines+markers", line_color=C.SERIES[1],
                            hovertemplate="%{x|%b %d}<br>Peers %{y:.2%}<extra></extra>")
            fig.add_scatter(x=d["process_date"], y=d["avg_yield"], name=focus, mode="lines+markers",
                            line_color=C.SERIES[0], customdata=d["yield_delta_pp"],
                            hovertemplate="%{x|%b %d}<br>" + focus + " %{y:.2%}<br>%{customdata:+.2f} pp<extra></extra>")
            if len(d):
                last = d.iloc[-1]
                fig.add_annotation(x=last["process_date"], y=(last["avg_yield"] + last["peer_avg_yield"]) / 2,
                                   text=f"{last['yield_delta_pp']:+.1f} pp", showarrow=False, xshift=-30,
                                   font=dict(size=11, color=C.TEXT))
            fig.update_xaxes(tickformat="%b %d", dtick="D1")
            C.pct_axis(fig, digits=0).update_yaxes(title_text="Wafer yield")
            C.show(fig, "th_drift_yield_chart", 320)
    drift = spc[(spc["tool_id"] == focus) & (spc["parameter"] == "temperature_c")].sort_values("process_date")
    if len(drift):
        first = drift[drift["out_of_control"]]
        if len(first):
            f0 = first.iloc[0]
            ui.callout("warning", "How the drift was detected",
                       f"{focus} temperature first went out of control on <b>{f0['process_date']:%b %d}</b> "
                       f"(shift {f0['shift_sigma']:+.2f}σ, {int(f0['ooc_count'])} of {int(f0['n'])} readings beyond "
                       f"limits) and reached <b>{drift['shift_sigma'].max():+.2f}σ</b> by "
                       f"{drift.loc[drift['shift_sigma'].idxmax(), 'process_date']:%b %d}. Baseline mean "
                       f"{drift['baseline_mean'].iloc[0]:.2f} °C, UCL {drift['ucl'].iloc[0]:.2f} °C.")

# ---- comparison table ----
with tab_tbl:
    t = health[["tool_id", "tool_type", "fab_area", "status", "health_status", "wafers", "avg_yield",
                "peer_avg_yield", "yield_delta_pp", "yield_delta_pp_adjusted", "share_wafers_via_alarmed_tools",
                "ooc_parameters", "max_abs_shift_sigma", "recommendation"]]
    st.dataframe(t, hide_index=True, width="stretch", height=560, column_config={
        "tool_id": "Tool", "tool_type": "Type", "fab_area": "Area", "status": "Master status",
        "health_status": "Health", "wafers": "Wafers",
        "avg_yield": st.column_config.NumberColumn("Yield", format="percent"),
        "peer_avg_yield": st.column_config.NumberColumn("Peer yield", format="percent"),
        "yield_delta_pp": st.column_config.NumberColumn("Δ vs peers (pp)", format="%+.2f"),
        "yield_delta_pp_adjusted": st.column_config.NumberColumn("Δ adjusted (pp)", format="%+.2f"),
        "share_wafers_via_alarmed_tools": st.column_config.NumberColumn("Via alarmed tools", format="percent"),
        "ooc_parameters": "OOC sensors", "max_abs_shift_sigma": st.column_config.NumberColumn("Max |shift| σ", format="%.2f"),
        "recommendation": st.column_config.TextColumn("Recommendation", width="large")})
    st.download_button("Download tool health (CSV)", t.to_csv(index=False).encode(), "tool_health.csv",
                       "text/csv", icon=":material/download:")
