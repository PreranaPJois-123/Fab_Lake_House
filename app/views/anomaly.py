import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from components import charts as C
from components import ui
from utils import metrics as M
from utils import state

v = state.version()
ui.page_header("Operations", "Anomaly Intelligence",
               "Anomalies found by the pipeline's statistical layer, with root-cause evidence computed from the "
               "same tables.", [("Method", "SPC ±3σ · peer comparison")])

ui.callout("info", "Detection method: statistical, not machine learning",
           "Anomalies come from statistical process control (control limits = baseline mean ± 3σ over the first "
           "days of data, plus a readings-beyond-limits rate test) and from comparing each tool's yield with "
           "its peer tools. No trained ML model is part of this project, and none is implied here.")

spc, health, td, ev, wy = M.spc(v), M.tool_health(v), M.tool_daily(v), M.events(v), M.wafer_yield(v)
if spc is None or health is None:
    ui.empty("gold.sensor_spc or gold.tool_health is not available")
    st.stop()

ooc = spc[spc["out_of_control"]].sort_values(["tool_id", "parameter", "process_date"]).copy()
ooc["prev"] = ooc.groupby(["tool_id", "parameter"])["process_date"].shift()
sustained = ooc[(pd.to_datetime(ooc["process_date"]) - pd.to_datetime(ooc["prev"])).dt.days == 1]
yield_alerts = health[health["health_status"].isin(["ALERT", "WATCH"])]
nb = spc[~spc["is_baseline"]]

ui.kpis([
    dict(label="Out-of-control sensor-days", value=M.fmt_int(len(ooc)), icon="pulse", tone="warning",
         sub=f"of {M.fmt_int(len(nb))} monitored sensor-days after baseline"),
    dict(label="Tools with sensor anomalies", value=M.fmt_int(ooc["tool_id"].nunique()), icon="tool",
         tone="critical" if len(ooc) else "good", sub=", ".join(sorted(ooc["tool_id"].unique())) or "None"),
    dict(label="Sustained shifts", value=M.fmt_int(len(sustained)), icon="clock", tone="warning",
         sub="Out of control on consecutive days"),
    dict(label="Yield-related alerts", value=M.fmt_int(len(yield_alerts)), icon="alert", tone="critical",
         sub="Tool health ALERT or WATCH"),
    dict(label="Largest sensor shift", value=f"{nb['shift_sigma'].abs().max():.2f}σ" if len(nb) else "—",
         icon="yield", tone="neutral",
         sub=(lambda r: f"{r['tool_id']} · {r['parameter']} · {r['process_date']:%b %d}")(
             nb.loc[nb["shift_sigma"].abs().idxmax()]) if len(nb) else ""),
])

with ui.card("an_feed"):
    ui.card_head("Detected anomalies", "Every out-of-control sensor-day in gold.sensor_spc, newest first")
    if ooc.empty:
        ui.empty("No sensor anomalies detected", "All tools stayed inside their control limits.")
    else:
        st.dataframe(ooc[["process_date", "tool_id", "parameter", "n", "daily_mean", "baseline_mean", "ucl",
                          "shift_sigma", "ooc_count", "ooc_rate"]].sort_values("process_date", ascending=False),
                     hide_index=True, width="stretch", column_config={
                         "process_date": "Date", "tool_id": "Tool", "parameter": "Sensor", "n": "Readings",
                         "daily_mean": st.column_config.NumberColumn("Daily mean", format="%.4g"),
                         "baseline_mean": st.column_config.NumberColumn("Baseline mean", format="%.4g"),
                         "ucl": st.column_config.NumberColumn("UCL", format="%.4g"),
                         "shift_sigma": st.column_config.NumberColumn("Shift (σ)", format="%+.2f"),
                         "ooc_count": "Beyond limits",
                         "ooc_rate": st.column_config.NumberColumn("Beyond rate", format="percent")})

with ui.card("an_heat"):
    ui.card_head("Sensor deviation map", "Largest |shift| from baseline per tool and sensor after the baseline days. "
                 "Above 3σ the daily mean is outside the control limits.")
    piv = nb.assign(a=nb["shift_sigma"].abs()).pivot_table(index="parameter", columns="tool_id", values="a",
                                                           aggfunc="max").reindex(M.SENSORS)
    fig = go.Figure(go.Heatmap(z=piv.values, x=piv.columns, y=[M.SENSOR_LABEL[c].split(" (")[0] for c in piv.index],
                               colorscale=C.SEQUENTIAL, zmin=0, xgap=2, ygap=2,
                               colorbar=dict(title=dict(text="|σ|", font=dict(size=11)), thickness=10, outlinewidth=0),
                               hovertemplate="<b>%{x}</b> · %{y}<br>max |shift| %{z:.2f}σ<extra></extra>"))
    fig.update_yaxes(autorange="reversed")
    fig.update_xaxes(tickangle=-40)
    C.show(fig, "an_heat_chart", 260, legend=False)

# ---------------- root cause ----------------
ui.section("Root-cause investigation", "Evidence computed from Silver and Gold tables for each alerted tool")
alert = health[health["health_status"] == "ALERT"]
if alert.empty:
    ui.empty("No ALERT tools in the current health window", "")
for _, a in alert.iterrows():
    tool = a["tool_id"]
    params = [p.strip() for p in str(a["ooc_parameters"] or "").split(",") if p.strip()]
    param = params[0] if params else "temperature_c"
    s = spc[(spc["tool_id"] == tool) & (spc["parameter"] == param)].sort_values("process_date")
    tdy = td[td["tool_id"] == tool].sort_values("process_date") if td is not None else pd.DataFrame()
    j = s.merge(tdy[["process_date", "avg_yield", "peer_avg_yield", "wafers"]], on="process_date", how="inner")
    r = float(np.corrcoef(j["daily_mean"], j["avg_yield"])[0, 1]) if len(j) >= 3 else None
    first = s[s["out_of_control"]]

    # Die lost vs peers: wafers this tool processed after baseline, expected good die at the peer yield
    lost = None
    if ev is not None and wy is not None and td is not None:
        w = (ev[(ev["tool_id"] == tool)][["wafer_id", "process_date"]].drop_duplicates("wafer_id")
             .merge(wy[["wafer_id", "good_die", "total_die"]], on="wafer_id")
             .merge(tdy[["process_date", "peer_avg_yield"]], on="process_date"))
        w = w[w["process_date"].isin(first["process_date"])] if len(first) else w.iloc[0:0]
        lost = (w["total_die"] * w["peer_avg_yield"] - w["good_die"]).sum() if len(w) else 0
        lost_w = len(w)

    # Chamber breakdown: is the shift tool-wide or one chamber?
    ch = None
    if ev is not None and len(first):
        e = ev[ev["tool_id"] == tool]
        base_d = s.loc[s["is_baseline"], "process_date"]
        last_d = s["process_date"].max()
        ch = (e[e["process_date"].isin(base_d)].groupby("chamber_id")[param].mean().rename("baseline").to_frame()
              .join(e[e["process_date"] == last_d].groupby("chamber_id")[param].mean().rename("last_day")))
        ch["shift_sigma"] = (ch["last_day"] - ch["baseline"]) / s["baseline_std"].iloc[0]

    with ui.card(f"an_rc_{tool}"):
        st.markdown(f'<div class="card-title">{ui.esc(tool)} &nbsp;{ui.badge("ALERT")}</div>'
                    f'<div class="card-cap">{ui.esc(a["recommendation"])}</div>', unsafe_allow_html=True)
        c1, c2 = st.columns([1, 1.1], gap="large")
        with c1:
            lines = []
            if len(first):
                lines.append(f"<b>Onset.</b> {M.SENSOR_LABEL[param]} first out of control on "
                             f"{first['process_date'].iloc[0]:%b %d}, {len(first)} out-of-control day(s), peak "
                             f"{s['shift_sigma'].max():+.2f}σ.")
            if r is not None:
                lines.append(f"<b>Sensor ↔ yield.</b> Over {len(j)} days, daily mean {param} and the tool's wafer "
                             f"yield have Pearson r = <b>{r:.3f}</b> (descriptive, n={len(j)}; not a causal test).")
            if lost is not None:
                lines.append(f"<b>Impact.</b> {lost_w:,} wafers processed on out-of-control days. At the peer-tool "
                             f"yield of those days they would have produced about <b>{lost:,.0f}</b> more good die.")
            if ch is not None and len(ch):
                lines.append(f"<b>Scope.</b> All {len(ch)} chambers shifted between "
                             f"{ch['shift_sigma'].min():+.1f}σ and {ch['shift_sigma'].max():+.1f}σ on the last day, "
                             "so the cause looks tool-wide rather than one chamber."
                             if ch["shift_sigma"].min() > 3 else
                             f"<b>Scope.</b> Chamber shifts range {ch['shift_sigma'].min():+.1f}σ to "
                             f"{ch['shift_sigma'].max():+.1f}σ on the last day — check the highest chamber first.")
            ui.html_block('<div style="font-size:0.85rem;line-height:1.65;color:var(--text-2)">' +
                          "".join(f"<p style='margin:0 0 10px'>{x}</p>" for x in lines) + "</div>")
            if ch is not None and len(ch):
                st.dataframe(ch.reset_index(), hide_index=True, width="stretch", column_config={
                    "chamber_id": "Chamber", "baseline": st.column_config.NumberColumn("Baseline mean", format="%.2f"),
                    "last_day": st.column_config.NumberColumn("Last-day mean", format="%.2f"),
                    "shift_sigma": st.column_config.NumberColumn("Shift (σ)", format="%+.2f")})
        with c2:
            if len(j) >= 2:
                fig = go.Figure(go.Scatter(
                    x=j["daily_mean"], y=j["avg_yield"], mode="markers+text",
                    text=[d.strftime("%b %d") if o else "" for d, o in zip(j["process_date"], j["out_of_control"], strict=True)],
                    customdata=[d.strftime("%b %d") for d in j["process_date"]], textposition="top center",
                    textfont=dict(size=10, color=C.TEXT3),
                    marker=dict(size=10, color=[C.CRITICAL if o else C.SERIES[0] for o in j["out_of_control"]],
                                line=dict(width=1.5, color=C.SURFACE)),
                    hovertemplate="%{customdata}<br>Mean %{x:.2f}<br>Yield %{y:.2%}<extra></extra>"))
                fig.update_xaxes(title_text=f"Daily mean {M.SENSOR_LABEL[param]}", showgrid=True)
                C.pct_axis(fig, digits=0).update_yaxes(title_text=f"{tool} wafer yield")
                C.show(fig, f"an_rc_scatter_{tool}", 330, legend=False)
                st.caption("Each dot is one day. Red, labelled = out of control; blue = in control (incl. baseline days).")

# ---------------- confounding ----------------
with ui.card("an_conf"):
    ui.card_head("Confounding check: downstream tools",
                 "Raw yield gap vs peers, and the gap measured only on wafers that never passed through an alarmed "
                 "tool. A large drop toward zero means the raw gap was inherited, not caused by that tool.")
    h = health[health["yield_delta_pp_adjusted"].notna() & (health["share_wafers_via_alarmed_tools"] > 0)].copy()
    if h.empty:
        ui.empty("No tools shared wafers with an alarmed tool", "")
    else:
        h = h.sort_values("yield_delta_pp")
        fig = go.Figure()
        for _, r in h.iterrows():
            fig.add_shape(type="line", x0=r["yield_delta_pp"], x1=r["yield_delta_pp_adjusted"], y0=r["tool_id"],
                          y1=r["tool_id"], line=dict(color=C.AXIS, width=2))
        fig.add_scatter(x=h["yield_delta_pp"], y=h["tool_id"], mode="markers", name="Raw Δ vs peers",
                        marker=dict(size=10, color=C.SERIES[1], line=dict(width=1.5, color=C.SURFACE)),
                        customdata=h["share_wafers_via_alarmed_tools"],
                        hovertemplate="<b>%{y}</b><br>Raw %{x:+.2f} pp<br>%{customdata:.0%} of wafers via alarmed "
                                      "tools<extra></extra>")
        fig.add_scatter(x=h["yield_delta_pp_adjusted"], y=h["tool_id"], mode="markers", name="Adjusted Δ",
                        marker=dict(size=10, color=C.SERIES[0], line=dict(width=1.5, color=C.SURFACE)),
                        hovertemplate="<b>%{y}</b><br>Adjusted %{x:+.2f} pp<extra></extra>")
        fig.add_vline(x=0, line=dict(color=C.AXIS, width=1))
        fig.add_vline(x=-2, line=dict(color=C.CRITICAL, width=1, dash="dash"),
                      annotation_text="alert threshold −2 pp", annotation_font=dict(size=10, color=C.TEXT3))
        fig.update_xaxes(title_text="Yield vs peer tools (pp)", showgrid=True)
        C.show(fig, "an_conf_chart", 460)
        worst = h.iloc[0]
        ui.callout("good", f"{worst['tool_id']}: inherited loss, not a tool problem",
                   f"Raw gap {worst['yield_delta_pp']:+.2f} pp, but {worst['share_wafers_via_alarmed_tools']:.0%} of "
                   f"its wafers came through an alarmed tool. On the remaining wafers the gap is "
                   f"{worst['yield_delta_pp_adjusted']:+.2f} pp, so it stays <b>{worst['health_status']}</b>.")
