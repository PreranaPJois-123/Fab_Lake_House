import plotly.graph_objects as go
import streamlit as st
from components import charts as C
from components import ui
from utils import metrics as M
from utils import state

v, rng = state.version(), state.date_range()
ui.page_header("Overview", "Production Analytics",
               "Lot- and product-level output, yield and cycle time. Filter by product, priority or lot; "
               "the date range comes from the sidebar and applies to the lot start date.",
               [("Period", state.range_label())])

ls, wy = M.lot_summary(v), M.wafer_yield(v)
if ls is None or wy is None:
    ui.empty("gold.lot_summary or gold.wafer_yield is not available")
    st.stop()

f1, f2, f3 = st.columns([2, 1.2, 1.6])
products = sorted(ls["product_id"].dropna().unique())
sel_p = f1.multiselect("Products", products, default=products, placeholder="All products")
prios = sorted(ls["priority"].dropna().unique())
sel_r = f2.multiselect("Priority", prios, default=prios, placeholder="All priorities")
q = f3.text_input("Search lot ID", placeholder="e.g. L1105", help="Case-insensitive substring match on lot_id")

lsf = ls[M.in_range(ls["lot_start_date"], rng) & ls["product_id"].isin(sel_p or products)
         & ls["priority"].isin(sel_r or prios)]
if q:
    lsf = lsf[lsf["lot_id"].str.contains(q.strip(), case=False, regex=False)]
wyf = wy[wy["lot_id"].isin(lsf["lot_id"])]

if lsf.empty:
    ui.empty("No lots match the current filters", "Widen the date range or clear the product, priority or lot filters.")
    st.stop()

y = M.die_yield(wyf)
ui.kpis([
    dict(label="Lots", value=M.fmt_int(len(lsf)), icon="box", sub=f"{lsf['priority'].eq('HOT').sum()} HOT priority"),
    dict(label="Wafers tested", value=M.fmt_int(len(wyf)), icon="wafer",
         sub=f"{M.fmt_int(wyf['total_die'].sum())} die tested"),
    dict(label="Wafer yield", value=M.fmt_pct(y), icon="yield", tone="good", sub="Die-weighted, filtered lots"),
    dict(label="Median cycle time", value=f"{lsf['cycle_time_h'].median():.2f} h", icon="clock", tone="neutral",
         sub=f"P90 {lsf['cycle_time_h'].quantile(0.9):.2f} h · lot start to end"),
    dict(label="Slow lots", value=M.fmt_int(lsf["is_slow_lot"].sum()), icon="alert", tone="warning",
         sub="Slowest 5% within product (percent_rank ≥ 0.95)"),
])

c1, c2 = st.columns(2, gap="medium")
with c1, ui.card("prod_volume"):
    ui.card_head("Daily production volume by product", "Wafers tested, by lot start date")
    g = wyf.groupby(["lot_start_date", "product_id"]).size().rename("wafers").reset_index()
    fig = go.Figure()
    for p in [p for p in products if p in set(g["product_id"])]:
        d = g[g["product_id"] == p]
        fig.add_bar(x=d["lot_start_date"], y=d["wafers"], name=p, marker_color=C.PRODUCT_COLORS.get(p),
                    marker_line=dict(width=2, color=C.SURFACE),
                    hovertemplate=f"<b>{p}</b><br>%{{x|%b %d}}<br>%{{y:,}} wafers<extra></extra>")
    fig.update_layout(barmode="stack")
    fig.update_xaxes(tickformat="%b %d", dtick="D1")
    fig.update_yaxes(title_text="Wafers")
    C.show(fig, "prod_volume", 300)
with c2, ui.card("prod_yield"):
    ui.card_head("Product-wise yield trend", "Die-weighted yield by lot start date")
    g = wyf.groupby(["lot_start_date", "product_id"]).agg(good=("good_die", "sum"), total=("total_die", "sum"),
                                                          wafers=("wafer_id", "count")).reset_index()
    g["yield"] = g["good"] / g["total"]
    fig = go.Figure()
    for p in [p for p in products if p in set(g["product_id"])]:
        d = g[g["product_id"] == p]
        fig.add_scatter(x=d["lot_start_date"], y=d["yield"], name=p, mode="lines+markers",
                        line_color=C.PRODUCT_COLORS.get(p), customdata=d["wafers"],
                        hovertemplate=f"<b>{p}</b><br>%{{x|%b %d}}<br>%{{y:.2%}} yield"
                                      "<br>%{customdata:,} wafers<extra></extra>")
    fig.update_xaxes(tickformat="%b %d", dtick="D1")
    C.pct_axis(fig, digits=0).update_yaxes(title_text="Yield")
    C.show(fig, "prod_yield", 300)

c1, c2 = st.columns([1.35, 1], gap="medium")
with c1, ui.card("prod_scatter"):
    ui.card_head("Lot cycle time vs lot yield", "One dot per lot. Hover for lot details.")
    fig = go.Figure()
    for p in [p for p in products if p in set(lsf["product_id"])]:
        d = lsf[lsf["product_id"] == p]
        fig.add_scatter(x=d["cycle_time_h"], y=d["lot_yield"], mode="markers", name=p,
                        marker=dict(size=8, color=C.PRODUCT_COLORS.get(p), opacity=0.85,
                                    line=dict(width=1.5, color=C.SURFACE)),
                        customdata=d[["lot_id", "priority", "wafers_tested"]],
                        hovertemplate="<b>%{customdata[0]}</b> · " + p + "<br>Cycle %{x:.2f} h<br>"
                                      "Yield %{y:.2%}<br>%{customdata[1]} · %{customdata[2]} wafers<extra></extra>")
    fig.update_xaxes(title_text="Cycle time (h)", showgrid=True)
    C.pct_axis(fig, digits=0).update_yaxes(title_text="Lot yield")
    C.show(fig, "prod_scatter", 320)
with c2, ui.card("prod_prio"):
    ui.card_head("Cycle time by priority", "Distribution of lot cycle time (hours)")
    fig = go.Figure()
    for i, r in enumerate(prios):
        d = lsf[lsf["priority"] == r]
        if len(d):
            fig.add_box(x=d["cycle_time_h"], name=r, marker_color=(C.SERIES[6], C.SERIES[4])[i % 2], boxpoints=False,
                        line_width=1.5, fillcolor="rgba(0,0,0,0)", orientation="h",
                        hovertemplate=f"<b>{r}</b><br>%{{x:.2f}} h<extra></extra>")
    fig.update_xaxes(title_text="Cycle time (h)", showgrid=True)
    C.show(fig, "prod_prio", 320, legend=False)

with ui.card("prod_products"):
    ui.card_head("Product comparison", "Filtered lots, aggregated per product")
    g = wyf.groupby("product_id").agg(wafers=("wafer_id", "count"), good=("good_die", "sum"),
                                      total=("total_die", "sum"), wafer_yield_p10=("yield", lambda s: s.quantile(0.1)))
    g["yield"] = g["good"] / g["total"]
    lg = lsf.groupby("product_id").agg(lots=("lot_id", "count"), cycle_p50=("cycle_time_h", "median"),
                                      lot_yield_min=("lot_yield", "min"))
    t = lg.join(g).reset_index()[["product_id", "lots", "wafers", "total", "yield", "wafer_yield_p10",
                                  "lot_yield_min", "cycle_p50"]]
    st.dataframe(t, hide_index=True, width="stretch", column_config={
        "product_id": "Product", "lots": "Lots",
        "wafers": st.column_config.NumberColumn("Wafers", format="localized"),
        "total": st.column_config.NumberColumn("Die tested", format="localized"),
        "yield": st.column_config.NumberColumn("Yield", format="percent"),
        "wafer_yield_p10": st.column_config.NumberColumn("Wafer yield P10", format="percent"),
        "lot_yield_min": st.column_config.NumberColumn("Worst lot yield", format="percent"),
        "cycle_p50": st.column_config.NumberColumn("Median cycle (h)", format="%.2f")})

with st.expander(f"Lot-level detail · {len(lsf):,} lots", expanded=False, icon=":material/table_rows:"):
    cols = ["lot_id", "product_id", "priority", "start_ts", "end_ts", "cycle_time_h", "wafers_tested",
            "good_die", "total_die", "lot_yield", "cycle_time_pct_rank", "is_slow_lot"]
    out = lsf[cols].sort_values("start_ts")
    st.dataframe(out, hide_index=True, width="stretch", height=380, column_config={
        "lot_id": "Lot", "product_id": "Product", "priority": "Priority",
        "start_ts": st.column_config.DatetimeColumn("Start", format="YYYY-MM-DD HH:mm"),
        "end_ts": st.column_config.DatetimeColumn("End", format="YYYY-MM-DD HH:mm"),
        "cycle_time_h": st.column_config.NumberColumn("Cycle (h)", format="%.2f"),
        "wafers_tested": "Wafers", "good_die": "Good die", "total_die": "Die",
        "lot_yield": st.column_config.NumberColumn("Lot yield", format="percent"),
        "cycle_time_pct_rank": st.column_config.NumberColumn("Cycle pct rank", format="%.3f"),
        "is_slow_lot": st.column_config.CheckboxColumn("Slow lot")})
    st.download_button("Download filtered lots (CSV)", out.to_csv(index=False).encode(), "lots_filtered.csv",
                       "text/csv", icon=":material/download:")
