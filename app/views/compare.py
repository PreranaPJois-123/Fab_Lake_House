"""Compare processed datasets across companies, using only metrics and columns that are compatible."""

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from components import charts as C
from components import ui
from utils import companies as CO

W = CO.ws()
ui.page_header("Company Workspaces", "Company Comparison",
               "Put one processed dataset per company side by side. Dataset-level quality metrics are always "
               "comparable; columns are compared only when they have the same standardised name and a compatible "
               "type in every selected dataset.", [("Source", "Gold tables per company")])

companies = W.companies()
avail = {c.slug: c for c in companies if any(m.status == "processed" for m in W.datasets(c.slug))}
if len(avail) < 2:
    ui.empty("At least two companies with a processed dataset are needed",
             "Open <b>Company Data Workspace</b>, upload a dataset for each company and process it.")
    st.stop()

# a company keeps its colour regardless of what else is selected
COLOR = {c.slug: C.SERIES[i % len(C.SERIES)] for i, c in enumerate(companies)}
sel = st.multiselect("Companies", list(avail), default=list(avail)[:min(3, len(avail))],
                     format_func=lambda s: avail[s].name, max_selections=8, key="_cmp_companies")
if len(sel) < 2:
    ui.empty("Select at least two companies", "")
    st.stop()

cols = st.columns(len(sel))
picked = {}
for col, slug in zip(cols, sel, strict=True):
    done = [m for m in W.datasets(slug) if m.status == "processed"]
    ids = {m.dataset_id: m for m in done}
    did = col.selectbox(avail[slug].name, list(ids), format_func=lambda i, ids=ids: ids[i].label, key=f"_cmp_{slug}")
    picked[slug] = ids[did]

data = {slug: CO.gold(m) for slug, m in picked.items()}
data = {k: v for k, v in data.items() if v["summary"] is not None and v["profile"] is not None}
if len(data) < 2:
    ui.callout("warning", "Gold tables missing", "Reprocess the selected datasets.")
    st.stop()
name = {s: avail[s].name for s in data}

# ---------------------------------------------------------------- dataset level
rows = []
for slug, g in data.items():
    s = g["summary"]
    comp = s["quality_components"]
    rows.append(dict(company=name[slug], dataset=s["filename"], records=s["silver_rows"], columns=s["columns_out"],
                     quality=s["quality_score"], completeness=comp["completeness"], uniqueness=comp["uniqueness"],
                     validity=comp["validity"], row_validity=comp["row_validity"],
                     duplicate_rate=s["duplicates_removed"] / s["bronze_rows"],
                     quarantine_rate=s["quarantined_rows"] / s["bronze_rows"]))
dl = pd.DataFrame(rows)
with ui.card("cmp_ds"):
    ui.card_head("Dataset-level metrics", "Comparable for any two datasets, whatever their schema")
    st.dataframe(dl, hide_index=True, width="stretch", column_config={
        "company": "Company", "dataset": "Dataset", "records": st.column_config.NumberColumn("Clean records", format="localized"),
        "columns": "Columns", **{k: st.column_config.NumberColumn(k.replace("_", " ").capitalize(), format="percent")
                                 for k in ["quality", "completeness", "uniqueness", "validity", "row_validity",
                                           "duplicate_rate", "quarantine_rate"]}})
    metrics = ["completeness", "uniqueness", "validity", "row_validity", "quality"]
    fig = go.Figure()
    for slug in data:
        r = dl[dl["company"] == name[slug]].iloc[0]
        fig.add_bar(x=[m.replace("_", " ").capitalize() for m in metrics], y=[r[m] for m in metrics], name=name[slug],
                    marker_color=COLOR[slug], marker_cornerradius=4, marker_line=dict(width=2, color=C.SURFACE),
                    hovertemplate=f"<b>{ui.esc(name[slug])}</b><br>%{{x}}: %{{y:.2%}}<extra></extra>")
    lo = min(dl[metrics].min().min(), 0.9)
    fig.update_layout(barmode="group")
    C.pct_axis(fig, digits=0).update_yaxes(range=[max(0, lo - 0.05), 1.0], title_text="Score")
    C.show(fig, "cmp_quality", 300)
    st.caption(f"The y-axis starts at {max(0, lo - 0.05):.0%} to make differences visible.")

# ---------------------------------------------------------------- column compatibility
FAMILY = {"integer": "numeric", "decimal": "numeric", "categorical": "categorical", "boolean": "categorical",
          "datetime": "datetime", "text": "text", "identifier": "identifier"}
kinds = {slug: dict(zip(g["profile"]["column"], g["profile"]["kind"].map(FAMILY), strict=True)) for slug, g in data.items()}
shared = set.intersection(*(set(k) for k in kinds.values()))
compatible = sorted(c for c in shared if len({kinds[s][c] for s in data}) == 1)
conflict = sorted(c for c in shared if c not in compatible)
numeric = [c for c in compatible if kinds[next(iter(data))][c] == "numeric"]
categorical = [c for c in compatible if kinds[next(iter(data))][c] == "categorical"]

ui.section("Column-level comparison",
           f"{len(compatible)} compatible column(s): {len(numeric)} numeric, {len(categorical)} categorical"
           + (f" · {len(conflict)} shared name(s) with different types are excluded" if conflict else ""))
if conflict:
    detail = "; ".join(f"<b>{ui.esc(c)}</b> (" + ", ".join(f"{ui.esc(name[s])}: {kinds[s][c]}" for s in data) + ")"
                       for c in conflict[:10])
    ui.callout("warning", "Columns not compared because their types differ", detail)
if not compatible:
    ui.empty("No compatible columns",
             "These datasets share no column with the same standardised name and type, so only the dataset-level "
             "metrics above can be compared.")
    st.stop()

if numeric:
    with ui.card("cmp_num"):
        ui.card_head("Numeric columns", "Median with interquartile range (Q1–Q3) per company; table shows all statistics")
        col = st.selectbox("Column", numeric, key="_cmp_numcol")
        fig = go.Figure()
        trows = []
        for slug, g in data.items():
            r = g["profile"].set_index("column").loc[col]
            trows.append(dict(company=name[slug], values=r["non_null"], missing=r["null_pct"], min=r["min"], q1=r["q1"],
                              median=r["median"], mean=r["mean"], q3=r["q3"], max=r["max"], std=r["std"],
                              outliers=r["outliers_iqr"]))
            fig.add_scatter(x=[r["median"]], y=[name[slug]], mode="markers", name=name[slug],
                            marker=dict(size=12, color=COLOR[slug], line=dict(width=2, color=C.SURFACE)),
                            error_x=dict(type="data", symmetric=False, array=[r["q3"] - r["median"]],
                                         arrayminus=[r["median"] - r["q1"]], color=COLOR[slug], thickness=2, width=6),
                            hovertemplate=f"<b>{ui.esc(name[slug])}</b><br>median %{{x:.4g}}<br>Q1 {r['q1']:.4g} · "
                                          f"Q3 {r['q3']:.4g}<extra></extra>")
        fig.update_xaxes(title_text=col, showgrid=True)
        fig.update_yaxes(type="category")
        C.show(fig, f"cmp_num_{col}", 90 + 60 * len(data), legend=False)
        st.dataframe(pd.DataFrame(trows), hide_index=True, width="stretch", column_config={
            "company": "Company", "values": st.column_config.NumberColumn("Values", format="localized"),
            "missing": st.column_config.NumberColumn("Missing", format="percent"),
            **{k: st.column_config.NumberColumn(k.title() if len(k) > 2 else k.upper(), format="%.4g")
               for k in ["min", "q1", "median", "mean", "q3", "max", "std"]},
            "outliers": st.column_config.NumberColumn("Outliers (IQR)", format="localized")})

if categorical:
    with ui.card("cmp_cat"):
        ui.card_head("Categorical columns", "Share of non-empty values; categories outside a company's top 15 count as 0")
        col = st.selectbox("Column", categorical, key="_cmp_catcol")
        frames = []
        for slug, g in data.items():
            c = g["categories"]
            if c is not None:
                frames.append(c[c["column"] == col].assign(company=slug))
        d = pd.concat(frames) if frames else pd.DataFrame()
        if d.empty:
            ui.empty("No category counts", "")
        else:
            order = d.groupby("value")["pct"].max().sort_values(ascending=False).head(12).index.tolist()
            fig = go.Figure()
            for slug in data:
                x = d[d["company"] == slug].set_index("value")["pct"].reindex(order).fillna(0)
                fig.add_bar(x=order, y=x.values, name=name[slug], marker_color=COLOR[slug], marker_cornerradius=4,
                            marker_line=dict(width=2, color=C.SURFACE),
                            hovertemplate=f"<b>{ui.esc(name[slug])}</b><br>%{{x}}: %{{y:.1%}}<extra></extra>")
            fig.update_layout(barmode="group")
            fig.update_xaxes(type="category")
            C.pct_axis(fig, digits=0).update_yaxes(title_text="Share of values")
            C.show(fig, f"cmp_cat_{col}", 320)

other = [c for c in compatible if c not in numeric and c not in categorical]
if other:
    st.caption("Also present in every dataset (not charted): " + ", ".join(other))
