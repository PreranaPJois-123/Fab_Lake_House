import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from components import charts as C
from components import ui
from utils import data as D
from utils import metrics as M
from utils import state

v = state.version()
ui.page_header("Data Platform", "Data Quality Center",
               "Validation, quarantine, de-duplication and reconciliation results recorded by the pipeline in "
               "the Ops and Quarantine layers.", [("Scope", "Latest run · all records")])

rec, dq, man = M.reconciliation(v), M.dq_results(v), D.manifest(v)
if rec is None or dq is None:
    ui.empty("ops.reconciliation or ops.dq_results is not available")
    st.stop()

latest_run = dq.sort_values("evaluated_at")["run_id"].iloc[-1]
dql = dq[dq["run_id"] == latest_run]
LINEAGE = {"_source_file", "_ingested_at", "_batch_id"}
miss = []
for t in ("lots", "process_events"):
    n = D.null_counts("bronze", t, _v=v)
    if n is not None:
        miss.append(n[~n["column"].isin(LINEAGE)].assign(table=f"bronze.{t}"))
miss = pd.concat(miss) if miss else None

ENTITY_COLORS = {"tools": C.SERIES[0], "lots": C.SERIES[1], "process_events": C.SERIES[2], "wafer_tests": C.SERIES[3]}
tot = rec[["bronze_rows", "silver_rows", "quarantined_rows", "duplicates_removed"]].sum()
ui.kpis([
    dict(label="Records processed", value=M.fmt_int(tot["bronze_rows"]), icon="db", tone="neutral",
         sub="Bronze rows across 4 entities"),
    dict(label="Valid records", value=M.fmt_int(tot["silver_rows"]), icon="check", tone="good",
         sub="Unique rows written to Silver"),
    dict(label="Quarantined", value=M.fmt_int(tot["quarantined_rows"]), icon="x", tone="critical",
         sub="Broke ≥1 error rule; kept with reasons"),
    dict(label="Duplicates removed", value=M.fmt_int(tot["duplicates_removed"]), icon="copy", tone="warning",
         sub="Re-sent business keys, latest kept"),
    dict(label="Missing values", value=M.fmt_int(miss["nulls"].sum()) if miss is not None else "—", icon="missing",
         tone="neutral", sub="Empty fields in Bronze CSV sources"),
    dict(label="Data quality score", value=M.fmt_pct(M.valid_record_rate(rec)), icon="shield", tone="good",
         sub="1 − quarantined / processed"),
])

# ---- reconciliation ----
with ui.card("dq_recon"):
    ui.card_head("Reconciliation", "The run fails unless Bronze = Silver + Quarantined + Duplicates for every entity")
    rows = []
    for _, r in rec.iterrows():
        rhs = r["silver_rows"] + r["quarantined_rows"] + r["duplicates_removed"]
        rows.append(
            f'<tr><td class="mono">{ui.esc(r["entity"])}</td><td>{r["bronze_rows"]:,}</td><td>{r["silver_rows"]:,}</td>'
            f'<td>{r["quarantined_rows"]:,}</td><td>{r["duplicates_removed"]:,}</td><td>{rhs:,}</td>'
            f'<td>{ui.badge("PASS" if r["reconciled"] else "FAIL")}</td></tr>')
    ui.html_block('<div style="overflow-x:auto"><table class="tbl"><thead><tr><th>Entity</th><th>Bronze</th>'
                  '<th>Silver</th><th>Quarantined</th><th>Duplicates</th><th>S + Q + D</th><th>Check</th></tr></thead>'
                  f'<tbody>{"".join(rows)}</tbody></table></div>')

c1, c2 = st.columns([1.25, 1], gap="medium")
with c1, ui.card("dq_rules"):
    ui.card_head("Validation summary by rule", "Rows failing each rule in the latest run (a row can fail several)")
    d = dql[dql["rows_failed"] > 0].copy()
    d["label"] = d["entity"] + " · " + d["rule"]
    d = d.sort_values("rows_failed")
    fig = go.Figure()
    for ent, col in ENTITY_COLORS.items():
        x = d[d["entity"] == ent]
        if len(x):
            fig.add_bar(y=x["label"], x=x["rows_failed"], orientation="h", name=ent, marker_color=col,
                        marker_cornerradius=4, customdata=x[["severity", "pass_rate"]],
                        hovertemplate="<b>%{y}</b><br>%{x} rows failed<br>%{customdata[0]} rule · pass rate "
                                      "%{customdata[1]:.3%}<extra></extra>")
    fig.update_layout(barmode="overlay", bargap=0.35)
    fig.update_yaxes(categoryorder="array", categoryarray=d["label"].tolist())
    fig.update_xaxes(title_text="Rows failed", showgrid=True)
    C.show(fig, "dq_rules_chart", 440)
with c2, ui.card("dq_injected"):
    ui.card_head("Injected defects vs detected", "The generator records exactly what it corrupted "
                 "(_meta/generation_manifest.json); the pipeline must catch all of it and nothing else")
    if man is None:
        ui.empty("Generation manifest not found", "Expected at <code>data/landing/_meta/generation_manifest.json</code>")
    else:
        rows = []
        for _, r in rec.iterrows():
            m = man.get(r["entity"], {})
            ok_q = m.get("defect_rows") == r["quarantined_rows"]
            ok_d = m.get("duplicates") == r["duplicates_removed"]
            rows.append(f'<tr><td class="mono">{ui.esc(r["entity"])}</td><td>{m.get("defect_rows", "—")}</td>'
                        f'<td>{r["quarantined_rows"]}</td><td>{m.get("duplicates", "—")}</td>'
                        f'<td>{r["duplicates_removed"]}</td><td>{ui.badge("PASS" if ok_q and ok_d else "FAIL")}</td></tr>')
        ui.html_block('<div style="overflow-x:auto"><table class="tbl"><thead><tr><th>Entity</th><th>Defects injected</th>'
                      '<th>Quarantined</th><th>Dupes injected</th><th>Dupes removed</th><th>Match</th></tr></thead>'
                      f'<tbody>{"".join(rows)}</tbody></table></div>')
        kinds = [(e, k, n) for e in ("process_events", "lots", "wafer_tests")
                 for k, n in man.get(e, {}).get("defects", {}).items()]
        st.dataframe(pd.DataFrame(kinds, columns=["entity", "defect injected", "rows"]), hide_index=True,
                     width="stretch", height=300)

# ---- quarantine explorer ----
with ui.card("dq_quarantine"):
    ui.card_head("Quarantine explorer", "Rejected rows exactly as stored in the quarantine layer, with every rule they broke")
    ents = [t for t in D.list_tables("quarantine")]
    c1, c2 = st.columns([1, 2])
    ent = c1.selectbox("Entity", ents, index=ents.index("process_events") if "process_events" in ents else 0)
    q = D.read("quarantine", ent, _v=v)
    if q is None or q.empty:
        ui.empty(f"quarantine.{ent} is empty", "No rows of this entity broke an error rule.")
    else:
        reasons = sorted({x.strip() for s in q["dq_failed_rules"].dropna() for x in str(s).split(",")})
        sel = c2.multiselect("Failed rule", reasons, placeholder="All reasons")
        if sel:
            q = q[q["dq_failed_rules"].fillna("").apply(lambda s: any(r in s.split(", ") for r in sel))]
        cnt = (pd.Series([x.strip() for s in q["dq_failed_rules"].dropna() for x in str(s).split(",")])
               .value_counts().rename_axis("rule").reset_index(name="rows"))
        hide = [c for c in q.columns if c.startswith("_ref") or c in ("bins", "chambers", "_quarantined_at", "_run_id")]
        front = ["dq_failed_rules"] + [c for c in q.columns if c not in hide and c != "dq_failed_rules"]
        a, b = st.columns([3, 1])
        with a:
            st.dataframe(q[front], hide_index=True, width="stretch", height=340,
                         column_config={"dq_failed_rules": st.column_config.TextColumn("Failed rules", width="medium")})
        with b:
            st.dataframe(cnt, hide_index=True, width="stretch")
        st.download_button(f"Download quarantine.{ent} (CSV)", q[front].to_csv(index=False).encode(),
                           f"quarantine_{ent}.csv", "text/csv", icon=":material/download:")

c1, c2 = st.columns(2, gap="medium")
with c1, ui.card("dq_missing"):
    ui.card_head("Missing values by column", "Null fields in Bronze CSV sources (all strings at ingest). JSON sources "
                 "are stored as raw lines, so their missing fields surface as rule failures instead.")
    if miss is None:
        ui.empty("Bronze tables not available", "")
    else:
        m = miss[miss["nulls"] > 0][["table", "column", "nulls", "rows"]]
        if m.empty:
            ui.empty("No missing values", "")
        else:
            st.dataframe(m.assign(share=m["nulls"] / m["rows"]), hide_index=True, width="stretch",
                         column_config={"share": st.column_config.NumberColumn("Share", format="percent")})
with c2, ui.card("dq_trend"):
    ui.card_head("Data quality trend", "Pass rate per run from ops.dq_results")
    runs = dq.groupby("run_id").agg(t=("evaluated_at", "max"), checked=("rows_checked", "sum"),
                                    failed=("rows_failed", "sum")).sort_values("t")
    if len(runs) < 2:
        ui.empty(f"{len(runs)} pipeline run recorded",
                 "A trend needs at least two runs. Each run appends to ops.dq_results, so this chart fills in "
                 "as the pipeline is re-run on new landing files.")
    else:
        runs["pass"] = 1 - runs["failed"] / runs["checked"]
        fig = go.Figure(go.Scatter(x=runs["t"], y=runs["pass"], mode="lines+markers", line_color=C.SERIES[0],
                                   hovertemplate="%{x}<br>%{y:.3%} rule pass rate<extra></extra>"))
        C.pct_axis(fig, digits=2)
        C.show(fig, "dq_trend_chart", 260, legend=False)

with st.expander("All rule results (latest run)", icon=":material/rule:"):
    st.dataframe(dql[["entity", "rule", "severity", "rows_checked", "rows_failed", "pass_rate"]]
                 .sort_values(["entity", "rule"]), hide_index=True, width="stretch",
                 column_config={"pass_rate": st.column_config.NumberColumn("Pass rate", format="percent")})
