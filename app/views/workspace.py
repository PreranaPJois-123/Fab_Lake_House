"""Company workspace: upload datasets, run them through Bronze -> Silver -> Gold, explore the results."""

import json

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from components import charts as C
from components import cosmic, ui
from utils import companies as CO
from utils import report as R

W = CO.ws()
SS = st.session_state

ui.page_header("Company Workspaces", "Company Data Workspace",
               "Upload CSV, Excel or Parquet files for a company. Each dataset runs through the same "
               "Bronze → Silver → Gold architecture with PySpark and Spark SQL. Every number below is computed "
               "from the uploaded data; no AI or machine-learning models are used.",
               [("Engine", "PySpark · Spark SQL"), ("Storage", "Parquet · per company")])

# One fixed slot for messages, so the element tree keeps its shape between reruns (otherwise Streamlit
# leaves stale copies of shifted elements on screen while a long processing run is in progress).
with st.container():
    for kind, title, body in SS.pop("_ws_flash", []):
        ui.callout(kind, title, body)


# ---------------------------------------------------------------- company selection
@st.dialog("Add a company")
def add_company_dialog():
    st.caption("Each company gets its own isolated folder for uploads, lakehouse tables and reports.")
    with st.form("add_company", border=False):
        name = st.text_input("Company name", max_chars=CO.MAX_COMPANY_NAME,
                             placeholder="e.g. Northwind Semiconductors")
        if st.form_submit_button("Create company", type="primary", width="stretch"):
            try:
                c = W.add_company(name)
            except CO.WorkspaceError as e:
                st.error(str(e))
            else:
                SS["_company_pending"] = c.slug
                SS["_ws_flash"] = [("good", f"Company '{c.name}' created", "Upload a first dataset below.")]
                st.rerun()


companies = W.companies()
if "_company_pending" in SS:
    SS["_company"] = SS.pop("_company_pending")

if not companies:
    ui.empty("No companies yet", "Create a company workspace, then upload its CSV, XLSX or Parquet files.")
    if st.button("Add company", icon=":material/add_business:", type="primary"):
        add_company_dialog()
    st.stop()

names = {c.slug: c.name for c in companies}
if SS.get("_company") not in names:
    SS["_company"] = companies[0].slug
c1, c2 = st.columns([4, 1], vertical_alignment="bottom")
slug = c1.selectbox("Company", list(names), format_func=names.get, key="_company",
                    help="Datasets, processing history and reports are kept separately for every company.")
if c2.button("Add company", icon=":material/add_business:", width="stretch"):
    add_company_dialog()
company = names[slug]
metas = W.datasets(slug)

done = [m for m in metas if m.status == "processed"]
scores = [m.quality_score for m in done if m.quality_score is not None]
ui.kpis([
    dict(label="Datasets", value=f"{len(metas)}", icon="db", sub=f"{len(done)} processed · {len(metas) - len(done)} pending"),
    dict(label="Records uploaded", value=CO.fmt_num(sum(m.rows for m in metas)), icon="box",
         sub="Data rows counted at upload"),
    dict(label="Clean records (Silver)", value=CO.fmt_num(sum(m.silver_rows or 0 for m in done)), icon="layers",
         tone="good", sub="After validation and de-duplication"),
    dict(label="Avg. quality score", value=f"{sum(scores) / len(scores):.1%}" if scores else "—", icon="shield",
         tone="good" if scores else "neutral", sub="Mean over processed datasets"),
    dict(label="Storage uploaded", value=CO.fmt_bytes(sum(m.size_bytes for m in metas)), icon="file", tone="neutral",
         sub=f"Workspace: {slug}"),
])


# ---------------------------------------------------------------- upload
@st.cache_data(show_spinner=False, max_entries=64)
def inspect(file_id: str, name: str, data: bytes):
    try:
        return [i.__dict__ for i in CO.inspect_file(name, data)], None
    except CO.WorkspaceError as e:
        return None, str(e)


with ui.card("ws_upload"):
    ui.card_head(f"Upload datasets to {company}",
                 "CSV, XLSX (each sheet becomes a dataset) or Parquet. Several files at once are fine. "
                 "Files are checked before they are stored; identical files are detected and skipped.")
    n = SS.setdefault("_up_n", 0)
    files = st.file_uploader("Files", type=["csv", "xlsx", "parquet"], accept_multiple_files=True,
                             key=f"_uploader_{slug}_{n}", label_visibility="collapsed")
    if files:
        rows, ok = [], 0
        for f in files:
            infos, err = inspect(f.file_id, f.name, f.getvalue())
            if err:
                rows.append(dict(file=f.name, sheet="", size=CO.fmt_bytes(f.size), rows=None, columns=None,
                                 check=f"✕ {err}"))
                continue
            for i in infos:
                ok += 1
                warn = f" · {i['ragged_rows']:,} ragged rows" if i["ragged_rows"] else ""
                rows.append(dict(file=f.name, sheet=i["sheet"] or "", size=CO.fmt_bytes(f.size), rows=i["rows"],
                                 columns=i["columns"], check=f"✓ ready{warn}"))
        st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch", column_config={
            "file": "File", "sheet": "Sheet", "size": "Size",
            "rows": st.column_config.NumberColumn("Rows", format="localized"),
            "columns": st.column_config.NumberColumn("Columns"), "check": "Check"})
        if st.button(f"Add {ok} dataset{'s' if ok != 1 else ''} to {company}", type="primary", disabled=ok == 0,
                     icon=":material/upload:"):
            msgs, added = [], 0
            for f in files:
                try:
                    res = W.add_upload(slug, f.name, f.getvalue())
                except CO.WorkspaceError as e:
                    msgs.append(f"{ui.esc(f.name)}: {ui.esc(e)}")
                    continue
                added += len(res.added)
                msgs += [f"{ui.esc(lbl)}: skipped, {ui.esc(why)}" for lbl, why in res.skipped]
                if res.added:
                    SS[f"_ds_{slug}"] = res.added[0].dataset_id
            SS["_up_n"] = n + 1
            SS["_ws_flash"] = [("good" if added else "warning", f"{added} dataset(s) added to {company}",
                                "<br>".join(msgs) or "Select a dataset below and press <b>Process dataset</b>.")]
            st.rerun()


# ---------------------------------------------------------------- dataset list & actions
if not metas:
    ui.empty(f"{company} has no datasets yet", "Upload a CSV, XLSX or Parquet file above.")
    st.stop()


def status_badge(m) -> str:
    cls = {"processed": "ok", "failed": "alert", "processing": "watch"}.get(m.status, "nodata")
    ic = {"processed": "check", "failed": "x", "processing": "clock"}.get(m.status, "missing")
    return f'<span class="badge {cls}">{ui.icon(ic)}{CO.STATUS_LABEL[m.status]}</span>'


with ui.card("ws_datasets"):
    ui.card_head(f"Datasets · {company}", "Original files are kept unchanged in the company's landing folder.")
    tbl = pd.DataFrame([dict(dataset=m.label, format=m.kind.upper(), size=CO.fmt_bytes(m.size_bytes), rows=m.rows,
                             columns=m.columns, status=CO.STATUS_LABEL[m.status], quality=m.quality_score,
                             clean_rows=m.silver_rows, uploaded=pd.Timestamp(m.uploaded_at).tz_convert(None),
                             id=m.dataset_id) for m in metas])
    st.dataframe(tbl, hide_index=True, width="stretch", column_config={
        "dataset": "Dataset", "format": "Format", "size": "Size",
        "rows": st.column_config.NumberColumn("Rows", format="localized"), "columns": "Columns",
        "status": "Status", "quality": st.column_config.ProgressColumn("Quality score", format="percent",
                                                                       min_value=0.0, max_value=1.0),
        "clean_rows": st.column_config.NumberColumn("Clean rows", format="localized"),
        "uploaded": st.column_config.DatetimeColumn("Uploaded (UTC)", format="YYYY-MM-DD HH:mm"),
        "id": st.column_config.TextColumn("ID", width="small")})

    by_id = {m.dataset_id: m for m in metas}
    key = f"_ds_{slug}"
    if SS.get(key) not in by_id:
        SS[key] = metas[0].dataset_id
    a1, a2, a3 = st.columns([3, 1.1, 1.1], vertical_alignment="bottom")
    ds_id = a1.selectbox("Active dataset", list(by_id), format_func=lambda i: by_id[i].label, key=key)
    meta = by_id[ds_id]
    locked = W.is_locked(meta)
    if meta.status == "processed":
        go_run = a2.button("Reprocess", icon=":material/refresh:", width="stretch", disabled=locked,
                           help="Run Bronze → Silver → Gold again from the original upload")
    else:
        go_run = a2.button("Process dataset", icon=":material/play_arrow:", type="primary", width="stretch",
                           disabled=locked)
    rm = a3.button("Remove", icon=":material/delete:", width="stretch", disabled=locked)
    ui.html_block(f'<div class="ws-meta">{status_badge(meta)}<span>{ui.esc(meta.kind.upper())} · '
                  f'{CO.fmt_bytes(meta.size_bytes)} · {meta.rows:,} rows × {meta.columns} columns</span>'
                  + (f'<span>Last run <span class="mono">{ui.esc(meta.last_run_id)}</span></span>'
                     if meta.last_run_id else "") + '</div>')


@st.dialog("Remove dataset")
def remove_dialog(m):
    ui.html_block(f"<p>Remove <b>{ui.esc(m.label)}</b> from <b>{ui.esc(company)}</b>?</p>"
                  "<p style='color:var(--text-2);font-size:.86rem'>This deletes the stored upload and its Bronze, "
                  "Silver, Quarantine and Gold tables. Processing history stays in the company's ops tables. "
                  "This cannot be undone.</p>")
    b1, b2 = st.columns(2)
    if b1.button("Cancel", width="stretch"):
        st.rerun()
    if b2.button("Remove permanently", type="primary", width="stretch", icon=":material/delete:"):
        try:
            W.remove_dataset(m.company, m.dataset_id)
        except CO.WorkspaceError as e:
            st.error(str(e))
            return
        SS.pop(f"_ds_{m.company}", None)
        SS["_ws_flash"] = [("info", "Dataset removed", f"{ui.esc(m.label)} was removed from {ui.esc(company)}.")]
        st.rerun()


if rm:
    remove_dialog(meta)

if locked:
    ui.callout("warning", "Processing in progress",
               "This dataset is being processed in another session. Reload the page when it finishes.")

# ---------------------------------------------------------------- processing (real backend events)
if go_run:
    tracker, clear = cosmic.processing_view(f"{company} · {meta.label}", CO.profiling.STAGES)
    try:
        spark = CO.spark()
        res = CO.profiling.process_dataset(spark, W, slug, ds_id, progress=tracker, force=meta.status == "processed")
    except Exception as e:  # shown to the user; the tracker keeps the failed stage visible
        clear(keep_tracker=True)
        stage = getattr(e, "stage", None)
        where = f" at stage {stage + 1} · {CO.profiling.STAGES[stage]}" if stage is not None else ""
        ui.callout("critical", f"Processing failed{where}", ui.esc(str(e).splitlines()[0][:400] if str(e) else type(e).__name__)
                   + "<br><span style='color:var(--text-3)'>Nothing from this run was published to Gold. "
                     "Fix the file and upload it again, or reprocess.</span>")
        st.stop()
    clear()
    s = res
    SS["_ws_flash"] = [("good", f"{meta.label} processed",
                        f"{s['bronze_rows']:,} records → {s['silver_rows']:,} clean rows · "
                        f"{s['quarantined_rows']:,} quarantined · {s['duplicates_removed']:,} duplicates removed · "
                        f"quality score {s['quality_score']:.1%}")]
    st.rerun()

if meta.status == "failed":
    ui.callout("critical", "The last processing run failed", ui.esc(meta.error or "Unknown error"))
if meta.status != "processed":
    if meta.status == "uploaded":
        ui.empty("Not processed yet", "Press <b>Process dataset</b> to run Bronze → Silver → Gold on this upload.")
    st.stop()

g = CO.gold(meta)
s, prof = g["summary"], g["profile"]
if s is None or prof is None:
    ui.callout("warning", "Gold tables are missing", "Reprocess the dataset to rebuild them.")
    st.stop()

# ---------------------------------------------------------------- analysis
ui.section(f"Analysis · {meta.label}",
           f"Run {s['run_id']} · processed {s['processed_at'].replace('T', ' ')[:19]} UTC")
VIEWS = ["Overview", "Data quality", "Statistics", "Charts", "Processing history", "Reports"]
view = st.segmented_control("View", VIEWS, default="Overview", key=f"_view_{slug}",
                            label_visibility="collapsed") or "Overview"
comp = s["quality_components"]
numeric = prof[prof["kind"].isin(["integer", "decimal"])]


def finding_callouts():
    for f in s["findings"]:
        ui.callout({"warn": "warning", "good": "good"}.get(f["level"], "info"), f["title"], ui.esc(f["text"]))


if view == "Overview":
    out_total = int(prof["outliers_iqr"].fillna(0).sum())
    ui.kpis([
        dict(label="Records", value=f"{s['silver_rows']:,}", icon="box", sub=f"{s['bronze_rows']:,} landed in Bronze"),
        dict(label="Columns", value=f"{s['columns_out']}", icon="layers",
             sub=f"{s['columns_in']} uploaded · {len(s['empty_columns'])} empty dropped"),
        dict(label="Quality score", value=f"{s['quality_score']:.1%}", icon="shield",
             tone="good" if s["quality_score"] >= 0.95 else "warning", sub="Mean of 4 components (Data quality tab)"),
        dict(label="Missing cells", value=f"{1 - comp['completeness']:.2%}", icon="missing",
             tone="warning" if s["missing_cells"] else "good", sub=f"{s['missing_cells']:,} of {s['total_cells']:,}"),
        dict(label="Duplicates removed", value=f"{s['duplicates_removed']:,}", icon="copy",
             tone="warning" if s["duplicates_removed"] else "good", sub="Exact duplicate rows"),
        dict(label="Outlier values", value=f"{out_total:,}", icon="alert", tone="neutral",
             sub="Outside 1.5×IQR fences, all numeric columns"),
    ])
    gold_n = sum(1 for k in ["profile", "categories", "histogram", "correlation", "trend", "sample"] if g[k] is not None) + 1

    def step(name, color, rows, desc):
        return (f'<div class="flow-step"><div class="flow-name" style="color:{color}">{name}</div>'
                f'<div class="flow-rows">{rows}</div><div class="flow-desc">{desc}</div></div>')
    ui.html_block('<div class="flow ws-flow">' + "".join([
        step("Upload", C.TEXT2, f"{meta.rows:,}", f"{ui.esc(meta.kind.upper())} · {CO.fmt_bytes(meta.size_bytes)}"),
        step("Bronze", "#d28e05", f"{s['bronze_rows']:,}", "Raw records + lineage columns"),
        step("Silver", C.TEXT, f"{s['silver_rows']:,}", f"{s['quarantined_rows']:,} quarantined · "
                                                         f"{s['duplicates_removed']:,} duplicates"),
        step("Gold", "#e3b341", f"{gold_n} tables", "Profile, distributions, correlation, trend"),
    ]) + "</div>")
    c1, c2 = st.columns([1.35, 1], gap="medium")
    with c1, ui.card("ov_findings"):
        ui.card_head("Key findings", "Deterministic rules applied to the computed statistics")
        finding_callouts()
        for n_ in s["notes"]:
            ui.callout("info", "Processing note", ui.esc(n_))
    with c2, ui.card("ov_types"):
        ui.card_head("Column types", "Inferred in Silver from the values (≥ 95% must parse)")
        kc = pd.Series(s["kind_counts"]).rename(index=CO.KIND_LABEL).sort_values()
        fig = go.Figure(go.Bar(x=kc.values, y=kc.index, orientation="h", marker_color=C.SERIES[0],
                               marker_cornerradius=4, hovertemplate="%{y}: <b>%{x}</b> columns<extra></extra>"))
        fig.update_xaxes(title_text="Columns", dtick=1 if kc.max() <= 10 else None, showgrid=True)
        C.show(fig, "ov_types", max(200, 46 * len(kc) + 60), legend=False)
    with ui.card("ov_columns"):
        ui.card_head("Columns", "Standardised name, original name and inferred type")
        t = prof[["column", "source_name", "kind", "non_null", "null_pct", "distinct", "type_mismatch"]].copy()
        t["kind"] = t["kind"].map(CO.KIND_LABEL)
        st.dataframe(t, hide_index=True, width="stretch", column_config={
            "column": "Column", "source_name": "Original name", "kind": "Type",
            "non_null": st.column_config.NumberColumn("Values", format="localized"),
            "null_pct": st.column_config.ProgressColumn("Missing", format="percent", min_value=0.0, max_value=1.0),
            "distinct": st.column_config.NumberColumn("Distinct", format="localized"),
            "type_mismatch": st.column_config.NumberColumn("Unparseable", format="localized")})

elif view == "Data quality":
    ui.kpis([
        dict(label="Completeness", value=f"{comp['completeness']:.2%}", icon="missing", tone="good",
             sub="1 − missing cells / all cells"),
        dict(label="Uniqueness", value=f"{comp['uniqueness']:.2%}", icon="copy", tone="good",
             sub="1 − duplicate rows / Bronze rows"),
        dict(label="Validity", value=f"{comp['validity']:.2%}", icon="check", tone="good",
             sub="1 − unparseable values / typed values"),
        dict(label="Row validity", value=f"{comp['row_validity']:.2%}", icon="shield", tone="good",
             sub="1 − quarantined rows / Bronze rows"),
    ])
    ui.callout("info", f"Quality score {s['quality_score']:.2%}",
               "The unweighted mean of the four components above. Missing values are reported, never filled in: "
               "imputing values would change every statistic computed from them.")
    rec_ok = s["bronze_rows"] == s["silver_rows"] + s["quarantined_rows"] + s["duplicates_removed"]
    ui.callout("good" if rec_ok else "critical", "Reconciliation " + ("passed" if rec_ok else "FAILED"),
               f"Bronze {s['bronze_rows']:,} = Silver {s['silver_rows']:,} + quarantined {s['quarantined_rows']:,} "
               f"+ duplicates {s['duplicates_removed']:,}")
    c1, c2 = st.columns(2, gap="medium")
    with c1, ui.card("dq_missing"):
        ui.card_head("Missing values by column", "Share of Silver rows with no value")
        p = prof.sort_values("null_pct")
        fig = go.Figure(go.Bar(x=p["null_pct"], y=p["column"], orientation="h", marker_color=C.SERIES[1],
                               marker_cornerradius=4, customdata=p["nulls"],
                               hovertemplate="<b>%{y}</b><br>%{x:.2%} missing · %{customdata:,} rows<extra></extra>"))
        C.pct_axis(fig, "x", 0).update_xaxes(range=[0, max(0.05, p["null_pct"].max() * 1.1)], showgrid=True)
        C.show(fig, "dq_missing", max(240, 26 * len(p) + 60), legend=False)
    with c2, ui.card("dq_rules"):
        ui.card_head("Validation rules", "row_not_empty quarantines rows; type_* rules count unparseable values")
        rules = pd.DataFrame(s["dq_rules"])
        st.dataframe(rules, hide_index=True, width="stretch", height=min(420, 38 + 35 * len(rules)), column_config={
            "rule": "Rule", "severity": "Severity",
            "rows_failed": st.column_config.NumberColumn("Rows failed", format="localized"),
            "pass_rate": st.column_config.ProgressColumn("Pass rate", format="percent", min_value=0.0, max_value=1.0)})
    mm = prof[prof["type_mismatch"] > 0]
    if len(mm):
        with ui.card("dq_mismatch"):
            ui.card_head("Values that did not fit the column type",
                         "These values were set to NULL in Silver; the original text is still in Bronze")
            st.dataframe(mm[["column", "source_name", "kind", "type_mismatch", "non_null"]], hide_index=True,
                         width="stretch", column_config={"column": "Column", "source_name": "Original name",
                                                         "kind": "Inferred type", "type_mismatch": "Unparseable",
                                                         "non_null": "Valid values"})

elif view == "Statistics":
    if len(numeric):
        with ui.card("st_numeric"):
            ui.card_head("Numeric columns", "Median and quartiles are approximate (Spark percentile_approx, "
                                            "accuracy 10,000); outliers use 1.5×IQR fences and |z| > 3")
            st.dataframe(numeric[["column", "kind", "non_null", "min", "q1", "median", "mean", "q3", "max", "std",
                                  "skewness", "kurtosis", "outliers_iqr", "outliers_z"]], hide_index=True,
                         width="stretch", column_config={
                             "column": "Column", "kind": "Type",
                             "non_null": st.column_config.NumberColumn("Values", format="localized"),
                             **{k: st.column_config.NumberColumn(k.upper() if k in ("q1", "q3") else k.title(),
                                                                 format="%.4g")
                                for k in ["min", "q1", "median", "mean", "q3", "max", "std", "skewness", "kurtosis"]},
                             "outliers_iqr": st.column_config.NumberColumn("Outliers (IQR)", format="localized"),
                             "outliers_z": st.column_config.NumberColumn("Outliers (|z|>3)", format="localized")})
        with ui.card("st_box"):
            ui.card_head("Spread and outlier fences", "Box = Q1–Q3, line = median, whiskers = 1.5×IQR fences "
                                                      "clipped to the observed min / max")
            col = st.selectbox("Column", list(numeric["column"]), key=f"_box_{ds_id}")
            r = numeric[numeric["column"] == col].iloc[0]
            lo, hi = max(r["min"], r["iqr_low"]) if pd.notna(r["iqr_low"]) else r["min"], \
                min(r["max"], r["iqr_high"]) if pd.notna(r["iqr_high"]) else r["max"]
            fig = go.Figure(go.Box(q1=[r["q1"]], median=[r["median"]], q3=[r["q3"]], lowerfence=[lo], upperfence=[hi],
                                   mean=[r["mean"]], y=[col], orientation="h", marker_color=C.SERIES[0],
                                   fillcolor="rgba(51,140,237,0.18)", line_width=2, name=col, boxmean=True))
            fig.add_scatter(x=[r["min"], r["max"]], y=[col, col], mode="markers", name="Min / max",
                            marker=dict(size=9, color=C.SERIES[1], symbol="diamond", line=dict(width=1.5, color=C.SURFACE)),
                            hovertemplate="%{x:.4g}<extra>min / max</extra>")
            fig.update_xaxes(showgrid=True, title_text=col)
            C.show(fig, f"st_box_{col}", 220)
    else:
        ui.empty("No numeric columns", "This dataset has no integer or decimal columns to summarise.")
    other = prof[~prof["kind"].isin(["integer", "decimal"])]
    if len(other):
        with ui.card("st_other"):
            ui.card_head("Categorical, text, date and boolean columns", "Min / max are alphabetical for text")
            cats = g["categories"]
            top = (cats[cats["rank"] == 1].set_index("column")[["value", "pct"]] if cats is not None and len(cats)
                   else pd.DataFrame(columns=["value", "pct"]))
            t = other[["column", "kind", "non_null", "distinct", "min_text", "max_text", "avg_len", "true_count"]].join(
                top, on="column")
            t["kind"] = t["kind"].map(CO.KIND_LABEL)
            st.dataframe(t, hide_index=True, width="stretch", column_config={
                "column": "Column", "kind": "Type", "non_null": st.column_config.NumberColumn("Values", format="localized"),
                "distinct": st.column_config.NumberColumn("Distinct", format="localized"), "min_text": "Min",
                "max_text": "Max", "avg_len": st.column_config.NumberColumn("Avg length", format="%.1f"),
                "true_count": st.column_config.NumberColumn("True", format="localized"), "value": "Most common",
                "pct": st.column_config.NumberColumn("Share", format="percent")})

elif view == "Charts":
    cats, hist, corr, trend, sample = g["categories"], g["histogram"], g["correlation"], g["trend"], g["sample"]
    has = lambda d: d is not None and len(d) > 0  # noqa: E731
    c1, c2 = st.columns(2, gap="medium")
    with c1, ui.card("ch_bar"):
        ui.card_head("Category distribution (bar)", f"Top {CO.profiling.TOP_N} values per column")
        if has(cats):
            col = st.selectbox("Column", list(dict.fromkeys(cats["column"])), key=f"_barc_{ds_id}")
            d = cats[cats["column"] == col].sort_values("count")
            fig = go.Figure(go.Bar(x=d["count"], y=d["value"].astype(str), orientation="h", marker_color=C.SERIES[0],
                                   marker_cornerradius=4, customdata=d["pct"],
                                   hovertemplate="<b>%{y}</b><br>%{x:,} rows · %{customdata:.1%}<extra></extra>"))
            fig.update_xaxes(title_text="Rows", showgrid=True)
            fig.update_yaxes(type="category")
            C.show(fig, f"ch_bar_{col}", max(260, 24 * len(d) + 70), legend=False)
        else:
            ui.empty("No categorical columns", "Bar and pie charts need a column with repeated values.")
    with c2, ui.card("ch_pie"):
        ui.card_head("Category share (donut)", "Top 6 values; the rest are grouped as Other")
        if has(cats):
            col = st.selectbox("Column", list(dict.fromkeys(cats["column"])), key=f"_piec_{ds_id}")
            d = cats[cats["column"] == col].sort_values("rank")
            nn = int(prof.set_index("column").loc[col, "non_null"])
            top = d.head(6)
            labels, vals = list(top["value"].astype(str)), list(top["count"])
            if nn - sum(vals) > 0:
                labels.append("Other")
                vals.append(nn - sum(vals))
            colors = C.SERIES[:len(top)] + (["#3a4660"] if len(labels) > len(top) else [])
            fig = go.Figure(go.Pie(labels=labels, values=vals, hole=0.55, sort=False, direction="clockwise",
                                   marker=dict(colors=colors, line=dict(color=C.SURFACE, width=2)),
                                   textinfo="percent", textfont=dict(color="#ffffff", size=11),
                                   hovertemplate="<b>%{label}</b><br>%{value:,} rows · %{percent}<extra></extra>"))
            fig.update_layout(legend=dict(orientation="v", x=1.02, y=0.5, yanchor="middle"))
            C.show(fig, f"ch_pie_{col}", 300)
        else:
            ui.empty("No categorical columns", "")
    c1, c2 = st.columns(2, gap="medium")
    with c1, ui.card("ch_hist"):
        ui.card_head("Histogram", "Equal-width bins between the column's min and max (Spark SQL width_bucket)")
        if has(hist):
            col = st.selectbox("Column", list(dict.fromkeys(hist["column"])), key=f"_hist_{ds_id}")
            d = hist[hist["column"] == col].sort_values("bin")
            fig = go.Figure(go.Bar(x=(d["lo"] + d["hi"]) / 2, y=d["count"], width=(d["hi"] - d["lo"]) * 0.94,
                                   marker_color=C.SERIES[0], customdata=d[["lo", "hi"]],
                                   hovertemplate="[%{customdata[0]:.4g}, %{customdata[1]:.4g})<br><b>%{y:,}</b> rows"
                                                 "<extra></extra>"))
            fig.update_xaxes(title_text=col)
            fig.update_yaxes(title_text="Rows")
            C.show(fig, f"ch_hist_{col}", 300, legend=False)
        else:
            ui.empty("No numeric columns with spread", "A histogram needs a numeric column whose min differs from its max.")
    with c2, ui.card("ch_scatter"):
        ui.card_head("Scatter plot", f"Random sample of up to {CO.profiling.SAMPLE_ROWS:,} Silver rows")
        if has(sample) and len([c for c in sample.columns if c in set(numeric["column"])]) >= 2:
            nums = [c for c in sample.columns if c in set(numeric["column"])]
            grp = next((c for c in sample.columns if c not in nums), None)
            s1, s2 = st.columns(2)
            x = s1.selectbox("X", nums, index=0, key=f"_sx_{ds_id}")
            y = s2.selectbox("Y", nums, index=1, key=f"_sy_{ds_id}")
            fig = go.Figure()
            groups = sorted(sample[grp].dropna().unique()) if grp else [None]
            for i, gv in enumerate(groups):
                d = sample if gv is None else sample[sample[grp] == gv]
                fig.add_scatter(x=d[x], y=d[y], mode="markers", name=str(gv) if gv is not None else "rows",
                                marker=dict(size=8, color=C.SERIES[i % len(C.SERIES)], opacity=0.8,
                                            line=dict(width=1, color=C.SURFACE)),
                                hovertemplate=f"{x} %{{x:.4g}}<br>{y} %{{y:.4g}}<extra>{gv if gv is not None else ''}</extra>")
            fig.update_xaxes(title_text=x, showgrid=True)
            fig.update_yaxes(title_text=y)
            C.show(fig, f"ch_sc_{x}_{y}", 300, legend=grp is not None)
            if grp:
                st.caption(f"Coloured by '{grp}'.")
        else:
            ui.empty("Not enough numeric columns", "A scatter plot needs two numeric columns with spread.")
    c1, c2 = st.columns(2, gap="medium")
    with c1, ui.card("ch_corr"):
        ui.card_head("Correlation heatmap", "Pearson r over rows where both values are present")
        if has(corr):
            names_ = list(dict.fromkeys(list(corr["col_a"]) + list(corr["col_b"])))
            m = pd.DataFrame(1.0, index=names_, columns=names_)
            nm = pd.DataFrame(0, index=names_, columns=names_)
            for a, b, r_, n_ in corr[["col_a", "col_b", "r", "n"]].itertuples(index=False):
                m.loc[a, b] = m.loc[b, a] = r_
                nm.loc[a, b] = nm.loc[b, a] = n_
            fig = go.Figure(go.Heatmap(z=m.values, x=names_, y=names_, zmin=-1, zmax=1, zmid=0, colorscale=C.DIVERGING,
                                       text=m.map(lambda v: "" if pd.isna(v) else f"{v:.2f}").values,
                                       texttemplate="%{text}" if len(names_) <= 8 else None, xgap=2, ygap=2,
                                       customdata=nm.values, colorbar=dict(thickness=10, outlinewidth=0),
                                       hovertemplate="%{y} × %{x}<br>r = <b>%{z:.3f}</b><br>n = %{customdata:,}"
                                                     "<extra></extra>"))
            fig.update_yaxes(autorange="reversed")
            C.show(fig, "ch_corr", max(300, 34 * len(names_) + 110), legend=False)
        else:
            ui.empty("Not enough numeric columns", "Correlation needs at least two numeric columns with spread.")
    with c2, ui.card("ch_trend"):
        if has(trend):
            dc, grain = trend["date_column"].iloc[0], trend["grain"].iloc[0]
            ui.card_head("Time series", f"Aggregated per {grain} on '{dc}' (Spark SQL date_trunc)")
            opts = ["Record count"] + [f"{a} of {mt}" for mt in dict.fromkeys(trend["metric"]) if mt != "_rows"
                                       for a in ("Sum", "Average")]
            pick = st.selectbox("Metric", opts, key=f"_tr_{ds_id}")
            if pick == "Record count":
                d = trend[trend["metric"] == "_rows"]
            else:
                agg, mt = pick.split(" of ", 1)
                d = trend[(trend["metric"] == mt) & (trend["agg"] == ("sum" if agg == "Sum" else "avg"))]
            d = d.assign(period=pd.to_datetime(d["period"])).sort_values("period")
            fig = go.Figure(go.Scatter(x=d["period"], y=d["value"], mode="lines+markers" if len(d) <= 60 else "lines",
                                       line_color=C.SERIES[0], name=pick,
                                       hovertemplate="%{x}<br><b>%{y:,.4g}</b><extra></extra>"))
            fig.update_yaxes(title_text=pick)
            C.show(fig, f"ch_tr_{pick}", 300, legend=False)
        else:
            ui.card_head("Time series", "")
            ui.empty("No date column detected", "A time series needs a column whose values parse as dates.")

elif view == "Processing history":
    stamp = CO.history_stamp(slug)
    runs = CO.ops(slug, "processing_runs", stamp)
    if runs is None or runs.empty:
        ui.empty("No processing history", "")
    else:
        runs = runs.sort_values("started_at", ascending=False)
        live = {m.dataset_id for m in metas}
        runs["dataset_state"] = runs["dataset_id"].map(lambda i: "current" if i in live else "removed")
        with ui.card("hist_runs"):
            ui.card_head(f"All processing runs · {company}", "From the company's ops.processing_runs table (times in UTC)")
            st.dataframe(runs[["run_id", "filename", "dataset_state", "status", "started_at", "duration_s",
                               "bronze_rows", "silver_rows", "error"]], hide_index=True, width="stretch",
                         column_config={"run_id": "Run", "filename": "Dataset", "dataset_state": "Dataset",
                                        "status": "Status",
                                        "started_at": st.column_config.DatetimeColumn("Started", format="YYYY-MM-DD HH:mm:ss"),
                                        "duration_s": st.column_config.NumberColumn("Duration (s)", format="%.1f"),
                                        "bronze_rows": st.column_config.NumberColumn("Bronze rows", format="localized"),
                                        "silver_rows": st.column_config.NumberColumn("Silver rows", format="localized"),
                                        "error": "Error"})
        mine = runs[runs["dataset_id"] == ds_id]
        if len(mine):
            with ui.card("hist_stages"):
                rid = st.selectbox("Run", list(mine["run_id"]), key=f"_run_{ds_id}")
                r = mine[mine["run_id"] == rid].iloc[0]
                ui.card_head("Time per processing stage", f"Measured wall-clock time of run {rid}")
                st_ = pd.DataFrame(json.loads(r["stages_json"] or "[]"))
                if len(st_):
                    fig = go.Figure(go.Bar(x=st_["seconds"], y=st_["stage"], orientation="h", marker_color=C.SERIES[0],
                                           marker_cornerradius=4, hovertemplate="%{y}<br><b>%{x:.2f} s</b><extra></extra>"))
                    fig.update_yaxes(autorange="reversed")
                    fig.update_xaxes(title_text="Seconds", showgrid=True)
                    C.show(fig, f"hist_stage_{rid}", 330, legend=False)
        dq = CO.ops(slug, "dq_results", stamp)
        if dq is not None and len(dq[dq["dataset_id"] == ds_id]):
            with ui.card("hist_dq"):
                ui.card_head("Rule results per run", "ops.dq_results for this dataset")
                d = dq[dq["dataset_id"] == ds_id].sort_values(["evaluated_at", "rule"], ascending=[False, True])
                st.dataframe(d[["run_id", "rule", "severity", "rows_checked", "rows_failed", "pass_rate"]],
                             hide_index=True, width="stretch", column_config={
                                 "pass_rate": st.column_config.NumberColumn("Pass rate", format="percent")})

elif view == "Reports":
    @st.cache_data(show_spinner="Building PDF report…", max_entries=16)
    def _pdf(company_name: str, company_slug: str, dataset_id: str, run_id: str) -> bytes:
        return R.pdf_report(company_name, CO.gold(W.dataset(company_slug, dataset_id)))

    base = f"{slug}_{meta.label}".replace(" › ", "_").rsplit(".", 1)[0].replace(" ", "_")
    with ui.card("rep_dl"):
        ui.card_head("Download reports", "Generated from this dataset's Gold tables (run " + s["run_id"] + ")")
        c1, c2, c3, c4 = st.columns(4)
        c1.download_button("PDF report", _pdf(company, slug, ds_id, s["run_id"]), f"{base}_report.pdf",
                           "application/pdf", icon=":material/picture_as_pdf:", type="primary", width="stretch")
        c2.download_button("Full report (CSV)", R.full_report_csv(company, g), f"{base}_report.csv", "text/csv",
                           icon=":material/table_view:", width="stretch")
        c3.download_button("Column statistics (CSV)", R.statistics_csv(prof), f"{base}_statistics.csv", "text/csv",
                           icon=":material/functions:", width="stretch")
        c4.download_button("Summary (CSV)", R.summary_rows(company, s).to_csv(index=False).encode(),
                           f"{base}_summary.csv", "text/csv", icon=":material/summarize:", width="stretch")
        ui.html_block('<div class="card-cap" style="margin-top:10px">The PDF contains the dataset details, '
                      'quality components, findings, validation rules, per-column statistics and charts '
                      '(histograms, top categories, correlation, trend). Reports contain aggregates only, '
                      'never the uploaded rows.</div>')
    with ui.card("rep_preview"):
        ui.card_head("Report summary preview", "")
        st.dataframe(R.summary_rows(company, s).astype({"value": str}), hide_index=True, width="stretch", height=420)
