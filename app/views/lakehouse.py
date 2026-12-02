import pandas as pd
import streamlit as st
from components import ui
from utils import data as D
from utils import metrics as M
from utils import state

v = state.version()
ui.page_header("Data Platform", "Lakehouse Explorer",
               "The medallion architecture as it exists on disk: every table the pipeline wrote, its schema, "
               "size and sample records.", [("Root", str(D.LAKE.relative_to(D.ROOT))), ("Format", D.TABLE_FORMAT)])

if not D.LAKE.is_dir():
    ui.empty("Lakehouse folder not found", f"Expected <code>{ui.esc(D.LAKE)}</code>.")
    st.stop()

landing = D.landing_files()
info = {layer: [i for i in (D.table_info(layer, t, _v=v) for t in D.list_tables(layer)) if i] for layer in D.LAYERS}

META = {
    "landing": ("#93a0b8", "Raw CSV / JSONL files from MES, tools and wafer sort"),
    "bronze": ("#d28e05", "Append-only, all strings / raw JSON, lineage columns, ingest manifest"),
    "silver": ("#93a0b8", "Typed, validated, de-duplicated; incl. exploded bins and chambers"),
    "quarantine": ("#eb6263", "Rejected rows with the rules they broke"),
    "gold": ("#f2c14e", "Yield, SPC, cycle time, tool health"),
    "ops": ("#338ced", "DQ results, reconciliation, run log"),
}


def step(name: str, rows: str, tables: list[str], desc: str, color: str) -> str:
    tl = " · ".join(tables[:4]) + (f" +{len(tables) - 4}" if len(tables) > 4 else "")
    return (f'<div class="flow-step"><div class="flow-name" style="color:{color}">{name}</div>'
            f'<div class="flow-rows">{rows}</div><div class="flow-desc">{desc}</div>'
            f'<div class="flow-tables">{ui.esc(tl)}</div></div>')


def rows(layer: str) -> str:
    n = sum(i.rows for i in info[layer] if i.rows >= 0)
    return f"{n:,} rows"


land_rows = 0
for p in landing:
    if p.suffix in (".csv", ".jsonl"):
        with open(p, encoding="utf-8") as fh:
            land_rows += sum(1 for line in fh if line.strip()) - (1 if p.suffix == ".csv" else 0)
silver_q = info["silver"] + info["quarantine"]
ui.html_block('<div class="flow">' + "".join([
    step("Landing", f"{land_rows:,} records", [f"{len(landing)} files"], META["landing"][1], META["landing"][0]),
    step("Bronze", rows("bronze"), [i.name for i in info["bronze"]], META["bronze"][1], META["bronze"][0]),
    step("Silver + Quarantine", f"{sum(i.rows for i in silver_q):,} rows",
         [i.name for i in info["silver"]], META["silver"][1], "#c0c8d8"),
    step("Gold", rows("gold"), [i.name for i in info["gold"]], META["gold"][1], META["gold"][0]),
    step("Ops", rows("ops"), [i.name for i in info["ops"]], META["ops"][1], META["ops"][0]),
]) + "</div>")

rec = M.reconciliation(v)
with st.expander("What each layer does (from the pipeline code)", icon=":material/info:"):
    st.markdown("""
| Layer | Module | Transformation |
|---|---|---|
| **Bronze** | `bronze.py` | Reads only files not yet in `_ingest_manifest` (incremental, idempotent). CSV columns kept as strings, JSON kept as the raw line. Adds `_source_file`, `_ingested_at`, `_batch_id`. |
| **Silver** | `silver.py`, `quality.py` | `from_json` with corrupt-record capture, `try_cast` / `try_to_timestamp`, declarative SQL rules (error → quarantine, warn → `dq_warnings`), referential checks via broadcast joins, `row_number()` de-duplication on the business key, `explode` of chambers and bins. |
| **Gold** | `gold.py` | Wafer and product yield, tool-vs-peer yield, SPC limits from baseline days, rolling means, lot cycle time with `percent_rank`, tool health with confounding adjustment. |
| **Ops** | `pipeline.py` | Per-rule metrics, row-count reconciliation (run fails on mismatch), run log with JSON summary, CSV export of Gold. |
""")
    if rec is not None:
        st.caption("Latest reconciliation: " + " · ".join(
            f"{r.entity} {r.bronze_rows:,} → {r.silver_rows:,} (+{r.quarantined_rows} q, +{r.duplicates_removed} dup)"
            for r in rec.itertuples()))

# ---- layer status ----
with ui.card("lh_status"):
    ui.card_head("Pipeline layer status", "Tables found on disk per layer")
    rows_html = []
    for layer in D.LAYERS:
        tabs = info[layer]
        ok = len(tabs) > 0
        size = sum(i.size_bytes for i in tabs) / 1e6
        rows_html.append(f'<tr><td><span class="dot" style="background:{META[layer][0]}"></span>&nbsp; '
                         f'<b>{layer.title()}</b></td><td>{len(tabs)}</td><td>{sum(i.rows for i in tabs if i.rows >= 0):,}</td>'
                         f'<td>{sum(i.files for i in tabs)}</td><td>{size:.2f} MB</td>'
                         f'<td>{ui.badge("PASS" if ok else "NO_DATA")}</td></tr>')
    ui.html_block('<div style="overflow-x:auto"><table class="tbl"><thead><tr><th>Layer</th><th>Tables</th>'
                  '<th>Rows</th><th>Parquet files</th><th>Size</th><th>Status</th></tr></thead>'
                  f'<tbody>{"".join(rows_html)}</tbody></table></div>')

# ---- explorer ----
st.write("")
ui.section("Dataset explorer", "Choose a layer and table to inspect its schema and records")
c1, c2 = st.columns([1.3, 2])
layer = c1.segmented_control("Layer", [lyr for lyr in D.LAYERS if info[lyr]], default="silver",
                             format_func=str.title) or "silver"
names = [i.name for i in info[layer]]
table = c2.selectbox("Table", names, index=names.index("process_events") if "process_events" in names else 0)
ti = next((i for i in info[layer] if i.name == table), None)

if ti is None:
    ui.empty("Table not found", "")
    st.stop()
if ti.is_delta:
    ui.callout("warning", "Delta table", "This table was written as Delta Lake. The explorer reads Parquet only; "
               "rerun with the default <code>table_format: parquet</code> to browse it here.")
    st.stop()

ui.kpis([
    dict(label="Table", value=f"{layer}.{table}", icon="db", tone="neutral", small=True,
         sub=str(ti.path.relative_to(D.ROOT))),
    dict(label="Rows", value=M.fmt_int(ti.rows), icon="layers", sub=f"{len(ti.schema)} columns"),
    dict(label="Storage", value=f"{ti.size_bytes / 1e6:.2f} MB", icon="file", tone="neutral",
         sub=f"{ti.files} Parquet file(s)"),
    dict(label="Partitions", value=M.fmt_int(len(ti.partitions)) if ti.partitions else "None", icon="box",
         tone="neutral", sub=", ".join(ti.partitions[:3]) + (" …" if len(ti.partitions) > 3 else "")),
])

t_schema, t_sample, t_profile = st.tabs(["Schema", "Sample records", "Column profile"])
with t_schema:
    lineage = {"_source_file", "_ingested_at", "_batch_id", "_run_id", "_quarantined_at"}
    st.dataframe(pd.DataFrame([(n, t, "lineage" if n in lineage else ("partition" if any(p.startswith(n + "=")
                                for p in ti.partitions) else "")) for n, t in ti.schema],
                              columns=["column", "type", "role"]), hide_index=True, width="stretch", height=420)
with t_sample:
    df = D.read(layer, table, _v=v)
    if df is None or df.empty:
        ui.empty("This table has no rows", "")
    else:
        a, b = st.columns([3, 1])
        q = a.text_input("Search records", placeholder="Matches any text column, case-insensitive",
                         key=f"lh_q_{layer}_{table}")
        n = b.number_input("Rows to show", 10, 5000, 200, step=50, key=f"lh_n_{layer}_{table}")
        view = df
        if q:
            txt = df.select_dtypes(include=["object", "string"]).astype(str)
            mask = txt.apply(lambda s: s.str.contains(q, case=False, regex=False)).any(axis=1)
            view = df[mask]
        st.caption(f"{len(view):,} matching of {len(df):,} rows · showing first {min(n, len(view)):,}")
        st.dataframe(view.head(int(n)), hide_index=True, width="stretch", height=420)
        st.download_button(f"Download {len(view.head(int(n))):,} rows (CSV)", view.head(int(n)).to_csv(index=False).encode(),
                           f"{layer}_{table}_sample.csv", "text/csv", icon=":material/download:")
with t_profile:
    df = D.read(layer, table, _v=v)
    if df is not None and len(df):
        prof = pd.DataFrame({"column": df.columns, "dtype": [str(t) for t in df.dtypes],
                             "nulls": df.isna().sum().values,
                             "distinct": [df[c].nunique(dropna=True) for c in df.columns]})
        num = df.select_dtypes("number")
        prof = prof.merge(num.agg(["min", "mean", "max"]).T.rename_axis("column").reset_index(), on="column", how="left")
        st.dataframe(prof, hide_index=True, width="stretch", height=420,
                     column_config={"mean": st.column_config.NumberColumn(format="%.4g"),
                                    "min": st.column_config.NumberColumn(format="%.4g"),
                                    "max": st.column_config.NumberColumn(format="%.4g")})
