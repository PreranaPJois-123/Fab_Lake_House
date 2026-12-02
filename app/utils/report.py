"""PDF and CSV reports for a processed company dataset, built only from its Gold tables."""

from __future__ import annotations

import io
import textwrap
from datetime import datetime, timezone

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.backends.backend_pdf import PdfPages  # noqa: E402

from utils.companies import KIND_LABEL, fmt_bytes, fmt_num  # noqa: E402

INK, INK2, INK3, RULE = "#111827", "#4b5563", "#6b7280", "#d1d5db"
BLUE, ORANGE, GREEN, RED = "#1f6fd1", "#d4601e", "#0a8f73", "#c23535"
A4 = (8.27, 11.69)
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 9, "axes.edgecolor": RULE, "axes.labelcolor": INK2,
                     "xtick.color": INK2, "ytick.color": INK2, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.titlesize": 10, "axes.titleweight": "bold", "axes.titlecolor": INK})


def summary_rows(company: str, s: dict) -> pd.DataFrame:
    comp = s["quality_components"]
    rows = [("Company", company), ("Dataset", s["filename"]), ("Format", s["kind"].upper()),
            ("File size", fmt_bytes(s["size_bytes"])), ("Run ID", s["run_id"]), ("Processed at (UTC)", s["processed_at"]),
            ("Records in Bronze", s["bronze_rows"]), ("Records in Silver", s["silver_rows"]),
            ("Records quarantined", s["quarantined_rows"]), ("Duplicate rows removed", s["duplicates_removed"]),
            ("Columns uploaded", s["columns_in"]), ("Columns analysed", s["columns_out"]),
            ("Empty columns dropped", ", ".join(s["empty_columns"]) or "none"),
            ("Missing cells", s["missing_cells"]), ("Total cells", s["total_cells"]),
            ("Type-mismatch cells", s["type_mismatch_cells"]),
            ("Completeness", round(comp["completeness"], 6)), ("Uniqueness", round(comp["uniqueness"], 6)),
            ("Validity", round(comp["validity"], 6)), ("Row validity", round(comp["row_validity"], 6)),
            ("Quality score", round(s["quality_score"], 6))]
    rows += [(f"Columns of type {KIND_LABEL.get(k, k)}", v) for k, v in s["kind_counts"].items()]
    rows += [(f"Finding: {f['title']}", f["text"]) for f in s["findings"]]
    return pd.DataFrame(rows, columns=["metric", "value"])


STAT_COLS = ["column", "source_name", "kind", "non_null", "nulls", "null_pct", "distinct", "type_mismatch", "min", "max",
             "mean", "median", "std", "q1", "q3", "skewness", "outliers_iqr", "outliers_z", "min_text", "max_text"]


def statistics_csv(profile: pd.DataFrame) -> bytes:
    return profile[[c for c in STAT_COLS if c in profile.columns]].to_csv(index=False).encode()


def full_report_csv(company: str, g: dict) -> bytes:
    """One CSV with every section stacked, each row tagged with its section."""
    parts = [summary_rows(company, g["summary"]).assign(section="summary")[["section", "metric", "value"]]]
    prof = g["profile"][[c for c in STAT_COLS if c in g["profile"].columns]]
    parts.append(prof.melt(id_vars=["column"], var_name="metric", value_name="value").dropna(subset=["value"])
                 .assign(section="column_statistics")[["section", "column", "metric", "value"]])
    if g["categories"] is not None and len(g["categories"]):
        c = g["categories"].rename(columns={"value": "category"})
        parts.append(c.assign(section="category_distribution", metric="count")
                     .rename(columns={"count": "value"})[["section", "column", "category", "metric", "value"]])
    if g["correlation"] is not None and len(g["correlation"]):
        c = g["correlation"]
        parts.append(pd.DataFrame({"section": "correlation", "column": c["col_a"] + " × " + c["col_b"],
                                   "metric": "pearson_r", "value": c["r"]}))
    return pd.concat(parts, ignore_index=True).to_csv(index=False).encode()


# ---------------------------------------------------------------- PDF

def _page(pdf, title: str, company: str, dataset: str, n: int):
    fig = plt.figure(figsize=A4)
    fig.text(0.07, 0.955, title, fontsize=15, fontweight="bold", color=INK)
    fig.text(0.07, 0.935, f"{company}  ·  {dataset}", fontsize=9, color=INK3)
    fig.add_artist(plt.Line2D([0.07, 0.93], [0.925, 0.925], color=RULE, lw=0.8))
    fig.text(0.07, 0.03, "FAB-LAKEHOUSE · statistical profile computed with PySpark / Spark SQL (no AI / ML)",
             fontsize=7, color=INK3)
    fig.text(0.93, 0.03, f"Page {n}", fontsize=7, color=INK3, ha="right")
    return fig


def _table(fig, rect, df: pd.DataFrame, col_widths=None, font=7.5):
    ax = fig.add_axes(rect)
    ax.axis("off")
    t = ax.table(cellText=df.values, colLabels=df.columns, loc="upper left", cellLoc="left", colLoc="left",
                 colWidths=col_widths)
    t.auto_set_font_size(False)
    t.set_fontsize(font)
    t.scale(1, 1.35)
    for (r, _c), cell in t.get_celld().items():
        cell.set_edgecolor(RULE)
        cell.set_linewidth(0.4)
        if r == 0:
            cell.set_facecolor("#eef2f7")
            cell.set_text_props(fontweight="bold", color=INK)
        else:
            cell.set_text_props(color=INK2)
    return ax


def pdf_report(company: str, g: dict) -> bytes:
    s, prof = g["summary"], g["profile"]
    ds = s["filename"]
    buf = io.BytesIO()
    page = 0
    with PdfPages(buf) as pdf:
        # 1 ---- overview
        page += 1
        fig = _page(pdf, "Dataset analysis report", company, ds, page)
        comp = s["quality_components"]
        tiles = [("Records (Silver)", f"{s['silver_rows']:,}"), ("Columns", f"{s['columns_out']}"),
                 ("Quality score", f"{s['quality_score']:.1%}"), ("Missing cells", f"{1 - comp['completeness']:.2%}"),
                 ("Duplicates removed", f"{s['duplicates_removed']:,}"), ("Quarantined", f"{s['quarantined_rows']:,}")]
        for i, (k, v) in enumerate(tiles):
            x, y = 0.07 + (i % 3) * 0.29, 0.86 - (i // 3) * 0.075
            fig.text(x, y, k, fontsize=8, color=INK3)
            fig.text(x, y - 0.03, v, fontsize=16, fontweight="bold", color=INK)
        det = pd.DataFrame([
            ("Company", company), ("Dataset", textwrap.shorten(ds, 70)), ("Format / size", f"{s['kind'].upper()} · {fmt_bytes(s['size_bytes'])}"),
            ("Run", f"{s['run_id']}  ({s['processed_at']} UTC)"),
            ("Bronze → Silver", f"{s['bronze_rows']:,} → {s['silver_rows']:,} rows (quarantined {s['quarantined_rows']:,}, "
                                f"duplicates {s['duplicates_removed']:,})"),
            ("Columns", f"{s['columns_in']} uploaded, {s['columns_out']} analysed"
                        + (f", dropped empty: {', '.join(s['empty_columns'])}" if s["empty_columns"] else "")),
            ("Column types", ", ".join(f"{KIND_LABEL.get(k, k)} {v}" for k, v in s["kind_counts"].items())),
            ("Quality score", f"{s['quality_score']:.2%}  (unweighted mean of the four components below)"),
            ("Score components", f"completeness {comp['completeness']:.2%} · uniqueness {comp['uniqueness']:.2%} · "
                                 f"validity {comp['validity']:.2%} · row validity {comp['row_validity']:.2%}"),
        ], columns=["Item", "Value"])
        det["Value"] = det["Value"].map(lambda x: textwrap.shorten(str(x), 105, placeholder=" …"))
        _table(fig, [0.07, 0.5, 0.86, 0.23], det, col_widths=[0.2, 0.8], font=7.5)
        fig.text(0.07, 0.47, "Key findings (rule-based, from the statistics)", fontsize=11, fontweight="bold", color=INK)
        y = 0.445
        for f in s["findings"]:
            lines = textwrap.wrap(f"{f['title']}: {f['text']}", 100)
            for j, line in enumerate(lines):
                fig.text(0.085 if j else 0.07, y, ("•  " if j == 0 else "") + line, fontsize=8.5, color=INK2)
                y -= 0.019
            y -= 0.008
            if y < 0.08:
                break
        if s["notes"] and y > 0.12:
            fig.text(0.07, y - 0.01, "Processing notes", fontsize=9, fontweight="bold", color=INK)
            y -= 0.03
            for n in s["notes"]:
                for line in textwrap.wrap(n, 105):
                    if y < 0.06:
                        break
                    fig.text(0.07, y, line, fontsize=7.5, color=INK3)
                    y -= 0.017
        pdf.savefig(fig)
        plt.close(fig)

        # 2 ---- data quality
        page += 1
        fig = _page(pdf, "Data quality", company, ds, page)
        ax = fig.add_axes([0.25, 0.6, 0.68, 0.28])
        p = prof.sort_values("null_pct")
        ax.barh(p["column"].str.slice(0, 28), p["null_pct"], color=ORANGE, height=0.6)
        ax.set_xlim(0, max(0.05, p["null_pct"].max() * 1.15))
        ax.xaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0))
        ax.set_title("Missing values by column (share of Silver rows)", loc="left")
        ax.tick_params(axis="y", labelsize=7)
        rules = pd.DataFrame(s["dq_rules"])
        if len(rules):
            rules["pass_rate"] = rules["pass_rate"].map(lambda x: f"{x:.2%}")
            rules["rows_failed"] = rules["rows_failed"].map(lambda x: f"{x:,}")
            fig.text(0.07, 0.54, "Validation rules (Silver)", fontsize=10, fontweight="bold", color=INK)
            _table(fig, [0.07, 0.08, 0.86, 0.44], rules.head(30)[["rule", "severity", "rows_failed", "pass_rate"]],
                   col_widths=[0.5, 0.15, 0.17, 0.18])
        pdf.savefig(fig)
        plt.close(fig)

        # 3 ---- column statistics
        cols = prof.copy()
        cols["type"] = cols["kind"].map(lambda k: KIND_LABEL.get(k, k))
        def stat(row, c):
            if row["kind"] in ("integer", "decimal"):
                return fmt_num(row[c])
            text = row.get(f"{c}_text") if c in ("min", "max") else None
            return "" if text is None or pd.isna(text) else str(text)[:16]

        for c in ["min", "max", "mean", "median", "std"]:
            cols[c] = cols.apply(stat, axis=1, args=(c,))
        cols["missing"] = cols["null_pct"].map(lambda x: f"{x:.1%}")
        cols["distinct"] = cols["distinct"].map(lambda x: f"{x:,}")
        cols["outliers"] = cols["outliers_iqr"].map(lambda x: "" if pd.isna(x) else f"{int(x):,}")
        cols["column"] = cols["column"].str.slice(0, 22)
        view = cols[["column", "type", "missing", "distinct", "min", "max", "mean", "median", "std", "outliers"]]
        for start in range(0, len(view), 34):
            page += 1
            fig = _page(pdf, "Column statistics", company, ds, page)
            _table(fig, [0.04, 0.06, 0.92, 0.85], view.iloc[start:start + 34],
                   col_widths=[0.15, 0.09, 0.07, 0.07, 0.13, 0.13, 0.09, 0.09, 0.09, 0.07], font=6.6)
            pdf.savefig(fig)
            plt.close(fig)

        # 4 ---- charts
        charts = []
        hist = g["histogram"]
        if hist is not None and len(hist):
            for c in list(dict.fromkeys(hist["column"]))[:4]:
                charts.append(("hist", c))
        cats = g["categories"]
        if cats is not None and len(cats):
            for c in list(dict.fromkeys(cats["column"]))[:2]:
                charts.append(("cat", c))
        if g["correlation"] is not None and len(g["correlation"]):
            charts.append(("corr", None))
        if g["trend"] is not None and len(g["trend"]):
            charts.append(("trend", None))
        for start in range(0, len(charts), 4):
            page += 1
            fig = _page(pdf, "Charts", company, ds, page)
            for k, (kind, col) in enumerate(charts[start:start + 4]):
                ax = fig.add_axes([0.1 + (k % 2) * 0.46, 0.53 - (k // 2) * 0.43, 0.36, 0.3])
                if kind == "hist":
                    h = hist[hist["column"] == col].sort_values("bin")
                    ax.bar(h["lo"], h["count"], width=(h["hi"] - h["lo"]) * 0.92, align="edge", color=BLUE)
                    ax.set_title(f"Distribution of {col}"[:48], loc="left")
                    ax.set_ylabel("Rows")
                elif kind == "cat":
                    d = cats[cats["column"] == col].sort_values("count").tail(10)
                    ax.barh(d["value"].astype(str).str.slice(0, 18), d["count"], color=GREEN, height=0.6)
                    ax.set_title(f"Top values of {col}"[:48], loc="left")
                    ax.tick_params(axis="y", labelsize=7)
                elif kind == "corr":
                    c = g["correlation"]
                    names = list(dict.fromkeys(list(c["col_a"]) + list(c["col_b"])))
                    m = pd.DataFrame(np.eye(len(names)), index=names, columns=names)
                    for a, b, r in zip(c["col_a"], c["col_b"], c["r"], strict=True):
                        m.loc[a, b] = m.loc[b, a] = r
                    im = ax.imshow(m.values.astype(float), cmap="RdBu", vmin=-1, vmax=1)
                    ax.set_xticks(range(len(names)), [n[:10] for n in names], rotation=60, fontsize=6, ha="right")
                    ax.set_yticks(range(len(names)), [n[:12] for n in names], fontsize=6)
                    ax.set_title("Pearson correlation", loc="left")
                    fig.colorbar(im, ax=ax, fraction=0.046, pad=0.04)
                elif kind == "trend":
                    t = g["trend"]
                    r = t[t["metric"] == "_rows"].copy()
                    r["period"] = pd.to_datetime(r["period"])
                    ax.plot(r["period"], r["value"], color=BLUE, lw=1.6)
                    ax.set_title(f"Records per {r['grain'].iloc[0]} ({r['date_column'].iloc[0]})"[:48], loc="left")
                    fig.autofmt_xdate(rotation=30)
                    ax.tick_params(axis="x", labelsize=7)
            pdf.savefig(fig)
            plt.close(fig)

        info = pdf.infodict()
        info["Title"] = f"{company} - {ds} - dataset analysis"
        info["Creator"] = "FAB-LAKEHOUSE"
        info["CreationDate"] = datetime.now(timezone.utc)
    return buf.getvalue()
