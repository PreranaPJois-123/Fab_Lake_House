"""Render docs/etch02_drift.png from the Gold tables of a local run.

    pip install matplotlib
    python scripts/plot_drift.py --conf conf/local.yml --tool ETCH-02
"""

from __future__ import annotations

import argparse

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402

from fablake.config import PipelineConfig  # noqa: E402
from fablake.storage import Storage, get_spark  # noqa: E402

TXT, TXT2, GRID = "#191919", "#666666", "#e6e6e6"
BLUE, ORANGE, CRITICAL, LIMIT = "#257de0", "#f47230", "#ec4647", "#9c9c9c"


def _style() -> None:
    plt.rcParams.update({
        "font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": GRID,
        "axes.labelcolor": TXT2, "xtick.color": TXT2, "ytick.color": TXT2,
        "axes.spines.top": False, "axes.spines.right": False,
    })


def _spc_panel(ax, spc, baseline_days: int, tool: str) -> None:
    labels = [r.process_date.strftime("%b %d") for r in spc]
    x = list(range(len(labels)))
    first = spc[0]
    ax.axhspan(first.lcl, first.ucl, color="#f3f3f3", zorder=0)
    ax.axvspan(-0.4, baseline_days - 0.5, color="#cce3fd", alpha=0.25, zorder=0)
    for value, text, style in [(first.ucl, "UCL (+3σ)", "--"), (first.lcl, "LCL (−3σ)", "--"),
                               (first.baseline_mean, "baseline mean", ":")]:
        ax.axhline(value, color=LIMIT, lw=1, ls=style, zorder=1)
        ax.text(len(x) - 0.55, value, text, va="bottom", fontsize=8, color=TXT2,
                bbox={"fc": "white", "ec": "none", "pad": 1})
    ax.plot(x, [r.daily_mean for r in spc], color=BLUE, lw=2, zorder=3)
    for i, r in enumerate(spc):
        ax.scatter(i, r.daily_mean, s=60 if r.out_of_control else 36,
                   color=CRITICAL if r.out_of_control else BLUE, edgecolor="white", lw=2, zorder=4)
        if r.out_of_control:
            ax.annotate(f"{r.shift_sigma:+.1f}σ", (i, r.daily_mean), xytext=(0, 9),
                        textcoords="offset points", ha="center", fontsize=8, color=TXT)
    ax.text((baseline_days - 1) / 2, ax.get_ylim()[0], "baseline window", ha="center", va="bottom",
            fontsize=8, color=TXT2)
    ax.set_xticks(x, labels)
    ax.set_xlim(-0.4, len(x) + 0.9)
    ax.set_ylabel("°C")
    ax.set_title(f"{tool} chamber temperature (daily mean)", loc="left", color=TXT, fontsize=11, pad=10)
    ax.grid(axis="y", color=GRID, lw=0.6)
    ax.set_axisbelow(True)


def _yield_panel(ax, rows, tool: str) -> None:
    labels = [r.process_date.strftime("%b %d") for r in rows]
    x = list(range(len(labels)))
    own = [r.avg_yield * 100 for r in rows]
    peers = [r.peer_avg_yield * 100 for r in rows]
    tool_type = rows[0].tool_type
    for series, color in [(peers, ORANGE), (own, BLUE)]:
        ax.plot(x, series, color=color, lw=2, marker="o", ms=6, mec="white", mew=2)
    end = len(x) - 1
    ax.text(end + 0.15, peers[-1], f"other {tool_type} tools", color=TXT, fontsize=8, va="center")
    ax.text(end + 0.15, own[-1], tool, color=TXT, fontsize=8, va="center")
    ax.annotate("", xy=(end, own[-1] + 0.4), xytext=(end, peers[-1] - 0.4),
                arrowprops={"arrowstyle": "<->", "color": LIMIT, "lw": 1})
    ax.text(end - 0.08, (own[-1] + peers[-1]) / 2, f"{rows[-1].yield_delta_pp:+.1f} pp",
            ha="right", va="center", fontsize=9, color=TXT)
    ax.set_xticks(x, labels)
    ax.set_xlim(-0.4, len(x) + 0.9)
    ax.set_ylabel("wafer yield (%)")
    ax.set_title(f"Yield of wafers processed: {tool} vs peers", loc="left", color=TXT, fontsize=11, pad=10)
    ax.grid(axis="y", color=GRID, lw=0.6)
    ax.set_axisbelow(True)
    ax.legend([Line2D([], [], color=BLUE, lw=2, marker="o"), Line2D([], [], color=ORANGE, lw=2, marker="o")],
              [tool, f"other {tool_type} tools"], frameon=False, loc="lower left", fontsize=8)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--conf", default="conf/local.yml")
    ap.add_argument("--tool", default="ETCH-02")
    ap.add_argument("--out", default="docs/etch02_drift.png")
    a = ap.parse_args()
    cfg = PipelineConfig.load(a.conf)
    st = Storage(get_spark(cfg.table_format), cfg)
    spc = (st.read("gold", "sensor_spc")
           .filter(f"tool_id = '{a.tool}' AND parameter = 'temperature_c'").orderBy("process_date").collect())
    daily = (st.read("gold", "tool_daily_yield")
             .filter(f"tool_id = '{a.tool}'").orderBy("process_date").collect())

    _style()
    fig, (left, right) = plt.subplots(1, 2, figsize=(12, 4.4), dpi=150)
    _spc_panel(left, spc, cfg.spc_baseline_days, a.tool)
    _yield_panel(right, daily, a.tool)
    fig.tight_layout()
    fig.savefig(a.out, facecolor="white")
    print(f"wrote {a.out}")


if __name__ == "__main__":
    main()
