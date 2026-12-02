"""Plotly theme and chart helpers for the dark navy surface.

Palette: categorical slots validated (CVD + contrast) against the card surface #101827.
Colours follow the entity (a product or tool type always has the same colour), never its rank.
"""

from __future__ import annotations

import plotly.graph_objects as go
import plotly.io as pio
import streamlit as st

SURFACE = "#101827"
TEXT, TEXT2, TEXT3 = "#e6ebf4", "#93a0b8", "#64708a"
GRID, AXIS = "#1c2740", "#33405a"
SERIES = ["#338ced", "#e76624", "#00a888", "#d28e05", "#e24d8b", "#0aac23", "#9887ef", "#eb6263"]
STATUS = {"OK": "#0aac23", "WATCH": "#fbb315", "ALERT": "#dc3c3d", "NO_DATA": "#64708a"}
GOOD, CRITICAL, NEUTRAL = "#0aac23", "#dc3c3d", "#3a4660"
# Diverging blue <-> red with a neutral midpoint, for "vs peers" deltas.
DIVERGING = [[0.0, "#eb6263"], [0.5, "#26314a"], [1.0, "#338ced"]]
SEQUENTIAL = [[0.0, "#152036"], [0.35, "#1b64be"], [0.7, "#338ced"], [1.0, "#9dc8f7"]]

PRODUCT_COLORS = {"P-A100": SERIES[0], "P-B200": SERIES[1], "P-C300": SERIES[2]}
TYPE_COLORS = {"LITHO": SERIES[0], "ETCH": SERIES[1], "CVD": SERIES[2], "CMP": SERIES[3], "IMPLANT": SERIES[4]}

FONT = "Inter, system-ui, -apple-system, Segoe UI, sans-serif"

pio.templates["fab"] = go.layout.Template(layout=go.Layout(
    font=dict(family=FONT, size=12, color=TEXT2),
    paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
    colorway=SERIES,
    margin=dict(l=4, r=12, t=36, b=4),
    xaxis=dict(automargin=True, gridcolor=GRID, linecolor=AXIS, zerolinecolor=AXIS, tickcolor=AXIS, showgrid=False,
               title=dict(font=dict(size=11, color=TEXT3)), tickfont=dict(size=11, color=TEXT2)),
    yaxis=dict(automargin=True, gridcolor=GRID, linecolor="rgba(0,0,0,0)", zerolinecolor=AXIS, gridwidth=1,
               title=dict(font=dict(size=11, color=TEXT3)), tickfont=dict(size=11, color=TEXT2)),
    legend=dict(traceorder="normal", orientation="h", yanchor="bottom", y=1.0, xanchor="left", x=0, font=dict(size=11, color=TEXT2),
                bgcolor="rgba(0,0,0,0)", itemsizing="constant", title=dict(text="")),
    hoverlabel=dict(bgcolor="#0b1222", bordercolor="#2b3753", font=dict(family=FONT, size=12, color=TEXT)),
    hovermode="closest",
    bargap=0.28, bargroupgap=0.08,
))
pio.templates.default = "fab"

CONFIG = {"displaylogo": False, "responsive": True,
          "modeBarButtonsToRemove": ["lasso2d", "select2d", "autoScale2d", "toggleSpikelines"],
          "toImageButtonOptions": {"format": "png", "scale": 2}}


def finish(fig: go.Figure, height: int = 320, legend: bool = True) -> go.Figure:
    fig.update_layout(height=height, showlegend=legend)
    fig.update_traces(selector=dict(type="scatter", mode="lines+markers"),
                      line=dict(width=2), marker=dict(size=7, line=dict(width=1.5, color=SURFACE)))
    fig.update_traces(selector=dict(type="scatter", mode="lines"), line=dict(width=2))
    return fig


def show(fig: go.Figure, key: str, height: int = 320, legend: bool = True, filename: str | None = None) -> None:
    finish(fig, height, legend)
    cfg = dict(CONFIG, toImageButtonOptions=dict(CONFIG["toImageButtonOptions"], filename=filename or key))
    st.plotly_chart(fig, key=key, config=cfg, width="stretch", theme=None)


def pct_axis(fig: go.Figure, axis: str = "y", digits: int = 0) -> go.Figure:
    fig.update_layout(**{f"{axis}axis": dict(tickformat=f".{digits}%")})
    return fig
