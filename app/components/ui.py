"""Reusable presentational pieces: page header, KPI cards, badges, callouts, empty states."""

from __future__ import annotations

import html
from pathlib import Path

import streamlit as st

_CSS = Path(__file__).resolve().parents[1] / "styles" / "theme.css"

# Stroke icons (24x24 grid, 1.8px stroke) drawn inline so they inherit currentColor.
_ICONS = {
    "wafer": '<circle cx="12" cy="12" r="9"/><path d="M12 3v18M3 12h18M6 6l12 12M18 6 6 18" opacity=".35"/>',
    "yield": '<path d="M3 17l6-6 4 4 8-8"/><path d="M15 7h6v6"/>',
    "layers": '<path d="m12 3 9 5-9 5-9-5 9-5z"/><path d="m3 13 9 5 9-5"/>',
    "alert": '<path d="M12 3 2 20h20L12 3z"/><path d="M12 10v4M12 17h.01"/>',
    "tool": '<rect x="4" y="4" width="16" height="16" rx="2"/><path d="M9 9h6v6H9z"/><path d="M9 1v3M15 1v3M9 20v3M15 20v3M20 9h3M20 14h3M1 9h3M1 14h3"/>',
    "shield": '<path d="M12 3 4 6v6c0 5 3.5 8 8 9 4.5-1 8-4 8-9V6l-8-3z"/><path d="m9 12 2 2 4-4"/>',
    "db": '<ellipse cx="12" cy="5" rx="8" ry="3"/><path d="M4 5v14c0 1.7 3.6 3 8 3s8-1.3 8-3V5"/><path d="M4 12c0 1.7 3.6 3 8 3s8-1.3 8-3"/>',
    "copy": '<rect x="8" y="8" width="13" height="13" rx="2"/><path d="M16 8V5a2 2 0 0 0-2-2H5a2 2 0 0 0-2 2v9a2 2 0 0 0 2 2h3"/>',
    "x": '<circle cx="12" cy="12" r="9"/><path d="m15 9-6 6M9 9l6 6"/>',
    "check": '<circle cx="12" cy="12" r="9"/><path d="m8 12 3 3 5-6"/>',
    "info": '<circle cx="12" cy="12" r="9"/><path d="M12 11v5M12 8h.01"/>',
    "pulse": '<path d="M3 12h4l3-8 4 16 3-8h4"/>',
    "clock": '<circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/>',
    "box": '<path d="m21 8-9-5-9 5v8l9 5 9-5V8z"/><path d="m3 8 9 5 9-5M12 13v8"/>',
    "missing": '<rect x="3" y="3" width="18" height="18" rx="2" stroke-dasharray="3 3"/>',
    "file": '<path d="M14 3H6a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V9l-6-6z"/><path d="M14 3v6h6"/>',
}


def icon(name: str) -> str:
    return (f'<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" '
            f'stroke-linecap="round" stroke-linejoin="round">{_ICONS.get(name, _ICONS["info"])}</svg>')


def inject_css() -> None:
    st.markdown(f"<style>{_CSS.read_text()}</style>", unsafe_allow_html=True)


def esc(x) -> str:
    return html.escape(str(x))


def page_header(eyebrow: str, title: str, subtitle: str, chips: list[tuple[str, str]] | None = None) -> None:
    meta = "".join(f'<span class="chip">{esc(k)} <b>{esc(v)}</b></span>' for k, v in (chips or []))
    st.markdown(
        f'<div class="page-head"><div><div class="eyebrow">{esc(eyebrow)}</div>'
        f'<div class="page-title">{esc(title)}</div><div class="page-sub">{esc(subtitle)}</div></div>'
        f'<div class="head-meta">{meta}</div></div>', unsafe_allow_html=True)


def kpis(items: list[dict]) -> None:
    """items: dicts with label, value, sub (optional), icon, tone (good|warning|critical|neutral)."""
    cards = []
    for i, k in enumerate(items):
        cards.append(
            f'<div class="kpi tone-{k.get("tone", "accent")}" style="animation-delay:{i * 45}ms">'
            f'<div class="kpi-top"><span class="kpi-label">{esc(k["label"])}</span>'
            f'<span class="kpi-icon">{icon(k.get("icon", "info"))}</span></div>'
            f'<div class="kpi-value{" small" if k.get("small") else ""}">{esc(k["value"])}</div>'
            f'<div class="kpi-sub">{esc(k.get("sub", ""))}</div></div>')
    n = len(items)
    st.markdown(f'<div class="kpi-grid n{n}" style="--n:{n}">{"".join(cards)}</div>', unsafe_allow_html=True)


def section(title: str, caption: str = "") -> None:
    cap = f'<div class="section-cap">{esc(caption)}</div>' if caption else ""
    st.markdown(f'<div class="section-title">{esc(title)}</div>{cap}', unsafe_allow_html=True)


def card_head(title: str, caption: str = "") -> None:
    cap = f'<div class="card-cap">{esc(caption)}</div>' if caption else ""
    st.markdown(f'<div class="card-title">{esc(title)}</div>{cap}', unsafe_allow_html=True)


def card(key: str):
    """A bordered surface. Styled through the ``st-key-card*`` class Streamlit adds for keyed containers."""
    return st.container(key=f"card_{key}")


_BADGE = {"OK": ("ok", "check", "OK"), "WATCH": ("watch", "alert", "WATCH"),
          "ALERT": ("alert", "alert", "ALERT"), "NO_DATA": ("nodata", "missing", "NO DATA"),
          "PASS": ("ok", "check", "PASS"), "FAIL": ("alert", "x", "FAIL"),
          "SUCCEEDED": ("ok", "check", "SUCCEEDED"), "FAILED": ("alert", "x", "FAILED")}


def badge(status: str) -> str:
    cls, ic, label = _BADGE.get(status, ("nodata", "info", status))
    return f'<span class="badge {cls}">{icon(ic)}{esc(label)}</span>'


def callout(kind: str, title: str, body: str, ic: str | None = None) -> None:
    ic = ic or {"critical": "alert", "good": "check", "warning": "alert"}.get(kind, "info")
    st.markdown(f'<div class="callout {kind}">{icon(ic)}<div><div class="c-title">{esc(title)}</div>'
                f'<div class="c-body">{body}</div></div></div>', unsafe_allow_html=True)


def empty(title: str, body: str = "Run the pipeline to populate this view: "
          "<code>python -m fablake.pipeline --conf conf/local.yml</code>") -> None:
    st.markdown(f'<div class="empty"><div class="e-title">{esc(title)}</div><div>{body}</div></div>',
                unsafe_allow_html=True)


def html_block(markup: str) -> None:
    st.markdown(markup, unsafe_allow_html=True)
