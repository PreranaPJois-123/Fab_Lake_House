"""Shared page context: data version (cache key) and the global date filter set in the sidebar."""

from __future__ import annotations

from datetime import date

import streamlit as st


def version() -> float:
    return st.session_state.get("_data_version", 0.0)


def date_range() -> tuple[date, date] | None:
    rng = st.session_state.get("_date_range")
    if isinstance(rng, (tuple, list)) and len(rng) == 2:
        return rng[0], rng[1]
    return None


def range_label() -> str:
    r = date_range()
    return "All dates" if not r else f"{r[0]:%b %d} – {r[1]:%b %d, %Y}"
