"""Deterministic synthetic data generator for a semiconductor fab.

Produces the raw "landing zone" files the pipeline ingests:

* ``tools_master.jsonl``            - tool master data (nested chambers array)
* ``lots_<date>.csv``               - MES lot records, one file per day
* ``process_events_<date>.csv``     - per-wafer process step + sensor summary
* ``wafer_tests_<date>.jsonl``      - end-of-line wafer sort results (nested bins)

Real fab feeds are messy, so the generator injects a known number of defects
(nulls, out-of-range sensor values, bad timestamps, orphan keys, malformed JSON,
re-sent duplicates). It records exactly what it injected in
``_meta/generation_manifest.json`` so the tests can check that the data-quality
layer catches every defect and nothing else.

It also simulates a real process problem: from ``drift_start_day`` the chamber
temperature on one etch tool (``drift_tool``) drifts upward and the wafers it
processes lose yield. The Gold layer is expected to find this on its own.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import random
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

ROUTE = ["LITHO", "ETCH", "CVD", "CMP", "IMPLANT"]

# (mean, std-dev) per sensor for each tool type.
SETPOINTS: dict[str, dict[str, tuple[float, float]]] = {
    "LITHO": {"temperature_c": (23.0, 0.3), "pressure_torr": (760.0, 1.0),
              "rf_power_w": (5.0, 0.2), "gas_flow_sccm": (40.0, 1.0)},
    "ETCH": {"temperature_c": (60.0, 1.5), "pressure_torr": (0.05, 0.002),
             "rf_power_w": (800.0, 10.0), "gas_flow_sccm": (120.0, 3.0)},
    "CVD": {"temperature_c": (400.0, 4.0), "pressure_torr": (2.0, 0.05),
            "rf_power_w": (300.0, 6.0), "gas_flow_sccm": (250.0, 5.0)},
    "CMP": {"temperature_c": (25.0, 0.5), "pressure_torr": (760.0, 1.0),
            "rf_power_w": (10.0, 0.5), "gas_flow_sccm": (30.0, 1.0)},
    "IMPLANT": {"temperature_c": (30.0, 1.0), "pressure_torr": (0.0001, 0.000005),
                "rf_power_w": (150.0, 4.0), "gas_flow_sccm": (15.0, 0.5)},
}

# product -> (die per wafer, baseline yield)
PRODUCTS: dict[str, tuple[int, float]] = {
    "P-A100": (480, 0.93),
    "P-B200": (520, 0.92),
    "P-C300": (610, 0.91),
}

FAIL_BINS = [(2, "OPEN_SHORT"), (3, "LEAKAGE"), (4, "VTH_SHIFT"), (5, "SPEED"), (6, "PARAMETRIC")]
TS_FMT = "%Y-%m-%d %H:%M:%S"

EVENT_FIELDS = ["event_id", "lot_id", "wafer_id", "step_seq", "step_name", "tool_id",
                "chamber_id", "event_ts", "temperature_c", "pressure_torr", "rf_power_w",
                "gas_flow_sccm"]
LOT_FIELDS = ["lot_id", "product_id", "wafer_count", "priority", "start_ts", "end_ts"]


@dataclass
class DefectPlan:
    """How many defects of each kind to inject. All counts are exact."""

    events: dict[str, int] = field(default_factory=lambda: {
        "null_tool_id": 7, "unknown_tool_id": 5, "negative_pressure": 6,
        "temperature_out_of_range": 4, "bad_timestamp": 5, "orphan_lot_id": 3,
    })
    event_duplicates: int = 12
    lots: dict[str, int] = field(default_factory=lambda: {
        "invalid_wafer_count": 2, "end_before_start": 2,
    })
    lot_duplicates: int = 3
    wafer_tests: dict[str, int] = field(default_factory=lambda: {
        "malformed_json": 3, "good_gt_total": 4, "null_wafer_id": 2,
    })
    wafer_test_duplicates: int = 4


@dataclass
class GenConfig:
    start_date: date = date(2026, 11, 1)
    days: int = 7
    lots_per_day: int = 30
    wafers_per_lot: int = 25
    tools_per_type: int = 4
    drift_tool: str = "ETCH-02"
    drift_start_day: int = 3          # zero-based day index
    drift_sigma_per_day: float = 1.5  # temperature shift added per drift day, in std-devs
    yield_penalty_per_day: float = 0.03
    seed: int = 42
    inject_defects: bool = True
    defects: DefectPlan = field(default_factory=DefectPlan)


def _sig(x: float) -> float:
    """Round to 6 significant digits so tiny values (e.g. implant pressure) survive."""
    return float(f"{x:.6g}")


def _tools(cfg: GenConfig, rng: random.Random) -> list[dict]:
    tools = []
    vendors = ["AMX", "LRC", "TEL", "KLA"]
    for ttype in ROUTE:
        for i in range(1, cfg.tools_per_type + 1):
            tool_id = f"{ttype}-{i:02d}"
            tools.append({
                "tool_id": tool_id,
                "tool_type": ttype,
                "fab_area": f"BAY-{ROUTE.index(ttype) + 1}",
                "vendor": rng.choice(vendors),
                "install_date": (date(2019, 1, 1) + timedelta(days=rng.randint(0, 1800))).isoformat(),
                "status": "ACTIVE",
                "chambers": [
                    {"chamber_id": f"{tool_id}-CH{c}", "max_rf_power_w": 1200.0}
                    for c in range(1, 4)
                ],
            })
    # An idle tool that exists in master data but runs nothing.
    tools.append({
        "tool_id": f"CMP-{cfg.tools_per_type + 1:02d}", "tool_type": "CMP", "fab_area": "BAY-4",
        "vendor": "AMX", "install_date": "2026-10-15", "status": "IDLE",
        "chambers": [{"chamber_id": f"CMP-{cfg.tools_per_type + 1:02d}-CH1", "max_rf_power_w": 1200.0}],
    })
    return tools


def generate(out_dir: str | Path, cfg: GenConfig | None = None) -> dict:
    """Generate all landing files under ``out_dir``. Returns the manifest dict."""
    cfg = cfg or GenConfig()
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    rng = random.Random(cfg.seed)

    tools = _tools(cfg, rng)
    active = {t: [x["tool_id"] for x in tools if x["tool_type"] == t and x["status"] == "ACTIVE"]
              for t in ROUTE}
    # Each tool runs slightly off the nominal setpoint (tool-to-tool matching error).
    tool_means = {
        tool_id: {p: m + rng.gauss(0, 0.5 * s) for p, (m, s) in SETPOINTS[ttype].items()}
        for ttype, ids in active.items() for tool_id in ids
    }

    events_by_day: list[list[dict]] = []
    lots_by_day: list[list[dict]] = []
    tests_by_day: list[list[dict]] = []

    for d in range(cfg.days):
        day = cfg.start_date + timedelta(days=d)
        day_start = datetime(day.year, day.month, day.day)
        drift_days = d - cfg.drift_start_day + 1 if d >= cfg.drift_start_day else 0
        ev_day, lot_day, test_day = [], [], []
        ev_seq = 0
        for i in range(cfg.lots_per_day):
            lot_id = f"L{day:%m%d}{i:03d}"
            product = rng.choice(sorted(PRODUCTS))
            die, base_yield = PRODUCTS[product]
            lot_noise = rng.gauss(0, 0.008)
            start = day_start + timedelta(minutes=rng.randint(0, 6 * 60))
            t = start
            etch_tool = None
            for step_seq, ttype in enumerate(ROUTE, start=1):
                t += timedelta(minutes=rng.randint(60, 180))
                tool_id = rng.choice(active[ttype])   # the whole lot runs on one tool per step
                if ttype == "ETCH":
                    etch_tool = tool_id
                for w in range(cfg.wafers_per_lot):
                    sensors = {}
                    for p, (_, s) in SETPOINTS[ttype].items():
                        v = rng.gauss(tool_means[tool_id][p], s)
                        if p == "temperature_c" and tool_id == cfg.drift_tool and drift_days:
                            v += drift_days * cfg.drift_sigma_per_day * s
                        sensors[p] = _sig(v)
                    ev_seq += 1
                    ev_day.append({
                        "event_id": f"E{day:%m%d}{ev_seq:07d}",
                        "lot_id": lot_id,
                        "wafer_id": f"{lot_id}-W{w + 1:02d}",
                        "step_seq": step_seq,
                        "step_name": ttype,
                        "tool_id": tool_id,
                        "chamber_id": f"{tool_id}-CH{rng.randint(1, 3)}",
                        "event_ts": (t + timedelta(seconds=90 * w)).strftime(TS_FMT),
                        **sensors,
                    })
            end = t + timedelta(hours=1, seconds=90 * cfg.wafers_per_lot)
            lot_day.append({
                "lot_id": lot_id, "product_id": product, "wafer_count": cfg.wafers_per_lot,
                "priority": rng.choice(["NORMAL", "NORMAL", "NORMAL", "HOT"]),
                "start_ts": start.strftime(TS_FMT), "end_ts": end.strftime(TS_FMT),
            })
            penalty = cfg.yield_penalty_per_day * drift_days if etch_tool == cfg.drift_tool else 0.0
            for w in range(cfg.wafers_per_lot):
                p = min(max(base_yield + lot_noise - penalty, 0.0), 1.0)
                good = round(die * p + rng.gauss(0, math.sqrt(die * p * (1 - p))))
                good = min(max(good, 0), die)
                fails = die - good
                weights = [rng.random() for _ in FAIL_BINS]
                tot_w = sum(weights)
                fail_counts = [int(fails * x / tot_w) for x in weights]
                fail_counts[0] += fails - sum(fail_counts)
                bins = [{"bin": 1, "category": "PASS", "count": good}] + [
                    {"bin": b, "category": c, "count": n}
                    for (b, c), n in zip(FAIL_BINS, fail_counts, strict=True)
                ]
                test_day.append({
                    "wafer_id": f"{lot_id}-W{w + 1:02d}",
                    "lot_id": lot_id,
                    "tester_id": f"SORT-{rng.randint(1, 3):02d}",
                    "test_ts": (end + timedelta(hours=2, seconds=30 * w)).strftime(TS_FMT),
                    "summary": {"total_die": die, "good_die": good},
                    "bins": bins,
                })
        events_by_day.append(ev_day)
        lots_by_day.append(lot_day)
        tests_by_day.append(test_day)

    manifest = {
        "config": {k: (v.isoformat() if isinstance(v, date) else v)
                   for k, v in asdict(cfg).items() if k != "defects"},
        "process_events": {"generated": sum(map(len, events_by_day)), "defects": {}, "duplicates": 0},
        "lots": {"generated": sum(map(len, lots_by_day)), "defects": {}, "duplicates": 0},
        "wafer_tests": {"generated": sum(map(len, tests_by_day)), "defects": {}, "duplicates": 0},
        "tools": {"generated": len(tools), "defects": {}, "duplicates": 0},
    }
    malformed_lines: set[int] = set()

    if cfg.inject_defects:
        plan = cfg.defects
        dirty_events = _inject_events(events_by_day, plan, rng)
        manifest["process_events"]["defects"] = dict(plan.events)
        manifest["process_events"]["duplicates"] = _resend_duplicates(
            events_by_day, plan.event_duplicates, dirty_events, rng)

        bad_lots = _inject_lots(lots_by_day, plan, cfg, rng)
        manifest["lots"]["defects"] = dict(plan.lots)
        manifest["lots"]["generated"] += len(bad_lots)
        manifest["lots"]["duplicates"] = _resend_duplicates(lots_by_day, plan.lot_duplicates, bad_lots, rng)

        dirty_tests, malformed_lines = _inject_tests(tests_by_day, plan, rng)
        manifest["wafer_tests"]["defects"] = dict(plan.wafer_tests)
        manifest["wafer_tests"]["duplicates"] = _resend_duplicates(
            tests_by_day, plan.wafer_test_duplicates, dirty_tests, rng)

    # ---- write landing files ----
    with open(out / "tools_master.jsonl", "w", encoding="utf-8") as fh:
        for t in tools:
            fh.write(json.dumps(t) + "\n")
    for d in range(cfg.days):
        tag = (cfg.start_date + timedelta(days=d)).isoformat()
        _write_csv(out / f"process_events_{tag}.csv", EVENT_FIELDS, events_by_day[d])
        _write_csv(out / f"lots_{tag}.csv", LOT_FIELDS, lots_by_day[d])
        with open(out / f"wafer_tests_{tag}.jsonl", "w", encoding="utf-8") as fh:
            for rec in tests_by_day[d]:
                line = json.dumps(rec)
                if id(rec) in malformed_lines:
                    line = line[: len(line) // 2]   # truncated record, as from a broken upload
                fh.write(line + "\n")

    for key in ("process_events", "lots", "wafer_tests", "tools"):
        m = manifest[key]
        m["defect_rows"] = sum(m["defects"].values())
        m["landing_rows"] = m["generated"] + m["duplicates"]
        m["expected_silver_rows"] = m["generated"] - m["defect_rows"]
    meta = out / "_meta"
    meta.mkdir(exist_ok=True)
    (meta / "generation_manifest.json").write_text(json.dumps(manifest, indent=2))
    return manifest


def _write_csv(path: Path, fields: list[str], rows: list[dict]) -> None:
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for r in rows:
            w.writerow({k: ("" if r.get(k) is None else r.get(k)) for k in fields})


def _pick(pool: list[tuple[int, int]], n: int, used: set, rng: random.Random) -> list[tuple[int, int]]:
    choices = [x for x in pool if x not in used]
    picked = rng.sample(choices, n)
    used.update(picked)
    return picked


def _inject_events(days: list[list[dict]], plan: DefectPlan, rng: random.Random) -> set[int]:
    pool = [(d, i) for d, rows in enumerate(days) for i in range(len(rows))]
    used: set = set()
    for kind, n in plan.events.items():
        for d, i in _pick(pool, n, used, rng):
            r = days[d][i]
            if kind == "null_tool_id":
                r["tool_id"] = None
            elif kind == "unknown_tool_id":
                r["tool_id"] = "ETCH-99"
            elif kind == "negative_pressure":
                r["pressure_torr"] = -abs(r["pressure_torr"])
            elif kind == "temperature_out_of_range":
                r["temperature_c"] = 5000.0
            elif kind == "bad_timestamp":
                r["event_ts"] = "2026-13-45 99:61:00"
            elif kind == "orphan_lot_id":
                r["lot_id"] = "L9999999"
    return {id(days[d][i]) for d, i in used}


def _inject_lots(days: list[list[dict]], plan: DefectPlan, cfg: GenConfig, rng: random.Random) -> set[int]:
    """Bad lot records are extra lots (no wafers ran on them), so they don't cascade.

    Returns the ids of the bad records so they are never picked as re-sent duplicates.
    """
    added = 0
    dirty: set[int] = set()
    for kind, n in plan.lots.items():
        for k in range(n):
            d = rng.randrange(cfg.days)
            day = cfg.start_date + timedelta(days=d)
            start = datetime(day.year, day.month, day.day, 9)
            rec = {"lot_id": f"L{day:%m%d}9{added:02d}", "product_id": "P-A100",
                   "wafer_count": cfg.wafers_per_lot, "priority": "NORMAL",
                   "start_ts": start.strftime(TS_FMT),
                   "end_ts": (start + timedelta(hours=12)).strftime(TS_FMT)}
            if kind == "invalid_wafer_count":
                rec["wafer_count"] = 0 if k % 2 == 0 else 30
            elif kind == "end_before_start":
                rec["end_ts"] = (start - timedelta(hours=3)).strftime(TS_FMT)
            days[d].append(rec)
            dirty.add(id(rec))
            added += 1
    return dirty


def _inject_tests(days: list[list[dict]], plan: DefectPlan, rng: random.Random) -> tuple[set[int], set[int]]:
    pool = [(d, i) for d, rows in enumerate(days) for i in range(len(rows))]
    used: set = set()
    malformed: set[int] = set()
    for kind, n in plan.wafer_tests.items():
        for d, i in _pick(pool, n, used, rng):
            r = days[d][i]
            if kind == "malformed_json":
                malformed.add(id(r))
            elif kind == "good_gt_total":
                r["summary"]["good_die"] = r["summary"]["total_die"] + 7
            elif kind == "null_wafer_id":
                r["wafer_id"] = None
    return {id(days[d][i]) for d, i in used}, malformed


def _resend_duplicates(days: list[list[dict]], n: int, dirty: set[int], rng: random.Random) -> int:
    """Copy n clean records from day d into day d+1's file (an upstream re-send)."""
    if n == 0 or len(days) < 2:
        return 0
    pool = [(d, i) for d in range(len(days) - 1) for i, r in enumerate(days[d]) if id(r) not in dirty]
    picks = rng.sample(pool, n)
    for d, i in picks:
        days[d + 1].append(json.loads(json.dumps(days[d][i])))
    return n


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description="Generate synthetic fab landing data.")
    ap.add_argument("--out", default="data/landing")
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--lots-per-day", type=int, default=30)
    ap.add_argument("--wafers-per-lot", type=int, default=25)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--no-defects", action="store_true")
    a = ap.parse_args(argv)
    m = generate(a.out, GenConfig(days=a.days, lots_per_day=a.lots_per_day,
                                  wafers_per_lot=a.wafers_per_lot, seed=a.seed,
                                  inject_defects=not a.no_defects))
    print(json.dumps({k: v for k, v in m.items() if k != "config"}, indent=2))


if __name__ == "__main__":
    main()
