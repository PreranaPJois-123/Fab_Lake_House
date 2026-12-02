import csv
import hashlib
import json

from fablake.generate import GenConfig, generate

CFG = dict(days=3, lots_per_day=4, wafers_per_lot=5, seed=11)


def _digest(folder):
    h = hashlib.sha256()
    for p in sorted(folder.glob("*.*")):
        h.update(p.name.encode())
        h.update(p.read_bytes())
    return h.hexdigest()


def test_same_seed_gives_identical_files(tmp_path):
    generate(tmp_path / "a", GenConfig(**CFG))
    generate(tmp_path / "b", GenConfig(**CFG))
    assert _digest(tmp_path / "a") == _digest(tmp_path / "b")


def test_different_seed_changes_data(tmp_path):
    generate(tmp_path / "a", GenConfig(**CFG))
    generate(tmp_path / "b", GenConfig(**{**CFG, "seed": 12}))
    assert _digest(tmp_path / "a") != _digest(tmp_path / "b")


def test_manifest_matches_files(tmp_path):
    m = generate(tmp_path, GenConfig(**CFG))
    events = sum(1 for p in tmp_path.glob("process_events_*.csv") for _ in csv.DictReader(open(p)))
    lots = sum(1 for p in tmp_path.glob("lots_*.csv") for _ in csv.DictReader(open(p)))
    tests = sum(1 for p in tmp_path.glob("wafer_tests_*.jsonl") for line in open(p) if line.strip())
    assert events == m["process_events"]["landing_rows"]
    assert lots == m["lots"]["landing_rows"]
    assert tests == m["wafer_tests"]["landing_rows"]
    assert events == 3 * 4 * 5 * 5 + m["process_events"]["duplicates"]  # days*lots*wafers*steps


def test_clean_mode_has_no_defects(tmp_path):
    m = generate(tmp_path, GenConfig(**CFG, inject_defects=False))
    for entity in ("process_events", "lots", "wafer_tests"):
        assert m[entity]["defect_rows"] == 0 and m[entity]["duplicates"] == 0
    for p in tmp_path.glob("wafer_tests_*.jsonl"):
        for line in open(p):
            json.loads(line)  # every line parses
