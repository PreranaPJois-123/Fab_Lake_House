"""Incremental loading and idempotency."""

import shutil

import pytest

from fablake.config import PipelineConfig
from fablake.generate import GenConfig, generate
from fablake.pipeline import ReconciliationError, run
from fablake.storage import Storage

from .conftest import SMALL, make_cfg


def _copy(src, dst, names):
    dst.mkdir(parents=True, exist_ok=True)
    for n in names:
        shutil.copy(src / n, dst / n)


def test_incremental_then_idempotent(spark, tmp_path):
    full = tmp_path / "all"
    m = generate(full, GenConfig(**SMALL))
    files = sorted(p.name for p in full.glob("*.*"))
    early = [f for f in files if f.startswith("tools") or any(f"2026-11-0{d}" in f for d in range(1, 6))]
    late = [f for f in files if f not in early]

    cfg = make_cfg(tmp_path)
    landing = tmp_path / "landing"
    _copy(full, landing, early)
    run(cfg, spark=spark)

    _copy(full, landing, late)
    second = run(cfg, spark=spark)
    new_files = {b["source"]: b["files_new"] for b in second["bronze"]}
    assert new_files == {"tools": 0, "lots": 2, "process_events": 2, "wafer_tests": 2}

    third = run(cfg, spark=spark)
    assert all(b["files_new"] == 0 and b["rows"] == 0 for b in third["bronze"])

    st = Storage(spark, cfg)
    for entity in ("lots", "process_events", "wafer_tests"):
        assert st.read("bronze", entity).count() == m[entity]["landing_rows"]
        assert st.read("silver", entity).count() == m[entity]["expected_silver_rows"]


def test_reconciliation_failure_is_raised(spark, tmp_path, monkeypatch):
    generate(tmp_path / "landing", GenConfig(**SMALL))
    cfg = make_cfg(tmp_path)

    from fablake import silver

    real = silver.EntityResult.reconciled
    monkeypatch.setattr(silver.EntityResult, "reconciled", property(lambda self: False))
    with pytest.raises(ReconciliationError):
        run(cfg, layers=["bronze", "silver"], spark=spark)
    monkeypatch.setattr(silver.EntityResult, "reconciled", real)
    runs = Storage(spark, cfg).read("ops", "pipeline_runs").collect()
    assert runs[-1].status == "FAILED"


def test_config_validation(tmp_path):
    with pytest.raises(ValueError):
        PipelineConfig(storage_mode="s3")
    with pytest.raises(ValueError):
        PipelineConfig(table_format="csv")
    p = tmp_path / "c.yml"
    p.write_text("landing_path: x\nnot_a_key: 1\n")
    with pytest.raises(ValueError, match="not_a_key"):
        PipelineConfig.load(p)


def test_missing_landing_path_fails_clearly(spark, tmp_path):
    with pytest.raises(FileNotFoundError):
        run(make_cfg(tmp_path), layers=["bronze"], spark=spark)
