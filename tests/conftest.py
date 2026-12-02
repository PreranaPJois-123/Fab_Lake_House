import json
import os

import pytest

from fablake.config import PipelineConfig
from fablake.generate import GenConfig, generate
from fablake.pipeline import run
from fablake.storage import Storage, get_spark

TABLE_FORMAT = os.environ.get("FABLAKE_FORMAT", "parquet")

# Small but complete dataset: 7 days so there is a baseline window and a drift window.
SMALL = dict(days=7, lots_per_day=12, wafers_per_lot=10, seed=7)


@pytest.fixture(scope="session")
def spark():
    s = get_spark(TABLE_FORMAT, app_name="fablake-tests")
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def make_cfg(tmp, **kw) -> PipelineConfig:
    return PipelineConfig(landing_path=str(tmp / "landing"), base_path=str(tmp / "lake"),
                          table_format=TABLE_FORMAT, **kw)


@pytest.fixture(scope="session")
def pipeline_run(spark, tmp_path_factory):
    """Generate data once and run the whole pipeline; most tests read its output."""
    tmp = tmp_path_factory.mktemp("e2e")
    manifest = generate(tmp / "landing", GenConfig(**SMALL))
    cfg = make_cfg(tmp, export_csv_path=str(tmp / "exports"))
    summary = run(cfg, spark=spark)
    return {"cfg": cfg, "storage": Storage(spark, cfg), "summary": summary, "manifest": manifest,
            "manifest_file": json.loads((tmp / "landing" / "_meta" / "generation_manifest.json").read_text())}
