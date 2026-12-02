"""Pipeline configuration, loaded from YAML with optional environment overrides."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, fields
from pathlib import Path

import yaml


@dataclass
class PipelineConfig:
    landing_path: str = "data/landing"
    base_path: str = "data/lakehouse"     # used when storage_mode == "path"
    storage_mode: str = "path"            # "path" (files) or "catalog" (Unity Catalog tables)
    catalog: str = "spark_catalog"        # used when storage_mode == "catalog"
    table_format: str = "parquet"         # "delta" on Databricks / CI, "parquet" for offline runs
    use_cache: bool = True                # serverless compute does not support df.cache()

    # Statistical process control
    spc_baseline_days: int = 3
    spc_sigma: float = 3.0
    spc_ooc_rate: float = 0.05
    spc_min_ooc_count: int = 3

    # Tool health
    health_window_days: int = 2
    yield_alert_pp: float = -2.0

    export_csv_path: str | None = None

    def __post_init__(self) -> None:
        if self.storage_mode not in {"path", "catalog"}:
            raise ValueError(f"storage_mode must be 'path' or 'catalog', got {self.storage_mode!r}")
        if self.table_format not in {"delta", "parquet"}:
            raise ValueError(f"table_format must be 'delta' or 'parquet', got {self.table_format!r}")
        if self.spc_baseline_days < 1:
            raise ValueError("spc_baseline_days must be >= 1")

    @classmethod
    def load(cls, path: str | Path | None = None, **overrides) -> PipelineConfig:
        data: dict = {}
        if path:
            data = yaml.safe_load(Path(path).read_text()) or {}
            # ${VAR} placeholders (e.g. the storage account in conf/azure.yml) come from the environment
            data = {k: os.path.expandvars(v) if isinstance(v, str) else v for k, v in data.items()}
            missing = sorted({m for v in data.values() if isinstance(v, str)
                              for m in re.findall(r"\$\{(\w+)\}", v)})
            if missing:
                raise ValueError(f"Config {path} needs environment variable(s): {', '.join(missing)}")
        if os.environ.get("FABLAKE_FORMAT"):
            data["table_format"] = os.environ["FABLAKE_FORMAT"]
        data.update({k: v for k, v in overrides.items() if v is not None})
        known = {f.name for f in fields(cls)}
        unknown = set(data) - known
        if unknown:
            raise ValueError(f"Unknown config keys: {sorted(unknown)}")
        return cls(**data)
