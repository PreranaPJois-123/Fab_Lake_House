"""Bronze layer: land raw files as-is, append-only, with lineage columns.

* CSV sources are read with every column as STRING (no type coercion yet), so
  nothing is lost or silently converted at ingest.
* JSON sources are stored as the raw line in ``raw``. Parsing happens in
  Silver, where a malformed record can be quarantined instead of failing the job.
* Every row carries ``_source_file``, ``_ingested_at`` and ``_batch_id``.
* ``bronze._ingest_manifest`` records which files have been loaded, so re-running
  ingest is idempotent and only new files are picked up (incremental loads).
"""

from __future__ import annotations

import glob
import logging
import os
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from .storage import Storage, maybe_cache

log = logging.getLogger(__name__)
MANIFEST = "_ingest_manifest"


@dataclass(frozen=True)
class Source:
    name: str
    pattern: str
    kind: str  # "csv" or "jsonl"


SOURCES = [
    Source("tools", "tools_*.jsonl", "jsonl"),
    Source("lots", "lots_*.csv", "csv"),
    Source("process_events", "process_events_*.csv", "csv"),
    Source("wafer_tests", "wafer_tests_*.jsonl", "jsonl"),
]

_MANIFEST_SCHEMA = T.StructType([
    T.StructField("source", T.StringType()),
    T.StructField("file_name", T.StringType()),
    T.StructField("rows", T.LongType()),
    T.StructField("batch_id", T.StringType()),
])


def _already_loaded(storage: Storage, source: str) -> set[str]:
    if not storage.exists("bronze", MANIFEST):
        return set()
    rows = storage.read("bronze", MANIFEST).filter(F.col("source") == source).select("file_name").collect()
    return {r["file_name"] for r in rows}


def _read(storage: Storage, src: Source, files: list[str]) -> DataFrame:
    reader = storage.spark.read
    if src.kind == "csv":
        df = reader.option("header", True).option("inferSchema", False).csv(files)
    else:
        df = reader.text(files).withColumnRenamed("value", "raw").filter(F.trim("raw") != "")
    return df.withColumn("_source_file", F.element_at(F.split(F.col("_metadata.file_path"), "/"), -1))


def ingest_source(storage: Storage, landing_path: str, src: Source, batch_id: str) -> dict:
    files = sorted(glob.glob(os.path.join(landing_path, src.pattern)))
    done = _already_loaded(storage, src.name)
    new = [f for f in files if os.path.basename(f) not in done]
    stats = {"source": src.name, "files_found": len(files), "files_new": len(new), "rows": 0}
    if not new:
        log.info("bronze.%s: no new files", src.name)
        return stats

    df = (
        _read(storage, src, new)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_batch_id", F.lit(batch_id))
    )
    df = maybe_cache(df, storage.cfg.use_cache)
    per_file = {r["_source_file"]: int(r["count"]) for r in df.groupBy("_source_file").count().collect()}
    storage.write(df, "bronze", src.name, mode="append")
    if storage.cfg.use_cache:
        df.unpersist()

    entries = [(src.name, os.path.basename(f), per_file.get(os.path.basename(f), 0), batch_id) for f in new]
    storage.write(storage.spark.createDataFrame(entries, _MANIFEST_SCHEMA), "bronze", MANIFEST, mode="append")
    stats["rows"] = sum(per_file.values())
    log.info("bronze.%s: %d new files, %d rows", src.name, len(new), stats["rows"])
    return stats


def run_bronze(storage: Storage, landing_path: str, batch_id: str) -> list[dict]:
    if not os.path.isdir(landing_path):
        raise FileNotFoundError(f"landing path not found: {landing_path}")
    return [ingest_source(storage, landing_path, s, batch_id) for s in SOURCES]
