"""Spark session creation and a thin storage layer over path- or catalog-based tables.

Every layer reads and writes through ``Storage`` so the same pipeline code runs:

* locally on open-source Spark (path mode, Parquet or Delta), and
* on Databricks with Unity Catalog managed Delta tables (catalog mode),
  where tables are named ``<catalog>.<layer>.<table>``.
"""

from __future__ import annotations

import logging
import os
import re

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.utils import AnalysisException

from .config import PipelineConfig

log = logging.getLogger(__name__)
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def get_spark(table_format: str = "parquet", app_name: str = "fab-lakehouse",
              azure: bool = False) -> SparkSession:
    """Reuse the active session (Databricks) or build a local one.

    ``azure=True`` adds the hadoop-azure (ABFS) connector so tables can live in ADLS Gen2.
    """
    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    builder = (
        SparkSession.builder.master(os.environ.get("SPARK_MASTER", "local[2]"))
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
    )
    extra = []
    if azure:
        from .azure import HADOOP_AZURE

        extra.append(HADOOP_AZURE)
    if table_format == "delta":
        from delta import configure_spark_with_delta_pip

        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        builder = configure_spark_with_delta_pip(builder, extra_packages=extra)
    elif extra:
        builder = builder.config("spark.jars.packages", ",".join(extra))
    return builder.getOrCreate()


def maybe_cache(df: DataFrame, enabled: bool) -> DataFrame:
    if not enabled:
        return df
    try:
        return df.cache()
    except Exception as exc:  # serverless / Spark Connect may reject persist
        log.info("cache unavailable, continuing uncached: %s", exc)
        return df


class Storage:
    def __init__(self, spark: SparkSession, cfg: PipelineConfig):
        self.spark = spark
        self.cfg = cfg
        self._schemas_ready: set[str] = set()
        if cfg.storage_mode == "path":
            from .azure import configure_spark, is_azure

            if is_azure(cfg.base_path) or is_azure(cfg.landing_path):
                configure_spark(spark, cfg.base_path, cfg.landing_path)

    # ---- naming ----
    def ident(self, layer: str, table: str) -> str:
        for part in (layer, table):
            if not _IDENT.match(part):
                raise ValueError(f"invalid identifier: {part!r}")
        if self.cfg.storage_mode == "catalog":
            return f"{self.cfg.catalog}.{layer}.{table}"
        return f"{self.cfg.base_path.rstrip('/')}/{layer}/{table}"

    def _ensure_schema(self, layer: str) -> None:
        if self.cfg.storage_mode == "catalog" and layer not in self._schemas_ready:
            self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.cfg.catalog}.{layer}")
            self._schemas_ready.add(layer)

    # ---- io ----
    def exists(self, layer: str, table: str) -> bool:
        name = self.ident(layer, table)
        if self.cfg.storage_mode == "catalog":
            return self.spark.catalog.tableExists(name)
        try:
            _ = self.spark.read.format(self.cfg.table_format).load(name).schema
            return True
        except AnalysisException:
            return False

    def read(self, layer: str, table: str) -> DataFrame:
        name = self.ident(layer, table)
        if self.cfg.storage_mode == "catalog":
            return self.spark.table(name)
        return self.spark.read.format(self.cfg.table_format).load(name)

    def write(self, df: DataFrame, layer: str, table: str, mode: str = "overwrite",
              partition_by: list[str] | None = None) -> None:
        name = self.ident(layer, table)
        self._ensure_schema(layer)
        w = df.write.format(self.cfg.table_format).mode(mode)
        if self.cfg.table_format == "delta":
            w = w.option("overwriteSchema" if mode == "overwrite" else "mergeSchema", "true")
        if partition_by:
            w = w.partitionBy(*partition_by)
        if self.cfg.storage_mode == "catalog":
            w.saveAsTable(name)
        else:
            w.save(name)
        log.info("wrote %s (%s)", name, mode)

    def sql_name(self, layer: str, table: str) -> str:
        """A name usable in SQL text. In path mode the table is exposed as a temp view."""
        if self.cfg.storage_mode == "catalog":
            return self.ident(layer, table)
        view = f"{layer}_{table}"
        self.read(layer, table).createOrReplaceTempView(view)
        return view
