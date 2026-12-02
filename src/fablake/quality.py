"""A small declarative data-quality framework.

Rules are SQL boolean expressions that must evaluate to TRUE for a good row.
A NULL result counts as a failure, so a rule like ``pressure_torr > 0`` also
rejects a missing pressure.

* ``error`` rules send the row to quarantine with the list of rules it broke.
* ``warn`` rules keep the row but tag it in ``dq_warnings``.

Every evaluation also produces per-rule metrics (rows checked, rows failed,
pass rate), which the pipeline stores in ``ops.dq_results``.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .storage import maybe_cache

_NAME = re.compile(r"^[a-z][a-z0-9_]*$")


@dataclass(frozen=True)
class Rule:
    name: str
    expr: str
    severity: str = "error"
    description: str = ""

    def __post_init__(self) -> None:
        if not _NAME.match(self.name):
            raise ValueError(f"rule name must be snake_case: {self.name!r}")
        if self.severity not in {"error", "warn"}:
            raise ValueError(f"severity must be 'error' or 'warn': {self.severity!r}")


@dataclass
class RuleMetric:
    rule: str
    severity: str
    rows_checked: int
    rows_failed: int

    @property
    def pass_rate(self) -> float:
        return 1.0 if self.rows_checked == 0 else 1 - self.rows_failed / self.rows_checked


@dataclass
class DQResult:
    valid: DataFrame
    quarantine: DataFrame
    metrics: list[RuleMetric]
    rows_checked: int
    flagged: DataFrame  # kept so callers can unpersist it

    def failed(self, rule: str) -> int:
        return next(m.rows_failed for m in self.metrics if m.rule == rule)


def _failures(rules: list[Rule], severity: str):
    cols = [F.when(~F.col(f"__dq_{r.name}"), F.lit(r.name)) for r in rules if r.severity == severity]
    if not cols:
        return F.array().cast("array<string>")
    return F.array_compact(F.array(*cols))


def apply_rules(df: DataFrame, rules: list[Rule], cache: bool = True) -> DQResult:
    names = [r.name for r in rules]
    if len(names) != len(set(names)):
        raise ValueError("duplicate rule names")
    flagged = df
    for r in rules:
        flagged = flagged.withColumn(f"__dq_{r.name}", F.coalesce(F.expr(r.expr), F.lit(False)))
    flagged = flagged.withColumn("dq_failed_rules", _failures(rules, "error")).withColumn(
        "dq_warnings", _failures(rules, "warn"))
    flagged = maybe_cache(flagged, cache)

    aggs = [F.count(F.lit(1)).alias("__total")] + [
        F.sum(F.when(~F.col(f"__dq_{r.name}"), 1).otherwise(0)).alias(r.name) for r in rules
    ]
    row = flagged.agg(*aggs).first()
    total = int(row["__total"])
    metrics = [RuleMetric(r.name, r.severity, total, int(row[r.name] or 0)) for r in rules]

    helpers = [f"__dq_{r.name}" for r in rules]
    valid = flagged.filter(F.size("dq_failed_rules") == 0).drop(*helpers, "dq_failed_rules")
    quarantine = flagged.filter(F.size("dq_failed_rules") > 0).drop(*helpers, "dq_warnings")
    return DQResult(valid, quarantine, metrics, total, flagged)


def with_ref_flag(df: DataFrame, ref: DataFrame, key: str, flag: str) -> DataFrame:
    """Add boolean column ``flag``: True when ``df.key`` exists in ``ref.key``."""
    keys = ref.select(F.col(key).alias("__ref_key")).dropna().distinct().withColumn(flag, F.lit(True))
    return (
        df.join(F.broadcast(keys), df[key] == keys["__ref_key"], "left")
        .drop("__ref_key")
        .withColumn(flag, F.coalesce(F.col(flag), F.lit(False)))
    )
