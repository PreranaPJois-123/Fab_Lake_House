import pytest

from fablake.quality import Rule, apply_rules, with_ref_flag

RULES = [
    Rule("id_not_null", "id IS NOT NULL"),
    Rule("value_positive", "value > 0"),
    Rule("value_small", "value < 100", severity="warn"),
]


@pytest.fixture
def df(spark):
    return spark.createDataFrame(
        [(1, 5.0), (2, -1.0), (None, 3.0), (4, None), (5, 500.0)], "id int, value double")


def test_valid_and_quarantine_split(df):
    res = apply_rules(df, RULES, cache=False)
    assert sorted(r.id for r in res.valid.collect()) == [1, 5]
    q = {(r.id, tuple(r.dq_failed_rules)) for r in res.quarantine.collect()}
    assert q == {(2, ("value_positive",)), (None, ("id_not_null",)), (4, ("value_positive",))}


def test_null_result_counts_as_failure(df):
    res = apply_rules(df, RULES, cache=False)
    assert res.failed("value_positive") == 2  # -1.0 and NULL


def test_warn_rule_keeps_row_but_tags_it(df):
    res = apply_rules(df, RULES, cache=False)
    tagged = {r.id: list(r.dq_warnings) for r in res.valid.collect()}
    assert tagged == {1: [], 5: ["value_small"]}
    assert res.failed("value_small") == 2  # 500.0 (kept) and NULL (quarantined anyway)


def test_metrics_and_pass_rate(df):
    res = apply_rules(df, RULES, cache=False)
    assert res.rows_checked == 5
    m = {x.rule: x for x in res.metrics}
    assert m["id_not_null"].rows_failed == 1
    assert m["id_not_null"].pass_rate == pytest.approx(0.8)


def test_valid_output_drops_helper_columns(df):
    res = apply_rules(df, RULES, cache=False)
    assert res.valid.columns == ["id", "value", "dq_warnings"]
    assert res.quarantine.columns == ["id", "value", "dq_failed_rules"]


def test_rule_validation():
    with pytest.raises(ValueError):
        Rule("Bad Name", "x > 0")
    with pytest.raises(ValueError):
        Rule("ok_name", "x > 0", severity="fatal")


def test_duplicate_rule_names_rejected(df):
    with pytest.raises(ValueError):
        apply_rules(df, [Rule("a", "id > 0"), Rule("a", "id > 1")], cache=False)


def test_ref_flag(spark):
    facts = spark.createDataFrame([(1, "T1"), (2, "T9"), (3, None)], "id int, tool string")
    dims = spark.createDataFrame([("T1",), ("T2",), ("T1",)], "tool string")
    out = {r.id: r.has_tool for r in with_ref_flag(facts, dims, "tool", "has_tool").collect()}
    assert out == {1: True, 2: False, 3: False}
