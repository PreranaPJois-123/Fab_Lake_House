"""Company workspaces: upload checks, isolation, and the generic Bronze -> Silver -> Gold profiling run."""

import io
import json

import pytest

from fablake.config import PipelineConfig
from fablake.profiling import STAGES, ProcessingError, process_dataset, standardize
from fablake.storage import Storage
from fablake.workspace import Workspace, WorkspaceError, inspect_csv

CSV = (
    "Order ID,Order Date,Region,Unit Price ($),Qty,Empty Col\n"
    '1,2024-01-05,North,"1,200.50",3,\n'
    "2,2024-01-06,South,99,NA,\n"
    "3,01/20/2024,North,abc,5,\n"
    "2,2024-01-06,South,99,NA,\n"          # exact duplicate of row 2
    ",,,,,\n"                               # empty row -> quarantine
    + "".join(f"{i},2024-02-{i % 28 + 1:02d},{['North', 'South', 'East'][i % 3]},{10 + i * 1.5},{i % 7},\n"
              for i in range(4, 40))
).encode()


@pytest.fixture
def ws(tmp_path):
    w = Workspace(tmp_path / "companies")
    w.add_company("Acme Corp")
    w.add_company("Globex Ltd")
    return w


def _gold(ws, company, ds, part, spark):
    st = Storage(spark, PipelineConfig(base_path=str(ws.lakehouse_path(company))))
    return st.read("gold", f"{ds}__{part}")


def test_company_registry(ws):
    assert [c.name for c in ws.companies()] == ["Acme Corp", "Globex Ltd"]
    with pytest.raises(WorkspaceError, match="already exists"):
        ws.add_company("acme corp")
    with pytest.raises(WorkspaceError):
        ws.add_company("   ")
    with pytest.raises(WorkspaceError):
        ws.dataset("../etc", "ds_000000000000")  # path traversal is rejected


@pytest.mark.parametrize("name,data,msg", [
    ("a.txt", b"x", "Unsupported"), ("e.csv", b"", "empty"), ("h.csv", b"a,b\n", "no data rows"),
    ("p.parquet", b"not parquet", "not a valid Parquet"), ("x.xlsx", b"nope", "not a valid .xlsx"),
])
def test_invalid_uploads_rejected(ws, name, data, msg):
    with pytest.raises(WorkspaceError, match=msg):
        ws.add_upload("acme-corp", name, data)
    assert ws.datasets("acme-corp") == []


def test_csv_inspection_and_duplicate_upload(ws):
    info = inspect_csv(b"a;b;c\n1;2;3\n4;5\n")
    assert (info.delimiter, info.rows, info.columns, info.ragged_rows) == (";", 2, 3, 1)
    first = ws.add_upload("acme-corp", "orders.csv", CSV)
    assert len(first.added) == 1 and first.added[0].columns == 6
    again = ws.add_upload("acme-corp", "orders_copy.csv", CSV)
    assert again.added == [] and "already uploaded" in again.skipped[0][1]
    # the same file is a separate dataset for another company
    assert len(ws.add_upload("globex-ltd", "orders.csv", CSV).added) == 1


def test_standardize_names():
    names = ["Unit Price ($)", "Order ID", "order id", "2024 Sales", "", "dq_warnings", "camelCase"]
    assert standardize(names) == ["unit_price", "order_id", "order_id_2", "c_2024_sales", "column_5",
                                  "dq_warnings_src", "camel_case"]


def test_csv_bronze_silver_gold(ws, spark):
    meta = ws.add_upload("acme-corp", "orders.csv", CSV).added[0]
    events = []
    s = process_dataset(spark, ws, "acme-corp", meta.dataset_id, progress=events.append)

    # progress: every stage reported, in order, ending in "done" at 100%
    started = [e["index"] for e in events if e["status"] == "running"]
    assert sorted(set(started)) == list(range(len(STAGES))) and started == sorted(started)
    assert events[-1]["status"] == "done" and events[-1]["fraction"] == 1.0

    # reconciliation: 41 rows = 39 silver + 1 quarantined (empty) + 1 duplicate
    counts = (s["bronze_rows"], s["silver_rows"], s["quarantined_rows"], s["duplicates_removed"])
    assert counts == (41, 39, 1, 1)
    assert s["empty_columns"] == ["empty_col"] and s["columns_out"] == 5
    assert s["renamed_columns"]["unit_price"] == "Unit Price ($)"
    assert 0 < s["quality_score"] <= 1

    def gold(part):
        return _gold(ws, "acme-corp", meta.dataset_id, part, spark)

    prof = {r["column"]: r.asDict() for r in gold("profile").collect()}
    assert prof["order_id"]["kind"] == "identifier"
    # 01/20/2024 is parsed as well as the ISO dates
    assert prof["order_date"]["kind"] == "datetime" and prof["order_date"]["nulls"] == 0
    assert prof["region"]["kind"] == "categorical" and prof["region"]["distinct"] == 3
    up = prof["unit_price"]
    assert up["kind"] == "decimal" and up["type_mismatch"] == 1 and up["max"] == 1200.5  # "1,200.50" cleaned
    assert prof["qty"]["nulls"] == 1  # "NA" is a null token, not imputed

    cats = gold("categories").where("column = 'region'").collect()
    assert sum(r["count"] for r in cats) == 39
    hist = gold("histogram").where("column = 'unit_price'").collect()
    assert sum(r["count"] for r in hist) == up["non_null"]
    corr = gold("correlation").collect()
    assert all(-1 <= r["r"] <= 1 for r in corr if r["r"] is not None)
    trend = gold("trend").where("metric = '_rows'").collect()
    assert sum(r["value"] for r in trend) == 39

    # ops tables, metadata, cache on rerun
    st = Storage(spark, PipelineConfig(base_path=str(ws.lakehouse_path("acme-corp"))))
    assert st.read("ops", "processing_runs").first()["status"] == "SUCCEEDED"
    assert st.read("ops", "reconciliation").first()["reconciled"] is True
    assert ws.dataset("acme-corp", meta.dataset_id).status == "processed"
    assert process_dataset(spark, ws, "acme-corp", meta.dataset_id)["cached"] is True
    assert json.loads(gold("summary").first()["summary_json"])["findings"]


def test_parquet_and_xlsx(ws, spark):
    pd = pytest.importorskip("pandas")
    pytest.importorskip("pyarrow")
    pytest.importorskip("openpyxl")
    buf = io.BytesIO()
    pd.DataFrame({"ts": pd.date_range("2024-01-01", periods=48, freq="h"), "v": range(48),
                  "g": ["a", "b"] * 24}).to_parquet(buf)
    m = ws.add_upload("globex-ltd", "s.parquet", buf.getvalue()).added[0]
    s = process_dataset(spark, ws, "globex-ltd", m.dataset_id)
    assert s["silver_rows"] == 48 and s["kind_counts"]["datetime"] == 1

    xb = io.BytesIO()
    with pd.ExcelWriter(xb) as w:
        staff = pd.DataFrame({"Dept": ["Ops", "HR", "Ops"], "Salary": [1, 2, 3]})
        staff.to_excel(w, sheet_name="Staff", index=False)
        pd.DataFrame({"k": [1, 2]}).to_excel(w, sheet_name="Other", index=False)
        pd.DataFrame().to_excel(w, sheet_name="Blank", index=False)
    added = ws.add_upload("globex-ltd", "hr.xlsx", xb.getvalue()).added
    assert sorted(a.sheet for a in added) == ["Other", "Staff"]  # one dataset per non-empty sheet
    staff = next(a for a in added if a.sheet == "Staff")
    assert process_dataset(spark, ws, "globex-ltd", staff.dataset_id)["silver_rows"] == 3


def test_company_isolation_and_remove(ws, spark):
    a = ws.add_upload("acme-corp", "orders.csv", CSV).added[0]
    g = ws.add_upload("globex-ltd", "orders.csv", CSV).added[0]
    process_dataset(spark, ws, "acme-corp", a.dataset_id)
    assert not (ws.lakehouse_path("globex-ltd") / "gold").exists()  # nothing leaked into Globex
    assert [m.dataset_id for m in ws.datasets("globex-ltd")] == [g.dataset_id]

    ws.remove_dataset("acme-corp", a.dataset_id)
    assert ws.datasets("acme-corp") == []
    lake = ws.lakehouse_path("acme-corp")
    assert not any(p.name.startswith(a.dataset_id) for p in (lake / "gold").iterdir())
    assert not (lake / "silver" / a.dataset_id).exists()
    assert (lake / "ops" / "processing_runs").exists()  # history is kept
    assert ws.datasets("globex-ltd")[0].dataset_id == g.dataset_id  # other company untouched


def test_failure_is_recorded(ws, spark):
    m = ws.add_upload("acme-corp", "orders.csv", CSV).added[0]
    ws.source_path(m).write_bytes(b"")  # the stored file disappears / is emptied after upload
    events = []
    with pytest.raises((ProcessingError, WorkspaceError)):
        process_dataset(spark, ws, "acme-corp", m.dataset_id, progress=events.append)
    meta = ws.dataset("acme-corp", m.dataset_id)
    assert meta.status == "failed" and meta.error
    assert events[-1]["status"] == "failed"
    st = Storage(spark, PipelineConfig(base_path=str(ws.lakehouse_path("acme-corp"))))
    assert st.read("ops", "processing_runs").first()["status"] == "FAILED"
