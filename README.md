# Fab Lakehouse: Semiconductor Yield & Tool-Health Pipeline

An end-to-end **medallion lakehouse (Bronze → Silver → Gold)** for semiconductor fab data, built
with **PySpark**, **Delta Lake** and **SQL**, deployable to **Databricks** as a Workflows job.

It takes messy raw fab feeds (MES lot records, per-wafer sensor readings from process tools, and
nested JSON wafer-sort results) and produces clean, reconciled tables and a **tool-health board**
that tells an engineer which tool to stop and why.

![ETCH-02 drift detected by SPC and its yield impact](docs/etch02_drift.png)

*In the sample week, chamber temperature on etch tool ETCH-02 starts drifting on day 4. The
pipeline's SPC layer flags it as out of control, links it to a 12.5 pp yield loss compared with the
other etch tools, and raises a single ALERT: "Hold tool and inspect: temperature_c out of
control (max shift 6.1 sigma); yield -10.86 pp vs peer tools" (the -10.86 pp is averaged over the
2-day health window).*

---

## Architecture

```mermaid
flowchart LR
    subgraph Landing["Landing (files / UC Volume)"]
        A1[tools_master.jsonl]
        A2[lots_*.csv]
        A3[process_events_*.csv]
        A4[wafer_tests_*.jsonl]
    end
    subgraph Bronze["Bronze · raw, append-only"]
        B[(tools · lots · process_events · wafer_tests<br/>+ _ingest_manifest)]
    end
    subgraph Silver["Silver · typed, validated, de-duplicated"]
        S[(tools · tool_chambers · lots<br/>process_events · wafer_tests · wafer_bins)]
        Q[(quarantine.*<br/>rows + failed rules)]
    end
    subgraph Gold["Gold · business tables"]
        G[(wafer_yield · product_daily_yield<br/>tool_daily_yield · sensor_spc<br/>lot_summary · tool_health)]
    end
    O[(ops.dq_results<br/>ops.reconciliation<br/>ops.pipeline_runs)]
    Landing -->|incremental ingest| Bronze
    Bronze -->|parse · cast · DQ rules · dedupe| Silver
    Bronze -.->|bad rows| Q
    Silver --> Gold
    Silver -.-> O
    Gold --> BI[SQL insights · CSV for Power BI]
```

| Layer | What happens | Key techniques |
|---|---|---|
| **Bronze** | Land files as-is; CSV columns kept as strings, JSON kept as the raw line; lineage columns `_source_file`, `_ingested_at`, `_batch_id` | Incremental, idempotent loads via an ingest manifest; schema-on-read |
| **Silver** | Parse JSON, cast types, apply data-quality rules, quarantine bad rows, de-duplicate re-sent records, explode nested arrays, check referential integrity | `from_json` with corrupt-record capture, `try_cast` / `try_to_timestamp` (safe under ANSI mode), window `row_number()` dedupe, broadcast joins |
| **Gold** | Wafer and product yield, tool-vs-peer yield (commonality analysis), statistical process control, lot cycle time, tool health | Window functions (`rank`, `percent_rank`, rolling averages, `lag`), `stack` unpivot, confounding-adjusted comparison |
| **Ops** | Per-rule DQ pass rates, row-count reconciliation, run log | Run fails if `bronze = silver + quarantined + duplicates` does not hold |

## Results from the sample run

One week, 210 lots, 5,250 wafers, 26,250 sensor events, with defects injected on purpose
(`python -m fablake.generate`, seed 42):

| Entity | Bronze rows | Silver rows | Quarantined | Duplicates removed | Reconciled |
|---|---:|---:|---:|---:|:---:|
| tools | 21 | 21 | 0 | 0 | ✅ |
| lots | 217 | 210 | 4 | 3 | ✅ |
| process_events | 26,262 | 26,220 | 30 | 12 | ✅ |
| wafer_tests | 5,254 | 5,241 | 9 | 4 | ✅ |

- **Every injected defect was caught, and no clean rows were rejected**: null and unknown tool IDs,
  negative pressure, out-of-range temperature, unparseable timestamps, orphan lot references,
  truncated JSON, good-die > total-die, invalid wafer counts, end-before-start lots.
- **Tool health**: 1 ALERT (ETCH-02), 19 OK, 1 NO_DATA (an idle tool). No false alarms.
- **Confounding caught**: before the adjustment, IMPLANT-02 looked 2.37 pp worse than its peers.
  46% of its wafers had passed through ETCH-02 first; excluding those, it was +0.29 pp. The
  pipeline now measures each in-control tool on wafers that never touched an alarmed tool, so
  blame lands on the real root cause.

## Data-quality framework

Rules are declarative SQL expressions (`src/fablake/quality.py`, rule sets in `silver.py`):

```python
Rule("pressure_in_range", "pressure_torr > 0 AND pressure_torr <= 800"),
Rule("tool_exists", "_ref_tool", description="tool_id found in silver.tools"),
Rule("gas_flow_typical", "gas_flow_sccm BETWEEN 1 AND 1000", severity="warn"),
```

- A rule that evaluates to NULL counts as a failure, so a missing value never slips through.
- `error` rules send the row to `quarantine.<entity>` along with every rule it broke; `warn` rules
  keep it and tag `dq_warnings`.
- Each run appends per-rule `rows_checked`, `rows_failed` and `pass_rate` to `ops.dq_results`.

## Statistical process control

For each tool and sensor, control limits are set from a baseline window (first 3 days,
mean ± 3σ). A day is **out of control** when its mean leaves the limits, or when more than 5% of
readings (and at least 3) fall outside them, which catches a shift before the mean crosses.
`sql/gold_insights.sql` also finds *sustained* shifts (out of control on consecutive days).

## Run it locally

Needs Python 3.10+ and Java 17+.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

python -m fablake.generate --out data/landing          # one week of synthetic fab data
python -m fablake.pipeline --conf conf/local.yml       # bronze → silver → gold (+ CSV exports)
pytest                                                 # 55 tests
```

Run with Delta Lake instead of Parquet (downloads the Delta jars from Maven on first use):

```bash
pip install -e ".[dev,delta]"
FABLAKE_FORMAT=delta pytest
```

Gold tables are also exported as CSV to `data/exports/` for Power BI or Excel.

## Deploy to Databricks

Works on Databricks Free Edition (serverless, Unity Catalog).

1. Clone this repo into the workspace as a Git folder.
2. Run `notebooks/00_setup_and_generate`. It creates the `landing, bronze, silver, quarantine,
   gold, ops` schemas and a volume, then writes sample data into it.
3. Run notebooks `01` to `04` in order, or deploy the job with the Databricks CLI:

```bash
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run fab_lakehouse_daily -t dev
```

The job (`databricks.yml`) chains `bronze_ingest → silver_transform → gold_build →
dq_and_insights`, with retries on ingest and a daily schedule (paused by default). The same Python
package runs in both places; on Databricks it writes Unity Catalog managed Delta tables named
`<catalog>.<layer>.<table>`.

## Store the lakehouse on Azure (ADLS Gen2)

All lakehouse tables can live in an Azure Data Lake Storage Gen2 container instead of `data/lakehouse/`.
Same pipeline, layers and logic; only `base_path` changes, and credentials come from environment variables.

```bash
export AZURE_STORAGE_ACCOUNT=<account> AZURE_STORAGE_CONTAINER=<container> AZURE_STORAGE_ACCOUNT_KEY='<key>'
python -m fablake.pipeline --conf conf/azure.yml
FABLAKE_CONF=conf/azure.yml streamlit run app/streamlit_app.py
```

Setup, the three authentication options and a live verification test: [docs/azure.md](docs/azure.md).

## Project layout

```
src/fablake/
  generate.py   synthetic fab data with known, injected defects and a drifting tool
  storage.py    Spark session + path/catalog storage over Delta or Parquet
  bronze.py     incremental raw ingest with lineage and an ingest manifest
  quality.py    declarative DQ rules, quarantine split, metrics
  silver.py     typing, validation, referential integrity, dedupe, reconciliation
  gold.py       yield, peer comparison, SPC, lot cycle time, tool health
  pipeline.py   orchestration, ops tables, CSV export, SQL runner, CLI
notebooks/      Databricks notebooks (00 setup … 04 DQ report)
sql/            analyst queries (window functions, LAG, percentiles)
tests/          unit + end-to-end + incremental/idempotency tests
databricks.yml  Databricks Asset Bundle (Workflows job)
.github/        CI: lint + tests on Parquet and on Delta
```

## Design decisions

- **Silver is rebuilt from Bronze on every run.** It is deterministic and idempotent, and at this
  volume cheaper to reason about than incremental merges. Bronze stays incremental.
  Next step at larger scale: `MERGE` into Silver driven by Delta Change Data Feed.
- **Bronze never coerces types**, so a bad upstream value is preserved and quarantined in Silver
  with a reason, instead of becoming a silent NULL at ingest.
- **The generator records exactly which defects it injected**, so the tests can assert the DQ
  layer catches all of them and nothing else, rather than just "some rows were rejected".

## Limitations

- The data is synthetic (no real fab data is public at this granularity). The generator mimics
  real structures: lots of 25 wafers, a 5-step route, tool-to-tool offsets, die bins.
- SPC uses a fixed baseline window; a production system would refresh limits after maintenance.
- Yield attribution is single-factor peer comparison with a confounding adjustment, not a full
  multivariate model.

**Author:** Prerana P Jois
