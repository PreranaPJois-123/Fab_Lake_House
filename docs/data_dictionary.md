# Data dictionary

All Silver and Gold tables carry lineage where applicable: `_source_file`, `_ingested_at`, `_batch_id`.

## Silver

### silver.tools — tool master (key: `tool_id`)
| Column | Type | Notes |
|---|---|---|
| tool_id | string | e.g. `ETCH-02` |
| tool_type | string | LITHO, ETCH, CVD, CMP, IMPLANT |
| fab_area | string | bay |
| vendor | string | |
| install_date | date | |
| status | string | ACTIVE / IDLE |
| chambers | array&lt;struct&gt; | exploded into `silver.tool_chambers` |

### silver.lots — MES lots (key: `lot_id`)
| Column | Type | Notes |
|---|---|---|
| lot_id | string | |
| product_id | string | |
| wafer_count | int | 1–25 |
| priority | string | NORMAL / HOT |
| start_ts, end_ts | timestamp | `end_ts >= start_ts` |

### silver.process_events — one row per wafer per process step (key: `event_id`, partitioned by `event_date`)
| Column | Type | Notes |
|---|---|---|
| event_id | string | |
| lot_id, wafer_id | string | `lot_id` must exist in `silver.lots` |
| step_seq, step_name | int, string | route position and step |
| tool_id, chamber_id | string | `tool_id` must exist in `silver.tools` |
| event_ts / event_date | timestamp / date | |
| temperature_c, pressure_torr, rf_power_w, gas_flow_sccm | double | sensor summaries |
| dq_warnings | array&lt;string&gt; | warn-level rules the row broke |

### silver.wafer_tests — end-of-line wafer sort (key: `wafer_id`)
| Column | Type | Notes |
|---|---|---|
| wafer_id, lot_id, tester_id | string | |
| test_ts | timestamp | |
| total_die, good_die | int | `0 <= good_die <= total_die` |
| bins | array&lt;struct&gt; | exploded into `silver.wafer_bins` |

### quarantine.&lt;entity&gt;
Same columns as the typed Silver input, plus `dq_failed_rules` (array of rule names), `_run_id`
and `_quarantined_at`.

## Gold

| Table | Grain | Main columns |
|---|---|---|
| wafer_yield | wafer | product_id, test_date, total_die, good_die, yield |
| product_daily_yield | product × lot-start day | lots, wafers, good_die, total_die, yield |
| tool_daily_yield | tool × process day | wafers, avg_yield, peer_avg_yield, yield_delta_pp, rank_worst_in_type |
| sensor_spc | tool × sensor × day | baseline_mean, baseline_std, ucl, lcl, daily_mean, n, ooc_count, ooc_rate, shift_sigma, rolling_3d_mean, is_baseline, out_of_control |
| lot_summary | lot | cycle_time_h, wafers_tested, lot_yield, cycle_time_pct_rank, is_slow_lot |
| tool_health | tool | wafers, yield_delta_pp, yield_delta_pp_adjusted, share_wafers_via_alarmed_tools, ooc_parameters, max_abs_shift_sigma, health_status, recommendation, window_start, window_end |

`peer_avg_yield` excludes the tool itself. `yield_delta_pp_adjusted` excludes wafers that also
passed through a tool with an SPC alarm in the window.

`health_status`:
- **ALERT**: a sensor is out of control *and* yield is ≥ 2 pp below peers
- **WATCH**: only one of those two is true
- **OK**: neither is true
- **NO_DATA**: the tool processed no wafers in the window

## Ops

| Table | Contents |
|---|---|
| ops.dq_results | run_id, entity, rule, severity, rows_checked, rows_failed, pass_rate |
| ops.reconciliation | run_id, entity, bronze/silver/quarantined/duplicate counts, reconciled |
| ops.pipeline_runs | run_id, layers, status, start/end time, JSON summary |
| bronze._ingest_manifest | source, file_name, rows, batch_id |
