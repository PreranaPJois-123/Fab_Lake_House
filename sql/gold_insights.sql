-- Analyst queries over the Gold and Ops tables.
-- {layer}.table placeholders are resolved by fablake.pipeline.render_sql:
--   on Databricks -> <catalog>.<layer>.<table>, locally -> temp views.
-- Each query starts with a "-- name:" header so it can be run (and tested) one at a time.

-- name: worst_tool_days_vs_peers
-- Top 10 tool-days by yield loss against peer tools of the same type.
SELECT * FROM (
  SELECT process_date, tool_type, tool_id, wafers,
         ROUND(avg_yield * 100, 2)      AS yield_pct,
         ROUND(peer_avg_yield * 100, 2) AS peer_yield_pct,
         yield_delta_pp,
         RANK() OVER (ORDER BY yield_delta_pp ASC) AS loss_rank
  FROM {gold}.tool_daily_yield
  WHERE peer_avg_yield IS NOT NULL
) ranked
WHERE loss_rank <= 10
ORDER BY loss_rank;

-- name: product_yield_rolling_3d
-- Die-weighted daily yield per product with a 3-day rolling average and day-over-day change.
SELECT lot_start_date, product_id, lots, wafers,
       ROUND(yield * 100, 2) AS yield_pct,
       ROUND(100 * SUM(good_die) OVER w3 / SUM(total_die) OVER w3, 2) AS rolling_3d_yield_pct,
       ROUND(100 * (yield - LAG(yield) OVER (PARTITION BY product_id ORDER BY lot_start_date)), 2)
         AS dod_change_pp
FROM {gold}.product_daily_yield
WINDOW w3 AS (PARTITION BY product_id ORDER BY lot_start_date ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
ORDER BY product_id, lot_start_date;

-- name: consecutive_ooc_days
-- Sensors that were out of control on two or more consecutive days (a sustained shift, not a blip).
WITH flagged AS (
  SELECT tool_id, parameter, process_date, shift_sigma, out_of_control,
         LAG(out_of_control) OVER (PARTITION BY tool_id, parameter ORDER BY process_date) AS prev_ooc
  FROM {gold}.sensor_spc
)
SELECT tool_id, parameter, process_date, shift_sigma
FROM flagged
WHERE out_of_control AND prev_ooc
ORDER BY tool_id, parameter, process_date;

-- name: dq_latest_run
-- Pass rate of every data-quality rule in the most recent run.
SELECT entity, rule, severity, rows_checked, rows_failed, ROUND(pass_rate * 100, 3) AS pass_rate_pct
FROM {ops}.dq_results
WHERE run_id = (SELECT MAX_BY(run_id, evaluated_at) FROM {ops}.dq_results)
ORDER BY rows_failed DESC, entity, rule;

-- name: quarantine_by_reason
-- How many process events were rejected for each reason.
SELECT reason, COUNT(*) AS rows
FROM {quarantine}.process_events
LATERAL VIEW EXPLODE(dq_failed_rules) r AS reason
GROUP BY reason
ORDER BY rows DESC;

-- name: cycle_time_percentiles
-- Lot cycle-time distribution per product, and how many lots are in the slowest 5%.
SELECT product_id, COUNT(*) AS lots,
       ROUND(PERCENTILE_APPROX(cycle_time_h, 0.5), 2)  AS p50_h,
       ROUND(PERCENTILE_APPROX(cycle_time_h, 0.9), 2)  AS p90_h,
       ROUND(MAX(cycle_time_h), 2)                      AS max_h,
       SUM(CASE WHEN is_slow_lot THEN 1 ELSE 0 END)     AS slow_lots
FROM {gold}.lot_summary
GROUP BY product_id
ORDER BY product_id;

-- name: tool_health_actions
-- The tool-health board: what needs attention, worst first.
SELECT tool_id, tool_type, health_status, wafers, yield_delta_pp, yield_delta_pp_adjusted,
       share_wafers_via_alarmed_tools, recommendation
FROM {gold}.tool_health
ORDER BY CASE health_status WHEN 'ALERT' THEN 0 WHEN 'WATCH' THEN 1 WHEN 'OK' THEN 2 ELSE 3 END,
         yield_delta_pp ASC NULLS LAST;
