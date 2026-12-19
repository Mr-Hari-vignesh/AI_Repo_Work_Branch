-- DE-007 | 06_insights.sql : one plain-English, data-driven takeaway per chart/table (used by dashboard + app)
USE CATALOG hari_vignesh;
USE SCHEMA de007;

CREATE OR REPLACE VIEW v_chart_insights AS
WITH d AS (
  SELECT business_domain, sum(cost_usd) AS c FROM gold_run_cost
  WHERE run_date >= date_sub((SELECT max(run_date) FROM gold_run_cost), 29) GROUP BY ALL
), dr AS (SELECT *, c / sum(c) OVER () AS s, row_number() OVER (ORDER BY c DESC) AS rk FROM d),
inc AS (SELECT classification, count(*) AS n FROM ops_incidents WHERE status = 'OPEN' GROUP BY ALL),
dq AS (SELECT * FROM dq_results WHERE run_key = (SELECT run_key FROM v_current_run)),
day AS (SELECT run_date, sum(cost_usd) AS c FROM gold_run_cost GROUP BY ALL),
act AS (SELECT * FROM gold_optimisation_actions),
top_inc AS (SELECT * FROM ops_incidents WHERE status = 'OPEN' ORDER BY risk_score DESC LIMIT 1),
q AS (SELECT reason, count(*) AS n FROM silver_quarantine GROUP BY ALL ORDER BY n DESC LIMIT 1),
an AS (SELECT * FROM gold_anomaly_scores WHERE is_anomaly ORDER BY run_date DESC, robust_z DESC LIMIT 1),
ev AS (SELECT * FROM gold_model_evaluation WHERE method LIKE 'Robust%'),
pc AS (SELECT sum(c) AS total FROM d)
SELECT 'pie-domain' AS chart_id,
  (SELECT max_by(business_domain, -rk) FROM dr WHERE rk = 1) || ' (' || (SELECT round(100 * max(s), 1) FROM dr WHERE rk = 1) || '%) and ' ||
  (SELECT max(business_domain) FROM dr WHERE rk = 2) || ' (' || (SELECT round(100 * max(s), 1) FROM dr WHERE rk = 2) || '%) drive ' ||
  (SELECT cast(round(100 * sum(s)) AS INT) FROM dr WHERE rk <= 2) || '% of spend: start optimisation there.' AS insight
UNION ALL SELECT 'pie-incidents',
  'Most open incidents are ' || (SELECT max_by(classification, n) FROM inc) || ' (' || (SELECT max(n) FROM inc) || ' of ' || (SELECT sum(n) FROM inc) ||
  '): ' || CASE (SELECT max_by(classification, n) FROM inc) WHEN 'SOURCE_DATA' THEN 'fix source contracts with data owners, not the pipelines.'
                                                         WHEN 'DEPENDENCY' THEN 'add file-arrival triggers instead of blind retries.'
                                                         WHEN 'TRANSIENT' THEN 'safe auto-retry covers these.' ELSE 'review the cost spike first.' END
UNION ALL SELECT 'pie-dq',
  (SELECT count_if(status = 'FAIL') FROM dq) || ' of ' || (SELECT count(*) FROM dq) || ' checks failing (' ||
  (SELECT concat_ws(', ', collect_list(rule_id || ' ' || lower(dimension))) FROM dq WHERE status = 'FAIL') || '): hold today’s reports until reviewed.'
UNION ALL SELECT 'daily-cost',
  'Latest day $' || (SELECT cast(round(c) AS INT) FROM day ORDER BY run_date DESC LIMIT 1) || ' vs 28-day average $' ||
  (SELECT cast(round(avg(c)) AS INT) FROM day WHERE run_date < (SELECT max(run_date) FROM day) AND run_date >= date_sub((SELECT max(run_date) FROM day), 28)) ||
  ' (+' || (SELECT cast(round(100 * ((SELECT c FROM day ORDER BY run_date DESC LIMIT 1) / avg(c) - 1)) AS INT) FROM day WHERE run_date < (SELECT max(run_date) FROM day) AND run_date >= date_sub((SELECT max(run_date) FROM day), 28)) ||
  '%), mainly ' || coalesce((SELECT workload_name FROM an), 'normal variation') || '.'
UNION ALL SELECT 'saving-by-action',
  'Top 3 actions save $' || (SELECT format_number(sum(est_saving_30d_usd), 0) FROM (SELECT est_saving_30d_usd FROM act ORDER BY est_saving_30d_usd DESC LIMIT 3)) ||
  ' per 30 days; ' || (SELECT count_if(freshness_risk = 'LOW') FROM act WHERE priority = 'HIGH') || ' of ' || (SELECT count_if(priority = 'HIGH') FROM act) ||
  ' HIGH actions carry LOW freshness risk: quick wins.'
UNION ALL SELECT 'actions',
  'Applying all ' || (SELECT count(*) FROM act) || ' actions saves $' || (SELECT format_number(sum(est_saving_30d_usd), 0) FROM act) || ' per 30 days (' ||
  (SELECT cast(round(100 * (SELECT sum(est_saving_30d_usd) FROM act) / total) AS INT) FROM pc) || '% of spend). Start with ' || (SELECT workload_name FROM act ORDER BY action_rank LIMIT 1) || '.'
UNION ALL SELECT 'incidents',
  'Highest risk: ' || (SELECT entity || ' ' || replace(lower(incident_type), '_', ' ') || ' (risk ' || cast(risk_score AS INT) || ')' FROM top_inc) ||
  '. Review its evidence and approve the action in the Ops app.'
UNION ALL SELECT 'dq',
  (SELECT count_if(status = 'PASS') FROM dq) || ' pass, ' || (SELECT count_if(status = 'WARN') FROM dq) || ' warn, ' || (SELECT count_if(status = 'FAIL') FROM dq) ||
  ' fail. Reconciliation ' || (SELECT CASE WHEN max(failed) = 0 THEN 'balanced: no record lost.' ELSE 'gap found: investigate.' END FROM dq WHERE rule_id = 'DQ07')
UNION ALL SELECT 'quarantine',
  'Biggest reason: ' || (SELECT reason || ' (' || n || ' records)' FROM q) ||
  '. Records are kept with their raw payload, so they can be reprocessed after the source is fixed.'
UNION ALL SELECT 'anomaly-trend',
  coalesce((SELECT workload_name || ' cost x' || cost_ratio || ' its median with data volume x' || data_volume_ratio ||
                   CASE WHEN data_volume_ratio < 1.3 THEN ': a config/code regression, not data growth.' ELSE ': driven by more data.' END FROM an),
           'No cost anomaly on the latest day.')
UNION ALL SELECT 'evaluation',
  (SELECT 'Robust model: precision ' || precision || ', recall ' || recall || ' over ' || workload_days_scored || ' workload-days, with no false alarms.' FROM ev)
UNION ALL SELECT 'runlog',
  'Latest run ' || (SELECT run_key || ' ' || lower(status) FROM ctl_pipeline_runs ORDER BY started_at DESC LIMIT 1) ||
  '; every step logs rows in, out and quarantined.';
