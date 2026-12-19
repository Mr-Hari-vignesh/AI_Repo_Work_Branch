-- DE-007 | 04_gold.sql : curated cost model, anomaly scoring + evaluation, optimisation actions, incidents, lineage
USE CATALOG hari_vignesh;
USE SCHEMA de007;

-- ---------- curated cost per run (telemetry + billing + ERP register) ----------
CREATE OR REPLACE TABLE gold_run_cost AS
SELECT r.run_id, r.workload_id, w.workload_name, w.business_domain, w.owner, w.business_criticality, r.run_date, r.start_time, r.end_time,
       r.duration_min, r.status, r.error_category, r.error_message, r.compute_type, r.node_count, r.avg_cpu_pct, r.data_read_gb, r.load_type,
       b.dbu_quantity, b.unit_price_usd, coalesce(b.cost_usd, 0) AS cost_usd, b.usage_id IS NULL AS missing_billing,
       r.is_late_arrival, r.source_file AS telemetry_file, b.source_file AS billing_file
FROM silver_job_runs r
JOIN silver_workload_register w ON r.workload_id = w.workload_id
LEFT JOIN silver_billing_usage b ON r.run_id = b.run_id;

CREATE OR REPLACE TABLE gold_workload_daily AS
SELECT workload_id, workload_name, business_domain, business_criticality, run_date,
       count(*) AS runs, count_if(status = 'FAILED') AS failed_runs, round(sum(cost_usd), 2) AS cost_usd,
       round(avg(duration_min), 1) AS avg_duration_min, round(avg(avg_cpu_pct), 1) AS avg_cpu_pct,
       round(avg(node_count), 1) AS avg_nodes, round(sum(data_read_gb), 1) AS data_read_gb
FROM gold_run_cost GROUP BY ALL;

-- ---------- data science: daily cost anomaly score per workload ----------
-- Modified z-score (Iglewicz & Hoaglin): z = 0.6745 * (cost - median_28d) / MAD_28d ; anomaly if z > 3.5 with >= 7 baseline days.
-- Materiality gate: cost must also be >= 1.5x the baseline median (statistically AND financially significant).
-- Median/MAD are robust to the outliers they try to detect; a naive mean/stddev z-score is kept as the comparison baseline.
CREATE OR REPLACE TABLE gold_anomaly_scores AS
WITH pairs AS (
  SELECT d.workload_id, d.run_date, d.cost_usd, d.avg_duration_min, d.data_read_gb, d.runs, d.failed_runs,
         h.cost_usd AS h_cost, h.avg_duration_min AS h_dur, h.data_read_gb AS h_gb
  FROM gold_workload_daily d
  JOIN gold_workload_daily h ON h.workload_id = d.workload_id AND h.run_date BETWEEN date_sub(d.run_date, 28) AND date_sub(d.run_date, 1)
), med AS (
  SELECT workload_id, run_date, any_value(cost_usd) AS cost_usd, any_value(avg_duration_min) AS avg_duration_min, any_value(data_read_gb) AS data_read_gb,
         any_value(runs) AS runs, any_value(failed_runs) AS failed_runs, count(*) AS baseline_days,
         median(h_cost) AS median_cost, avg(h_cost) AS mean_cost, stddev(h_cost) AS sd_cost, median(h_dur) AS median_duration, median(h_gb) AS median_data_gb
  FROM pairs GROUP BY workload_id, run_date
), mad AS (
  SELECT m.workload_id, m.run_date, median(abs(p.h_cost - m.median_cost)) AS mad_cost
  FROM med m JOIN pairs p ON p.workload_id = m.workload_id AND p.run_date = m.run_date GROUP BY m.workload_id, m.run_date
)
SELECT m.workload_id, w.workload_name, w.business_domain, w.business_criticality, m.run_date, m.runs, m.failed_runs, m.baseline_days,
       round(m.cost_usd, 2) AS cost_usd, round(m.median_cost, 2) AS baseline_median_cost, round(a.mad_cost, 3) AS baseline_mad,
       round(m.cost_usd / nullif(m.median_cost, 0), 2) AS cost_ratio,
       round(m.avg_duration_min / nullif(m.median_duration, 0), 2) AS duration_ratio,
       round(m.data_read_gb / nullif(m.median_data_gb, 0), 2) AS data_volume_ratio,
       round(0.6745 * (m.cost_usd - m.median_cost) / greatest(a.mad_cost, 0.01 * m.median_cost, 0.01), 2) AS robust_z,
       round((m.cost_usd - m.mean_cost) / nullif(m.sd_cost, 0), 2) AS naive_z,
       m.baseline_days >= 7 AND m.cost_usd >= 1.5 * m.median_cost AND 0.6745 * (m.cost_usd - m.median_cost) / greatest(a.mad_cost, 0.01 * m.median_cost, 0.01) > 3.5 AS is_anomaly,
       m.baseline_days >= 7 AND m.cost_usd >= 1.5 * m.median_cost AND coalesce((m.cost_usd - m.mean_cost) / nullif(m.sd_cost, 0), 0) > 3 AS naive_flag,
       round(greatest(m.cost_usd - m.median_cost, 0), 2) AS excess_cost_usd,
       least(100, round(100 * greatest(0.6745 * (m.cost_usd - m.median_cost) / greatest(a.mad_cost, 0.01 * m.median_cost, 0.01), 0) / 10)) AS anomaly_score
FROM med m JOIN mad a ON a.workload_id = m.workload_id AND a.run_date = m.run_date
JOIN silver_workload_register w ON w.workload_id = m.workload_id;

-- Ground truth of the seeded issues (evaluation only, never used by the detection logic)
CREATE OR REPLACE TABLE ref_ground_truth AS
SELECT workload_id, issue_type, try_to_date(issue_date) AS issue_date
FROM read_files('/Volumes/hari_vignesh/de007/landing/reference/ground_truth.csv', format => 'csv', header => true);

CREATE OR REPLACE TABLE gold_model_evaluation AS
WITH lab AS (
  SELECT s.*, g.workload_id IS NOT NULL AS is_true_anomaly
  FROM gold_anomaly_scores s
  LEFT JOIN ref_ground_truth g ON g.issue_type = 'COST_ANOMALY' AND g.workload_id = s.workload_id AND g.issue_date = s.run_date
  WHERE s.baseline_days >= 7
), m AS (
  SELECT 'Robust z (median/MAD, z>3.5, >=1.5x)' AS method, is_true_anomaly AS y, is_anomaly AS f FROM lab
  UNION ALL
  SELECT 'Naive z (mean/stddev, z>3, >=1.5x)', is_true_anomaly, naive_flag FROM lab
)
SELECT method, count(*) AS workload_days_scored, count_if(y AND f) AS true_pos, count_if(NOT y AND f) AS false_pos,
       count_if(y AND NOT f) AS false_neg, count_if(NOT y AND NOT f) AS true_neg,
       round(count_if(y AND f) / nullif(count_if(f), 0), 3) AS precision,
       round(count_if(y AND f) / nullif(count_if(y), 0), 3) AS recall,
       round(2 * count_if(y AND f) / nullif(count_if(f) + count_if(y), 0), 3) AS f1
FROM m GROUP BY method;

-- ---------- optimisation actions (last 30 days, explainable rules, measurable USD saving) ----------
CREATE OR REPLACE TABLE gold_optimisation_actions AS
WITH win AS (SELECT date_sub(max(run_date), 29) AS d0, max(run_date) AS d1 FROM silver_job_runs),
s AS (
  SELECT c.workload_id, c.workload_name, c.business_domain, c.owner, c.business_criticality,
         any_value(w.source_updates_per_day) AS source_updates_per_day, any_value(w.freshness_sla_hours) AS freshness_sla_hours,
         count(*) / 30.0 AS runs_per_day, round(sum(c.cost_usd), 2) AS cost_30d, round(sum(CASE WHEN c.status = 'FAILED' THEN c.cost_usd END), 2) AS failed_cost_30d,
         count_if(c.status = 'FAILED') / count(*) AS failure_rate, avg(c.avg_cpu_pct) AS avg_cpu, avg(c.node_count) AS avg_nodes,
         avg(c.data_read_gb) AS avg_gb, any_value(c.load_type) AS load_type, any_value(c.compute_type) AS compute_type,
         max_by(c.error_category, c.start_time) AS last_error_category
  FROM gold_run_cost c JOIN win ON c.run_date BETWEEN win.d0 AND win.d1
  JOIN silver_workload_register w ON w.workload_id = c.workload_id
  GROUP BY c.workload_id, c.workload_name, c.business_domain, c.owner, c.business_criticality
), r AS (
  SELECT *, 'OVER_SCHEDULED' AS finding,
         'Runs ' || round(runs_per_day, 1) || 'x/day but source updates ' || source_updates_per_day || 'x/day (SLA ' || freshness_sla_hours || 'h)' AS evidence,
         'Run ' || greatest(source_updates_per_day, ceil(24 / freshness_sla_hours)) || 'x/day on a file-arrival trigger' AS target_config,
         cost_30d * (1 - greatest(source_updates_per_day, ceil(24 / freshness_sla_hours)) / runs_per_day) AS saving, 'LOW' AS freshness_risk
  FROM s WHERE runs_per_day > 2 * greatest(source_updates_per_day, 24 / freshness_sla_hours)
  UNION ALL
  SELECT *, 'OVERSIZED_CLUSTER', 'Avg CPU ' || round(avg_cpu, 1) || '% on ' || round(avg_nodes) || ' nodes',
         'Right-size to ' || ceil(avg_nodes * avg_cpu / 65) || ' nodes with autoscaling', cost_30d * least(0.6, 1 - ceil(avg_nodes * avg_cpu / 65) / avg_nodes), 'LOW'
  FROM s WHERE compute_type <> 'SERVERLESS' AND avg_cpu < 35 AND avg_nodes >= 4
  UNION ALL
  SELECT *, 'FULL_RELOAD', 'Full reload of ' || round(avg_gb) || ' GB per run', 'Incremental MERGE on change data (CDC / watermark)', cost_30d * 0.7, 'MEDIUM'
  FROM s WHERE load_type = 'FULL' AND avg_gb > 100
  UNION ALL
  SELECT *, 'ALL_PURPOSE_COMPUTE', 'Scheduled job on interactive all-purpose compute', 'Move to jobs compute (USD 0.15 vs 0.55 per DBU)', cost_30d * (1 - 0.15 / 0.55), 'LOW'
  FROM s WHERE compute_type = 'ALL_PURPOSE'
  UNION ALL
  SELECT *, 'FAILURE_WASTE', 'Failure rate ' || round(100 * failure_rate, 1) || '% (last cause: ' || coalesce(last_error_category, 'n/a') || ')',
         CASE last_error_category WHEN 'DEPENDENCY' THEN 'Add upstream file sensor + bounded retry' WHEN 'TRANSIENT' THEN 'Retry with backoff, on-demand driver' ELSE 'Fix source contract + quarantine' END,
         failed_cost_30d, 'LOW'
  FROM s WHERE failure_rate > 0.05
)
SELECT row_number() OVER (ORDER BY saving * business_criticality DESC) AS action_rank,
       CASE WHEN saving >= 150 THEN 'HIGH' WHEN saving >= 40 THEN 'MEDIUM' ELSE 'LOW' END AS priority,
       workload_id, workload_name, business_domain, owner, business_criticality, finding, evidence, target_config,
       round(cost_30d, 2) AS cost_30d_usd, round(saving, 2) AS est_saving_30d_usd, freshness_risk
FROM r WHERE saving > 0;

-- ---------- incidents (exceptions needing a decision), idempotent by incident_id ----------
CREATE TABLE IF NOT EXISTS ops_incidents (
  incident_id STRING, detected_run_key STRING, detected_at TIMESTAMP, incident_type STRING, classification STRING, entity STRING,
  business_domain STRING, affected_dataset STRING, affected_records BIGINT, business_impact_usd DOUBLE, risk_score DOUBLE,
  risk_explanation STRING, evidence STRING, proposed_action STRING, action_type STRING, requires_approval BOOLEAN, status STRING)
COMMENT 'Exceptions with evidence, explainable risk score and proposed (approval-gated) action';

MERGE INTO ops_incidents t
USING (
  WITH cur AS (SELECT run_key FROM v_current_run), latest AS (SELECT max(run_date) AS d FROM silver_job_runs),
  dq AS (
    SELECT d.rule_id, d.dimension, d.dataset, d.status, d.failed, d.total, d.details, d.description
    FROM dq_results d JOIN cur ON d.run_key = cur.run_key WHERE d.status IN ('FAIL', 'WARN')
  ), inc AS (
    SELECT 'DATA_QUALITY' AS incident_type,
           CASE WHEN dimension = 'FRESHNESS' THEN 'DEPENDENCY' ELSE 'SOURCE_DATA' END AS classification,
           rule_id || ' ' || dimension AS entity, 'Platform' AS business_domain, dataset AS affected_dataset, failed AS affected_records,
           CAST(NULL AS DOUBLE) AS business_impact_usd,
           (CASE status WHEN 'FAIL' THEN 40 ELSE 20 END) + 20 + least(30, failed) AS risk_score,
           'severity ' || status || ' (' || CASE status WHEN 'FAIL' THEN 40 ELSE 20 END || ') + platform criticality (20) + affected records ' || failed || ' (max 30)' AS risk_explanation,
           to_json(named_struct('rule', rule_id, 'check', description, 'status', status, 'failed', failed, 'total', total, 'details', details)) AS evidence,
           CASE dimension WHEN 'UNIQUENESS' THEN 'Keep first delivery in Silver; confirm and purge duplicate batch rows from Bronze'
                          WHEN 'SCHEMA' THEN 'Accept additive column (schema evolved in Bronze), update source contract'
                          WHEN 'COMPLETENESS' THEN 'Return quarantined records to the source owner, reprocess after correction'
                          WHEN 'FRESHNESS' THEN 'Chase partner feed, hold downstream reports flagged as stale'
                          ELSE 'Investigate reconciliation gap' END AS proposed_action,
           CASE dimension WHEN 'UNIQUENESS' THEN 'PURGE_DUPLICATE_BATCH' WHEN 'COMPLETENESS' THEN 'REPROCESS_QUARANTINE'
                          WHEN 'SCHEMA' THEN 'ACCEPT_SCHEMA_CHANGE' WHEN 'FRESHNESS' THEN 'NOTIFY_OWNER' ELSE 'INVESTIGATE' END AS action_type,
           dimension IN ('UNIQUENESS', 'COMPLETENESS', 'SCHEMA') AS requires_approval,
           (SELECT d FROM latest) AS incident_date
    FROM dq
    UNION ALL
    SELECT 'COST_ANOMALY', 'COST', workload_name, business_domain, 'gold_workload_daily', runs, excess_cost_usd,
           least(40, round(robust_z * 4)) + business_criticality * 10 + least(30, excess_cost_usd),
           'robust z ' || robust_z || ' -> ' || least(40, round(robust_z * 4)) || ' (max 40) + criticality ' || business_criticality || 'x10 + excess USD ' || excess_cost_usd || ' (max 30)',
           to_json(named_struct('run_date', run_date, 'cost_usd', cost_usd, 'baseline_median_cost', baseline_median_cost, 'baseline_mad', baseline_mad,
                                'robust_z', robust_z, 'cost_ratio', cost_ratio, 'duration_ratio', duration_ratio, 'data_volume_ratio', data_volume_ratio, 'baseline_days', baseline_days)),
           CASE WHEN duration_ratio > 2 AND data_volume_ratio < 1.3 THEN 'Runtime grew without more data: roll back last job/config change, compare query plans'
                ELSE 'Data volume grew: confirm with source owner, re-size cluster' END,
           'ROLLBACK_JOB_CONFIG', true, run_date
    FROM gold_anomaly_scores WHERE is_anomaly AND run_date = (SELECT d FROM latest)
    UNION ALL
    SELECT 'RUN_FAILURE', error_category, workload_name, business_domain, 'silver_job_runs', count(*), round(sum(cost_usd), 2),
           least(40, count(*) * 20) + max(business_criticality) * 10 + CASE error_category WHEN 'DEPENDENCY' THEN 30 WHEN 'SOURCE_DATA' THEN 25 ELSE 10 END,
           count(*) || ' failed run(s) x20 (max 40) + criticality x10 + category weight ' || error_category,
           to_json(named_struct('run_date', run_date, 'failed_runs', count(*), 'error_message', max(error_message), 'error_category', error_category,
                                'run_ids', concat_ws(',', collect_list(run_id)), 'wasted_cost_usd', round(sum(cost_usd), 2))),
           CASE error_category WHEN 'DEPENDENCY' THEN 'Pause schedule, add upstream file-arrival sensor, rerun when partner file lands'
                               WHEN 'TRANSIENT' THEN 'Safe automatic retry with backoff (idempotent load)' ELSE 'Quarantine offending records, notify source owner' END,
           CASE error_category WHEN 'DEPENDENCY' THEN 'PAUSE_AND_RERUN_ON_ARRIVAL' WHEN 'TRANSIENT' THEN 'AUTO_RETRY' ELSE 'REPROCESS_QUARANTINE' END,
           error_category <> 'TRANSIENT', run_date
    FROM gold_run_cost WHERE status = 'FAILED' AND run_date = (SELECT d FROM latest)
    GROUP BY workload_name, business_domain, error_category, run_date
  )
  SELECT sha2(concat_ws('|', incident_type, entity, CAST(incident_date AS STRING)), 256) AS incident_id, (SELECT run_key FROM cur) AS detected_run_key,
         current_timestamp() AS detected_at, incident_type, classification, entity, business_domain, affected_dataset, affected_records,
         business_impact_usd, least(100, risk_score) AS risk_score, risk_explanation, evidence, proposed_action, action_type, requires_approval, 'OPEN' AS status
  FROM inc
) s ON t.incident_id = s.incident_id
WHEN MATCHED THEN UPDATE SET t.evidence = s.evidence, t.risk_score = s.risk_score, t.affected_records = s.affected_records, t.detected_run_key = s.detected_run_key
WHEN NOT MATCHED THEN INSERT *;

-- Open incidents not re-detected by the current run are closed automatically (condition cleared)
UPDATE ops_incidents SET status = 'AUTO_RESOLVED' WHERE status = 'OPEN' AND detected_run_key <> (SELECT run_key FROM v_current_run);

-- ---------- lineage: trace any record from source file to curated output ----------
CREATE OR REPLACE VIEW v_record_lineage AS
SELECT r.run_id, br._source_file AS landing_file, br._ingested_at AS bronze_ingested_at, r.loaded_run_key AS silver_run_key,
       r.record_hash, r.is_late_arrival, b.usage_id, b.source_file AS billing_file, g.cost_usd AS gold_cost_usd, g.workload_name, g.business_domain,
       (SELECT collect_list(named_struct('reason', q.reason, 'file', q.source_file)) FROM silver_quarantine q WHERE q.record_key = r.run_id) AS quarantine_events
FROM silver_job_runs r
LEFT JOIN bronze_job_runs br ON br.run_id = r.run_id AND br._source_file = r.source_file
LEFT JOIN silver_billing_usage b ON b.run_id = r.run_id
LEFT JOIN gold_run_cost g ON g.run_id = r.run_id;

INSERT INTO ops_run_log
SELECT (SELECT run_key FROM v_current_run), '04_gold', 'gold_*', 'SUCCEEDED',
       (SELECT count(*) FROM gold_run_cost), (SELECT count(*) FROM gold_optimisation_actions),
       0, 'anomalies today=' || (SELECT count_if(is_anomaly AND run_date = (SELECT max(run_date) FROM gold_anomaly_scores)) FROM gold_anomaly_scores) ||
       '; open incidents=' || (SELECT count(*) FROM ops_incidents WHERE status = 'OPEN'), current_timestamp();


