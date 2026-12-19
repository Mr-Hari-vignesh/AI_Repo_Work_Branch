-- DE-007 | 00_setup.sql : control tables, metadata configuration, audit tables (idempotent, run once)
USE CATALOG hari_vignesh;
USE SCHEMA de007;

CREATE TABLE IF NOT EXISTS ctl_pipeline_runs (
  run_key STRING, started_at TIMESTAMP, trigger_mode STRING, status STRING, finished_at TIMESTAMP)
COMMENT 'One row per pipeline execution (structured run status)';

CREATE TABLE IF NOT EXISTS ops_run_log (
  run_key STRING, step STRING, dataset STRING, status STRING, rows_in BIGINT, rows_out BIGINT,
  rows_quarantined BIGINT, message STRING, logged_at TIMESTAMP)
COMMENT 'Structured step log for every pipeline run';

CREATE TABLE IF NOT EXISTS ctl_watermarks (dataset STRING, last_ingested_at TIMESTAMP, updated_at TIMESTAMP)
COMMENT 'Incremental processing watermark per bronze dataset (advanced only after a successful silver commit)';
MERGE INTO ctl_watermarks t USING (SELECT * FROM VALUES ('bronze_job_runs'), ('bronze_billing_usage'), ('bronze_workload_register') AS v(dataset)) s
ON t.dataset = s.dataset WHEN NOT MATCHED THEN INSERT (dataset, last_ingested_at, updated_at) VALUES (s.dataset, TIMESTAMP'1900-01-01', current_timestamp());

CREATE OR REPLACE TABLE ctl_source_config AS SELECT * FROM VALUES
  ('workload_register', 'ERP workload register export', '/Volumes/hari_vignesh/de007/landing/register/', 'CSV', 'bronze_workload_register', 'workload_id',
   array('workload_id','workload_name','business_domain','owner','business_criticality','schedule_runs_per_day','source_updates_per_day','freshness_sla_hours'), 168),
  ('job_telemetry', 'Scheduler job-run telemetry feed', '/Volumes/hari_vignesh/de007/landing/telemetry/', 'JSON', 'bronze_job_runs', 'run_id',
   array('run_id','workload_id','workload_name','start_time','end_time','status','error_message','compute_type','node_count','avg_cpu_pct','data_read_gb','load_type','trigger'), 24),
  ('billing_usage', 'Compute billing export', '/Volumes/hari_vignesh/de007/landing/billing/', 'CSV', 'bronze_billing_usage', 'usage_id',
   array('usage_id','run_id','workload_id','usage_date','sku','dbu_quantity','unit_price_usd'), 24)
AS t(source_name, description, landing_path, file_format, bronze_table, business_key, expected_columns, freshness_sla_hours);

-- Metadata-driven data-quality rules: each check_sql returns (failed BIGINT, total BIGINT, details STRING).
-- Add a rule by inserting a row; 03_dq.sql executes all enabled rules with EXECUTE IMMEDIATE.
CREATE OR REPLACE TABLE ctl_dq_rules AS SELECT * FROM VALUES
  ('DQ01', 'SCHEMA', 'bronze_job_runs', 'Telemetry columns match the contract (drift = new or missing columns)',
   "SELECT count(*), max(n), concat_ws(', ', collect_list(k || ': ' || c)) FROM (SELECT coalesce(a.column_name, e.col) AS c, CASE WHEN a.column_name IS NULL THEN 'missing' ELSE 'new' END AS k, (SELECT size(expected_columns) FROM ctl_source_config WHERE source_name = 'job_telemetry') AS n FROM (SELECT column_name FROM (SELECT explode(json_object_keys(to_json(struct(*), map('ignoreNullFields', 'false')))) AS column_name FROM (SELECT * FROM bronze_job_runs LIMIT 1)) WHERE NOT startswith(column_name, '_')) a FULL OUTER JOIN (SELECT explode(expected_columns) AS col FROM ctl_source_config WHERE source_name = 'job_telemetry') e ON a.column_name = e.col WHERE a.column_name IS NULL OR e.col IS NULL)",
   0.0, 0.5, 'WARN', true),
  ('DQ02', 'SCHEMA', 'bronze_billing_usage', 'Billing columns match the contract (drift = new or missing columns)',
   "SELECT count(*), max(n), concat_ws(', ', collect_list(k || ': ' || c)) FROM (SELECT coalesce(a.column_name, e.col) AS c, CASE WHEN a.column_name IS NULL THEN 'missing' ELSE 'new' END AS k, (SELECT size(expected_columns) FROM ctl_source_config WHERE source_name = 'billing_usage') AS n FROM (SELECT column_name FROM (SELECT explode(json_object_keys(to_json(struct(*), map('ignoreNullFields', 'false')))) AS column_name FROM (SELECT * FROM bronze_billing_usage LIMIT 1)) WHERE NOT startswith(column_name, '_')) a FULL OUTER JOIN (SELECT explode(expected_columns) AS col FROM ctl_source_config WHERE source_name = 'billing_usage') e ON a.column_name = e.col WHERE a.column_name IS NULL OR e.col IS NULL)",
   0.0, 0.5, 'WARN', true),
  ('DQ03', 'COMPLETENESS', 'silver_job_runs', 'Telemetry records of this run rejected for missing or invalid mandatory fields',
   "SELECT count_if(q.reason NOT LIKE 'DUPLICATE%'), (SELECT count(*) FROM stg_job_runs), concat_ws(', ', collect_set(CASE WHEN q.reason NOT LIKE 'DUPLICATE%' THEN q.reason || ' ' || q.record_key END)) FROM silver_quarantine q WHERE q.dataset = 'job_telemetry' AND q.run_key = (SELECT run_key FROM v_current_run)",
   0.005, 0.02, 'FAIL', true),
  ('DQ04', 'COMPLETENESS', 'silver_billing_usage', 'Billing records of this run rejected for missing or invalid values',
   "SELECT count_if(q.reason NOT LIKE 'DUPLICATE%'), (SELECT count(*) FROM stg_billing_usage), concat_ws(', ', collect_set(CASE WHEN q.reason NOT LIKE 'DUPLICATE%' THEN q.reason || ' ' || q.record_key END)) FROM silver_quarantine q WHERE q.dataset = 'billing_usage' AND q.run_key = (SELECT run_key FROM v_current_run)",
   0.005, 0.02, 'FAIL', true),
  ('DQ05', 'UNIQUENESS', 'silver_job_runs', 'Duplicate run_id records delivered in this run (in-batch or already loaded)',
   "SELECT count_if(q.reason LIKE 'DUPLICATE%'), (SELECT count(*) FROM stg_job_runs), concat_ws(', ', collect_set(CASE WHEN q.reason LIKE 'DUPLICATE%' THEN regexp_extract(q.source_file, '[^/]+$', 0) END)) FROM silver_quarantine q WHERE q.dataset = 'job_telemetry' AND q.run_key = (SELECT run_key FROM v_current_run)",
   0.01, 0.10, 'FAIL', true),
  ('DQ06', 'FRESHNESS', 'silver_job_runs', 'Workloads whose last successful run is older than the freshness SLA (vs latest platform activity)',
   "SELECT count_if(hours_since_success > freshness_sla_hours), count(*), concat_ws(', ', collect_list(CASE WHEN hours_since_success > freshness_sla_hours THEN workload_name || ' (' || round(hours_since_success, 1) || 'h > SLA ' || freshness_sla_hours || 'h)' END)) FROM v_workload_freshness",
   0.0, 0.0, 'FAIL', true),
  ('DQ07', 'RECONCILIATION', 'silver_job_runs', 'Bronze telemetry rows = silver rows + quarantined rows (no silent data loss)',
   "SELECT abs(b.n - s.n - q.n), b.n, 'bronze=' || b.n || ' silver=' || s.n || ' quarantined=' || q.n FROM (SELECT count(*) n FROM bronze_job_runs) b, (SELECT count(*) n FROM silver_job_runs) s, (SELECT count(*) n FROM silver_quarantine WHERE dataset = 'job_telemetry') q",
   0.0, 0.0, 'FAIL', true),
  ('DQ08', 'RECONCILIATION', 'silver_billing_usage', 'Every completed run has a billing record and every billing record has a run',
   "SELECT count_if(r.run_id IS NULL OR b.run_id IS NULL), count(*), 'runs without billing=' || count_if(b.run_id IS NULL) || ', billing without run=' || count_if(r.run_id IS NULL) FROM silver_job_runs r FULL OUTER JOIN silver_billing_usage b ON r.run_id = b.run_id",
   0.001, 0.01, 'WARN', true)
AS t(rule_id, dimension, dataset, description, check_sql, warn_threshold, fail_threshold, severity, enabled);

CREATE TABLE IF NOT EXISTS silver_quarantine (
  quarantine_id STRING, run_key STRING, dataset STRING, record_key STRING, reason STRING, severity STRING,
  source_file STRING, raw_record STRING, quarantined_at TIMESTAMP, resolution_status STRING)
COMMENT 'Rejected and duplicate records with the raw payload and reason: nothing is silently dropped';

CREATE TABLE IF NOT EXISTS dq_results (
  run_key STRING, rule_id STRING, dimension STRING, dataset STRING, description STRING, failed BIGINT, total BIGINT,
  failed_pct DOUBLE, status STRING, details STRING, checked_at TIMESTAMP)
COMMENT 'Data-quality results per run and rule';

CREATE TABLE IF NOT EXISTS ops_action_approvals (
  approval_id STRING, incident_id STRING, action_type STRING, decision STRING, decided_by STRING, decided_at TIMESTAMP,
  execution_mode STRING, execution_result STRING, comment STRING)
COMMENT 'Human approvals for proposed actions; actions execute only in SAFE TEST MODE';

CREATE TABLE IF NOT EXISTS bronze_job_runs COMMENT 'Raw scheduler telemetry (JSON) as delivered, all fields as strings';
CREATE TABLE IF NOT EXISTS bronze_billing_usage COMMENT 'Raw billing export (CSV) as delivered, all fields as strings';
CREATE TABLE IF NOT EXISTS bronze_workload_register COMMENT 'Raw ERP workload register (CSV) as delivered';

CREATE OR REPLACE VIEW v_current_run AS SELECT run_key, started_at FROM ctl_pipeline_runs ORDER BY started_at DESC LIMIT 1;





-- Metadata-driven DQ engine as a stored procedure (job SQL-file tasks cannot run BEGIN...END blocks directly)
CREATE OR REPLACE PROCEDURE hari_vignesh.de007.run_dq_checks()
LANGUAGE SQL
SQL SECURITY INVOKER
COMMENT 'Executes every enabled rule in ctl_dq_rules (metadata-driven) and writes dq_results for the current run'
AS
BEGIN
  DECLARE v_failed BIGINT;
  DECLARE v_total BIGINT;
  DECLARE v_details STRING;
  DECLARE v_pct DOUBLE;
  DECLARE v_run STRING;
  SET v_run = (SELECT run_key FROM hari_vignesh.de007.v_current_run);
  FOR r AS SELECT rule_id, dimension, dataset, description, check_sql, warn_threshold, fail_threshold, severity FROM hari_vignesh.de007.ctl_dq_rules WHERE enabled ORDER BY rule_id DO
    EXECUTE IMMEDIATE r.check_sql INTO v_failed, v_total, v_details;
    SET v_pct = CASE WHEN coalesce(v_total, 0) > 0 THEN v_failed / v_total ELSE 0 END;
    INSERT INTO hari_vignesh.de007.dq_results VALUES (v_run, r.rule_id, r.dimension, r.dataset, r.description, v_failed, v_total, round(v_pct, 4),
      CASE WHEN coalesce(v_failed, 0) = 0 THEN 'PASS' WHEN v_pct > r.fail_threshold THEN r.severity WHEN v_pct > r.warn_threshold THEN 'WARN' ELSE 'PASS' END,
      v_details, current_timestamp());
  END FOR;
END;
