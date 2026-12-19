-- DE-007 | 03_dq.sql : metadata-driven data-quality engine (schema, completeness, uniqueness, freshness, reconciliation)
USE CATALOG hari_vignesh;
USE SCHEMA de007;

CREATE OR REPLACE VIEW v_workload_freshness AS
SELECT w.workload_id, w.workload_name, w.business_domain, w.freshness_sla_hours,
       max(CASE WHEN r.status = 'SUCCESS' THEN r.end_time END) AS last_success_at,
       (SELECT max(end_time) FROM silver_job_runs) AS platform_latest_at,
       round((unix_timestamp((SELECT max(end_time) FROM silver_job_runs)) - unix_timestamp(max(CASE WHEN r.status = 'SUCCESS' THEN r.end_time END))) / 3600.0, 1) AS hours_since_success
FROM silver_workload_register w LEFT JOIN silver_job_runs r ON w.workload_id = r.workload_id
GROUP BY ALL;

-- Executes every enabled rule from ctl_dq_rules (procedure defined in 00_setup.sql); adding a rule needs no code change.
CALL run_dq_checks();

INSERT INTO ops_run_log
SELECT run_key, '03_dq', 'dq_results', CASE WHEN count_if(status = 'FAIL') > 0 THEN 'COMPLETED_WITH_FAILURES' ELSE 'SUCCEEDED' END,
       count(*), count_if(status = 'PASS'), 0,
       'PASS=' || count_if(status = 'PASS') || ' WARN=' || count_if(status = 'WARN') || ' FAIL=' || count_if(status = 'FAIL'), current_timestamp()
FROM dq_results WHERE run_key = (SELECT run_key FROM v_current_run) GROUP BY run_key;

