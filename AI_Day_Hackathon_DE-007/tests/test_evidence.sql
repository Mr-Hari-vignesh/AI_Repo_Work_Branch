-- DE-007 | tests/test_evidence.sql : automated checks (each returns test, result, detail). Safe to run any time.
-- T1: retry safety: re-running COPY INTO loads 0 rows (file-level idempotency)
COPY INTO hari_vignesh.de007.bronze_job_runs FROM (
  SELECT *, _metadata.file_path AS _source_file, _metadata.file_modification_time AS _file_modified_at, current_timestamp() AS _ingested_at
  FROM '/Volumes/hari_vignesh/de007/landing/telemetry/')
FILEFORMAT = JSON FORMAT_OPTIONS ('primitivesAsString' = 'true', 'rescuedDataColumn' = '_rescued_data') COPY_OPTIONS ('mergeSchema' = 'true');
-- T2: Silver has exactly one row per business key
SELECT 'T2 silver unique run_id' AS test, CASE WHEN count(*) = count(DISTINCT run_id) THEN 'PASS' ELSE 'FAIL' END AS result, count(*) || ' rows / ' || count(DISTINCT run_id) || ' keys' AS detail FROM hari_vignesh.de007.silver_job_runs;
-- T3: no silent data loss: every bronze row is in silver or quarantine
SELECT 'T3 bronze = silver + quarantine', CASE WHEN b = s + q THEN 'PASS' ELSE 'FAIL' END, 'bronze=' || b || ' silver=' || s || ' quarantine=' || q FROM (SELECT (SELECT count(*) FROM hari_vignesh.de007.bronze_job_runs) b, (SELECT count(*) FROM hari_vignesh.de007.silver_job_runs) s, (SELECT count(*) FROM hari_vignesh.de007.silver_quarantine WHERE dataset = 'job_telemetry') q);
-- T4: duplicate batch fully caught
SELECT 'T4 redelivered batch quarantined', CASE WHEN count(*) = (SELECT count(*) FROM hari_vignesh.de007.bronze_job_runs WHERE _source_file LIKE '%redelivery%') THEN 'PASS' ELSE 'FAIL' END, count(*) || ' rows of the redelivery file in quarantine' FROM hari_vignesh.de007.silver_quarantine WHERE source_file LIKE '%redelivery%';
-- T5: malformed billing values rejected, not loaded
SELECT 'T5 malformed billing rejected', CASE WHEN count(*) = 0 THEN 'PASS' ELSE 'FAIL' END, count(*) || ' invalid dbu rows in silver' FROM hari_vignesh.de007.silver_billing_usage WHERE dbu_quantity < 0 OR dbu_quantity IS NULL;
-- T6: schema evolution absorbed and flagged
SELECT 'T6 schema drift detected', CASE WHEN count(*) = 2 THEN 'PASS' ELSE 'FAIL' END, concat_ws('; ', collect_list(rule_id || ' ' || details)) FROM hari_vignesh.de007.dq_results WHERE dimension = 'SCHEMA' AND status = 'WARN' AND run_key = (SELECT run_key FROM hari_vignesh.de007.ops_incidents WHERE incident_type = 'COST_ANOMALY' LIMIT 1);
-- T7: late arrivals accepted and flagged
SELECT 'T7 late arrivals flagged', CASE WHEN count(*) > 0 THEN 'PASS' ELSE 'FAIL' END, count(*) || ' late runs loaded with is_late_arrival = true' FROM hari_vignesh.de007.silver_job_runs WHERE is_late_arrival;
-- T8: every seeded issue detected (rules, DQ, anomaly model)
SELECT 'T8 seeded issues detected', CASE WHEN count_if(NOT detected) = 0 THEN 'PASS' ELSE 'FAIL' END, count_if(detected) || '/' || count(*) || ' detected' FROM (
  SELECT g.issue_type,
    CASE WHEN g.issue_type IN ('OVER_SCHEDULED', 'OVERSIZED_CLUSTER', 'FULL_RELOAD', 'ALL_PURPOSE_COMPUTE') THEN a.workload_id IS NOT NULL
         WHEN g.issue_type = 'COST_ANOMALY' THEN s.workload_id IS NOT NULL
         WHEN g.issue_type = 'FAILED_DEPENDENCY' THEN (SELECT count(*) FROM hari_vignesh.de007.ops_incidents WHERE incident_type = 'RUN_FAILURE' AND classification = 'DEPENDENCY') > 0
         WHEN g.issue_type = 'STALE_DATA' THEN (SELECT count(*) FROM hari_vignesh.de007.dq_results WHERE rule_id = 'DQ06' AND details LIKE '%weather_partner_feed%') > 0
         WHEN g.issue_type = 'DUPLICATE_BATCH' THEN (SELECT count(*) FROM hari_vignesh.de007.dq_results WHERE rule_id = 'DQ05' AND status = 'FAIL') > 0
         WHEN g.issue_type = 'BILLING_SCHEMA_CHANGE' THEN (SELECT count(*) FROM hari_vignesh.de007.dq_results WHERE rule_id = 'DQ02' AND details LIKE '%sku_region%') > 0
         WHEN g.issue_type = 'MALFORMED_BILLING_VALUES' THEN (SELECT count(*) FROM hari_vignesh.de007.dq_results WHERE rule_id = 'DQ04' AND status = 'FAIL') > 0 END AS detected
  FROM hari_vignesh.de007.ref_ground_truth g
  LEFT JOIN hari_vignesh.de007.gold_optimisation_actions a ON a.workload_id = g.workload_id AND a.finding = g.issue_type
  LEFT JOIN hari_vignesh.de007.gold_anomaly_scores s ON s.workload_id = g.workload_id AND s.run_date = g.issue_date AND s.is_anomaly);
-- T9: anomaly model evaluation
SELECT 'T9 anomaly model precision/recall', CASE WHEN precision = 1 AND recall = 1 THEN 'PASS' ELSE 'REVIEW' END, method || ': TP=' || true_pos || ' FP=' || false_pos || ' FN=' || false_neg || ' over ' || workload_days_scored || ' workload-days' FROM hari_vignesh.de007.gold_model_evaluation WHERE method LIKE 'Robust%';
-- T10: every incident has an AI brief grounded in evidence (or a rule fallback)
SELECT 'T10 incidents explained', CASE WHEN count_if(b.incident_id IS NULL) = 0 THEN 'PASS' ELSE 'FAIL' END, count(*) || ' incidents, ' || count_if(b.source = 'AI') || ' AI briefs, ' || count_if(b.source = 'RULE_FALLBACK') || ' fallback' FROM hari_vignesh.de007.ops_incidents i LEFT JOIN hari_vignesh.de007.gold_ai_incident_briefs b ON b.incident_id = i.incident_id;
