-- DE-007 | 05_ai.sql : AI incident explanations + executive summary, grounded in run evidence
-- Model: system.ai.gpt-6-2-sol via Unity Gateway (ai_query, JSON-schema output, failOnError => false).
-- Only incidents whose evidence changed are sent to the model (cost control); numbers always come from SQL.
USE CATALOG hari_vignesh;
USE SCHEMA de007;

CREATE OR REPLACE TABLE ref_ops_playbook AS SELECT * FROM VALUES
  ('PURGE_DUPLICATE_BATCH', 'Duplicate batches are absorbed by the Silver MERGE on the business key, so curated data is already correct. Purging the duplicate rows from Bronze is a destructive change and must be approved; run it first in test mode on a clone.'),
  ('REPROCESS_QUARANTINE', 'Quarantined records keep the raw payload. Send them to the source owner, and reprocess only corrected files; never patch values silently.'),
  ('ACCEPT_SCHEMA_CHANGE', 'Additive columns are absorbed by schema evolution in Bronze. Update the source contract (ctl_source_config.expected_columns) after the owner confirms the change is intended.'),
  ('NOTIFY_OWNER', 'Stale partner feeds are a dependency issue, not a pipeline defect. Notify the feed owner and mark downstream reports as stale.'),
  ('ROLLBACK_JOB_CONFIG', 'A cost spike with higher runtime but stable data volume points to a code or configuration change. Compare the last two job configurations and query plans, roll back if unintended.'),
  ('PAUSE_AND_RERUN_ON_ARRIVAL', 'Failures caused by a missing upstream file waste compute on every retry. Pause the schedule, add a file-arrival trigger and rerun once the file lands; the load is idempotent.'),
  ('AUTO_RETRY', 'Transient infrastructure errors are safe to retry automatically with backoff because loads are idempotent.'),
  ('INVESTIGATE', 'Compare counts per source file between Bronze, Silver and quarantine to locate the gap.')
AS t(action_type, guidance);

CREATE TABLE IF NOT EXISTS gold_ai_incident_briefs (
  incident_id STRING, evidence_hash STRING, model STRING, summary STRING, likely_root_cause STRING, classification STRING,
  agrees_with_rules BOOLEAN, business_impact STRING, next_action STRING, safe_to_automate BOOLEAN, approval_note STRING,
  source STRING, generated_at TIMESTAMP)
COMMENT 'AI incident explanation per incident, grounded in the evidence JSON and the ops playbook';

MERGE INTO gold_ai_incident_briefs t
USING (
  WITH todo AS (
    SELECT i.*, p.guidance, sha2(i.evidence, 256) AS evidence_hash
    FROM ops_incidents i LEFT JOIN ref_ops_playbook p ON p.action_type = i.action_type
    WHERE i.status = 'OPEN'
      AND NOT EXISTS (SELECT 1 FROM gold_ai_incident_briefs b WHERE b.incident_id = i.incident_id AND b.evidence_hash = sha2(i.evidence, 256) AND b.source = 'AI')
  ), called AS (
    SELECT todo.*, ai_query('system.ai.gpt-6-2-sol',
      concat('You are the on-call lakehouse reliability engineer of an agriculture enterprise (crop, harvest, supply chain, livestock data). ',
             'Explain this incident to an engineer and a business data consumer. Use ONLY the facts below; do not invent numbers, tables or causes. ',
             'Classify the cause as TRANSIENT (infrastructure, safe to retry), SOURCE_DATA (bad or changed source data), DEPENDENCY (upstream feed or job not ready) or COST (spend anomaly). ',
             'Keep each field to 1-2 sentences.',
             '\nINCIDENT TYPE: ', incident_type, '\nRULE CLASSIFICATION: ', classification, '\nENTITY: ', entity, '\nDOMAIN: ', business_domain,
             '\nAFFECTED DATASET: ', affected_dataset, '\nAFFECTED RECORDS: ', coalesce(CAST(affected_records AS STRING), 'n/a'),
             '\nBUSINESS IMPACT USD: ', coalesce(CAST(business_impact_usd AS STRING), 'n/a'),
             '\nRISK SCORE: ', CAST(risk_score AS STRING), ' (', risk_explanation, ')',
             '\nEVIDENCE: ', evidence, '\nPROPOSED ACTION: ', proposed_action, '\nPLAYBOOK: ', coalesce(guidance, 'n/a')),
      responseFormat => '{"type":"json_schema","json_schema":{"name":"incident_brief","strict":true,"schema":{"type":"object","additionalProperties":false,"properties":{"summary":{"type":"string"},"likely_root_cause":{"type":"string"},"classification":{"type":"string","enum":["TRANSIENT","SOURCE_DATA","DEPENDENCY","COST"]},"business_impact":{"type":"string"},"next_action":{"type":"string"},"safe_to_automate":{"type":"boolean"},"approval_note":{"type":"string"}},"required":["summary","likely_root_cause","classification","business_impact","next_action","safe_to_automate","approval_note"]}}}',
      failOnError => false) AS resp
    FROM todo
  ), parsed AS (
    SELECT called.*, from_json(resp.result, 'summary STRING, likely_root_cause STRING, classification STRING, business_impact STRING, next_action STRING, safe_to_automate BOOLEAN, approval_note STRING') AS j
    FROM called
  )
  SELECT incident_id, evidence_hash, 'system.ai.gpt-6-2-sol' AS model,
         coalesce(j.summary, incident_type || ' on ' || entity || ': ' || evidence) AS summary,
         coalesce(j.likely_root_cause, 'See evidence; AI unavailable: ' || coalesce(resp.errorMessage, 'n/a')) AS likely_root_cause,
         coalesce(j.classification, classification) AS classification,
         coalesce(j.classification, classification) = classification AS agrees_with_rules,
         coalesce(j.business_impact, 'Affected records: ' || coalesce(CAST(affected_records AS STRING), 'n/a')) AS business_impact,
         coalesce(j.next_action, proposed_action) AS next_action,
         coalesce(j.safe_to_automate, NOT requires_approval) AND NOT requires_approval AS safe_to_automate,
         coalesce(j.approval_note, CASE WHEN requires_approval THEN 'Approval required before execution' ELSE 'No approval needed' END) AS approval_note,
         CASE WHEN j.summary IS NULL THEN 'RULE_FALLBACK' ELSE 'AI' END AS source, current_timestamp() AS generated_at
  FROM parsed
) s ON t.incident_id = s.incident_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- Executive summary for the latest run (one model call)
CREATE TABLE IF NOT EXISTS gold_ai_run_summary (run_key STRING, summary STRING, source STRING, generated_at TIMESTAMP);

MERGE INTO gold_ai_run_summary t
USING (
  WITH facts AS (
    SELECT (SELECT run_key FROM v_current_run) AS run_key, to_json(named_struct(
      'platform_cost_30d_usd', (SELECT round(sum(cost_usd), 0) FROM gold_run_cost WHERE run_date >= date_sub((SELECT max(run_date) FROM gold_run_cost), 29)),
      'identified_saving_30d_usd', (SELECT round(sum(est_saving_30d_usd), 0) FROM gold_optimisation_actions),
      'top_actions', (SELECT collect_list(named_struct('rank', action_rank, 'workload', workload_name, 'finding', finding, 'saving_usd', est_saving_30d_usd, 'target', target_config)) FROM gold_optimisation_actions WHERE action_rank <= 4),
      'dq_results', (SELECT collect_list(named_struct('rule', rule_id, 'dimension', dimension, 'status', status, 'failed', failed)) FROM dq_results WHERE run_key = (SELECT run_key FROM v_current_run)),
      'open_incidents', (SELECT collect_list(named_struct('type', incident_type, 'entity', entity, 'risk', risk_score, 'class', classification)) FROM ops_incidents WHERE status = 'OPEN'),
      'quarantined_records_this_run', (SELECT count(*) FROM silver_quarantine WHERE run_key = (SELECT run_key FROM v_current_run))
    )) AS f
  )
  SELECT run_key,
         coalesce(ai_query('system.ai.gpt-6-2-sol',
           concat('Write a 5-bullet operational and cost briefing for the head of data of an agriculture enterprise. ',
                  'Bullets: overall platform health, data-quality status, top incident and its business impact, top cost-saving actions with USD, next decision needed. ',
                  'Use ONLY these facts, keep USD numbers unchanged, plain text, max 120 words. FACTS: ', f), failOnError => false).result,
                  'AI unavailable. Facts: ' || f) AS summary,
         'AI' AS source, current_timestamp() AS generated_at
  FROM facts
) s ON t.run_key = s.run_key
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

INSERT INTO ops_run_log
SELECT (SELECT run_key FROM v_current_run), '05_ai', 'gold_ai_incident_briefs', 'SUCCEEDED', count(*), count_if(source = 'AI'), 0,
       'AI briefs=' || count_if(source = 'AI') || ' fallback=' || count_if(source = 'RULE_FALLBACK'), current_timestamp()
FROM gold_ai_incident_briefs;

UPDATE ctl_pipeline_runs SET status = 'SUCCEEDED', finished_at = current_timestamp() WHERE run_key = (SELECT run_key FROM v_current_run);
