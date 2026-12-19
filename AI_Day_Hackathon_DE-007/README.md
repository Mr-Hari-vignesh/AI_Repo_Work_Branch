# DE-007 | Lakehouse Cost and Performance Optimisation — Agriculture Edition

**Participant:** Hari Vignesh R · **Primary domain:** Data Engineering (55%) + Data Science, BI, Development
**Workspace:** `https://diggibyte.databricks.com` · catalog `hari_vignesh`, schema `de007`, warehouse `hari_vignesh`

## 1. Problem (customer view)
An agriculture enterprise runs crop, harvest, supply-chain, livestock and finance workloads on its lakehouse. Today:
- spend is rising and nobody can say **which workloads are expensive and what to change**;
- failures and data defects are found through spreadsheets and fragmented alerts, so teams **cannot tell a transient glitch from a source-data problem or an upstream dependency**;
- consumers do not know whether published data can be trusted.

**Goal:** a minimum viable platform that ingests the operational evidence, proves data quality, scores cost anomalies, recommends **measurable** optimisation actions, explains incidents with AI, and lets an engineer approve a **safe** action.

## 2. Assumptions (explicit)
- All data is **synthetic** (`src/gen_data.py`), shaped like a scheduler telemetry feed, a billing export and an ERP workload register.
- Price model (USD per DBU): jobs 0.15, all-purpose 0.55, serverless 0.35; classic DBU = nodes × hours × 4.
- "Now" for freshness = latest platform activity (`max(end_time)`), so results are reproducible on any date.
- Savings are 30-day estimates for prioritisation; realised savings must be measured after the change.
- Ground truth of the seeded issues (`data/ground_truth.csv`) is used **only** for evaluation, never by detection.

## 3. Architecture
![End-to-end solution](docs/solution_e2e.png)

```
 landing volume (raw files, kept as delivered)            /Volumes/hari_vignesh/de007/landing
   register/*.csv  (ERP workload register)
   telemetry/*.json (scheduler job-run telemetry, 1 file/day)
   billing/*.csv   (billing export, 1 file/day)
        │  COPY INTO (file-level idempotent, mergeSchema, all strings, _rescued_data, _source_file, _ingested_at)
 BRONZE   bronze_workload_register · bronze_job_runs · bronze_billing_usage
        │  watermark-based incremental · typed with try_cast · validation reasons · in-batch + cross-batch dedup
        │  MERGE on business key (idempotent)            rejects/duplicates ──► silver_quarantine (raw payload + reason)
 SILVER   silver_workload_register · silver_job_runs · silver_billing_usage
        │  metadata-driven DQ engine: ctl_dq_rules → CALL run_dq_checks() → dq_results
 GOLD     gold_run_cost · gold_workload_daily · gold_optimisation_actions
          gold_anomaly_scores + gold_model_evaluation (data science)
          ops_incidents (evidence, explainable risk score, proposed action, approval flag)
        │  ai_query(system.ai.gpt-6-2-sol, JSON schema, playbook-grounded, fallback)
 AI       gold_ai_incident_briefs · gold_ai_run_summary
        ▼
 AI/BI dashboard "Control tower"      Databricks App "Ops Console" (inspect → evidence → approve in SAFE TEST MODE)
 Orchestration: Job "DE-007 Agri Lakehouse Cost & Reliability Pipeline"
   ingest_bronze → build_silver → dq_checks → build_gold_and_score → ai_incident_briefs   (1 retry each, all steps idempotent)
 Audit: ctl_pipeline_runs (run status) · ops_run_log (structured step log) · ops_action_approvals (decisions) · v_record_lineage
```

## 4. Engineering design (the 55%)
| Requirement | How it is met |
|---|---|
| ≥ 2 formats / feeds | JSON telemetry, CSV billing, CSV ERP register |
| Persist raw evidence | Bronze keeps every delivered row as string + `_source_file`, `_file_modified_at`, `_ingested_at`, `_rescued_data`; landing files untouched |
| Incremental processing | `COPY INTO` skips loaded files; Silver reads only Bronze rows newer than `ctl_watermarks`; watermark advanced only after a successful commit |
| Retries / idempotency | COPY INTO (file level), MERGE on `run_id` / `usage_id` (row level), quarantine MERGE on hash; job tasks retry once. Proven by test T1 and by a real failed-then-repaired job run |
| No silent data loss | Every bronze row ends in Silver or `silver_quarantine` (reason, severity, raw JSON): reconciliation rule DQ07 + test T3 |
| Duplicates | in-batch (`row_number`) and already-loaded (hash compare) → quarantined as `DUPLICATE_*` |
| Late arrivals | accepted, flagged `is_late_arrival` (start date < file date) |
| Malformed values | `try_cast` + reason codes (`INVALID_NODE_COUNT`, `INVALID_DBU_VALUE`, `NEGATIVE_USAGE`, ...) |
| Evolving source | `mergeSchema` absorbs additive columns; schema rules DQ01/DQ02 flag drift against the contract in `ctl_source_config` |
| Metadata-driven | `ctl_source_config` (contracts, SLAs) and `ctl_dq_rules` (check SQL, thresholds, severity) executed by stored procedure `run_dq_checks()` with `EXECUTE IMMEDIATE`. A new rule = one INSERT, no code change |
| DQ dimensions | schema, completeness, uniqueness, freshness, reconciliation (8 rules) |
| Transient vs source vs dependency | `error_category` rules on run errors; freshness → DEPENDENCY; DQ → SOURCE_DATA; spend → COST |
| Run status & logs | `ctl_pipeline_runs`, `ops_run_log` (rows in/out/quarantined per step), job run history |
| Traceability | `v_record_lineage` and the app's *Trace a record* tab: landing file → bronze → quarantine events → silver → billing → gold |

## 5. Data science: cost anomaly score
- Feature: daily cost per workload; baseline = previous 28 days (≥ 7 days required).
- **Modified z-score** `z = 0.6745 × (cost − median) / MAD` (Iglewicz & Hoaglin), robust to the outliers it detects.
- Anomaly if `z > 3.5` **and** cost ≥ 1.5× baseline median (statistically *and* materially significant). `anomaly_score = min(100, 10·z)`.
- Supporting metrics shown with every anomaly: `cost_ratio`, `duration_ratio`, `data_volume_ratio` → e.g. runtime ×3.5 with flat data volume ⇒ code/config regression, not data growth.
- **Evaluation** (`gold_model_evaluation`) against seeded ground truth over 455 workload-days: precision 1.0, recall 1.0, next to a naive mean/stddev baseline. Without the materiality gate the robust model raised 1 false positive (a cheap workload at 1.24×); the gate removed it.
- Incident **risk score (0–100)** is additive and printed with every incident: severity/statistic points + business criticality × 10 + impact points.

## 6. AI usage (responsible)
| Where | Model / function | Grounding | Guardrails |
|---|---|---|---|
| Incident brief (summary, likely cause, classification, impact, next action, approval note) | `ai_query('system.ai.gpt-6-2-sol')` with JSON-schema output | incident evidence JSON from the run, risk breakdown, proposed action, ops playbook (`ref_ops_playbook`) | "use only these facts"; numbers come from SQL; `failOnError => false` + rule fallback; re-called only when evidence changes (cost control); AI class compared with rule class (`agrees_with_rules`) |
| Natural-language Q&A for business users | **Genie space** (also inside the Ops app, *Ask Genie* tab, via the Genie Conversation API on behalf of the user) `DE-007 Agri Lakehouse Cost & Reliability Genie` (+ *Ask Genie* on the published dashboard) | 9 curated Gold/Silver tables, column descriptions + synonyms, 4 verified example SQLs, join spec, instructions (USD, 30-day window, never invent savings) | answers are SQL on governed tables, shown with the generated query |
| Run briefing for the head of data | `ai_query` | KPI facts JSON (cost, savings, DQ, incidents) | USD numbers must stay unchanged |
| Actions | none | none | AI **recommends**, a human **approves**; destructive actions run only in **safe test mode** on a shallow clone |
| Build | AI coding assistant | none | generated code reviewed, executed and validated by me against the tests |

AI budget: ~10–20 model calls per full run (well inside the 40 USD budget).

### Business insights
View `v_chart_insights` (`src/06_insights.sql`, job task `chart_insights`) computes one plain-English takeaway per chart from the Gold tables (e.g. *Agronomy and Finance drive 64% of spend*). The app shows them live under every chart; the dashboard shows them as 💡 strips (refreshed when `build_dashboard.py` is rerun).

## 7. Setup & run
Prerequisites: Databricks CLI ≥ 0.25 with a profile for the workspace, `uv` (or Python 3.11) locally.
```powershell
uv run python src/gen_data.py                                   # 1. sample data: drop_01 baseline, drop_02 incident
foreach ($s in 'register','telemetry','billing') { databricks fs cp -r data/landing/drop_01_baseline/$s dbfs:/Volumes/hari_vignesh/de007/landing/$s }
databricks fs cp data/ground_truth.csv dbfs:/Volumes/hari_vignesh/de007/landing/reference/ground_truth.csv
src/run_sql.ps1 -Files src/00_setup.sql                         # 2. control tables, rules, DQ procedure (once)
databricks jobs run-now 1085054701817922                        # 3. happy path (or run 01..05 with run_sql.ps1)
# 4. fault injection: copy data/landing/drop_02_incident/{telemetry,billing}/* into the landing volume, run the job again
src/run_sql.ps1 -Files tests/test_evidence.sql                  # 5. test evidence -> docs/test_evidence.md
```
- Dashboard: `src/build_dashboard.py` → `src/dashboard.json`, deployed with `databricks lakeview create`.
- Genie: `genie/build_genie.py` → `genie/genie_agent.json`, created with `databricks genie create-space`.
- App: `app/` (Streamlit with custom theme `.streamlit/config.toml`, KPI cards and Plotly donut charts on the Overview tab on Databricks Apps; on-behalf-of-user auth with scopes `sql` and `dashboards.genie`; warehouse resource `sql-warehouse`), deployed with `databricks apps deploy`.

## 8. Sample data and injected faults
| Drop | Content |
|---|---|
| `drop_01_baseline` | 44 days, 12 workloads, ~2.3k runs. Realistic defects: 84 late arrivals, 5 duplicate rows, 4 malformed rows. Structural waste: over-scheduled IoT ingest, oversized ML cluster, full ERP reload, recon on all-purpose compute |
| `drop_02_incident` | schema change (new `photon_enabled`, `sku_region`), duplicate batch (re-delivered file), malformed billing (`12,5`, negative DBU), delayed partner feed (weather), failed dependency (fertilizer SFTP file missing), cost spike (crop-yield model ×3.5 runtime) |

## 9. Results
- **Happy path:** 2,293 bronze rows → 2,284 silver + 9 quarantined; 7/8 DQ rules pass, 1 WARN.
- **Fault run:** all 10 seeded issues detected (test T8); 57 records quarantined with reasons; reconciliation balanced (2,389 = 2,332 + 57).
- **Cost:** 30-day platform cost USD 1,728; measurable savings USD 1,019 per 30 days (59%): all-purpose → jobs compute (USD 319), right-size ML cluster 16 → 6 nodes (USD 308), trigger-based IoT schedule 24 → 4 runs/day (USD 214), incremental ERP load (USD 174).
- **Incidents:** 9 with evidence, explainable risk score and AI brief; top risk = crop-yield cost spike (100) and fertilizer dependency failure (90).
- **Tests:** 10/10 pass, see `docs/test_evidence.md`.

## Links (workspace)
- Dashboard (published, with Ask Genie): https://diggibyte.databricks.com/dashboardsv3/01f1fb6e40321d70a35231ea628f22fe/published?o=7474644116043573
- Genie space: https://diggibyte.databricks.com/genie/rooms/01f1fb724c831bf0ba50c8db43353418?o=7474644116043573
- Ops app (Databricks App): https://de007-agri-ops-hari-7474644116043573.aws.databricksapps.com/
- Job: https://diggibyte.databricks.com/jobs/1085054701817922?o=7474644116043573
- Deck: `docs/DE-007_Hari_Vignesh_Presentation_final.pptx` · Demo script: `docs/DEMO_SCRIPT.md` · Tests: `docs/test_evidence.md`

## 10. Limitations
- Synthetic, small data; a real deployment reads `system.lakeflow.*` and `system.billing.*` (not accessible in this workspace).
- One anomaly feature (daily cost), no seasonality; one seeded anomaly → the evaluation is indicative, not statistically strong.
- Approved actions run in safe test mode only (shallow clone / dry run); production execution would go through the owning team's change process.
- Warehouse-SQL implementation; at scale Bronze→Silver would move to Lakeflow declarative pipelines with expectations.

## 11. Next steps
Point Bronze at system tables, schedule hourly, SQL alerts on HIGH-risk incidents, write approved actions back to the Jobs API behind change control, seasonality-aware anomaly model, track realised vs estimated savings.








