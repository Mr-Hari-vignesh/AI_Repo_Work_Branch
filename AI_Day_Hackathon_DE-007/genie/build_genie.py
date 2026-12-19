"""Builds the DE-007 Genie space definition (genie/genie_agent.json).  Run: uv run python genie/build_genie.py"""
import json, os, uuid

HERE = os.path.dirname(os.path.abspath(__file__))
S = "hari_vignesh.de007"


def nid():
    return uuid.uuid4().hex


def cols(*items):
    out = []
    for c in items:
        e = {"column_name": c[0], "description": [c[1]]}
        if len(c) > 2 and c[2]:
            e["synonyms"] = c[2]
        if len(c) > 3 and c[3]:
            e["enable_entity_matching"] = True
            e["enable_format_assistance"] = True
        out.append(e)
    return sorted(out, key=lambda x: x["column_name"])


tables = [
    {"identifier": f"{S}.gold_run_cost", "description": ["One row per validated job run with its billed cost in USD (telemetry joined with billing and the ERP workload register)."],
     "column_configs": cols(("workload_name", "Name of the data workload / pipeline", ["pipeline", "job", "workload"], True),
                            ("business_domain", "Business area that owns the workload (Agronomy, Supply Chain, Finance, Sales & CRM, IoT & Field, Compliance)", ["domain", "department"], True),
                            ("cost_usd", "Billed compute cost of the run in USD", ["spend", "cost", "dollars"]),
                            ("run_date", "Date the run started", ["day", "date"]),
                            ("status", "SUCCESS or FAILED", ["outcome"], True),
                            ("error_category", "Failure class: TRANSIENT (infra, retry), SOURCE_DATA (bad source data), DEPENDENCY (upstream feed not ready)", ["failure type", "root cause class"], True),
                            ("is_late_arrival", "True when the run record arrived in a later telemetry file than its run date", ["late data"]))},
    {"identifier": f"{S}.gold_workload_daily", "description": ["Daily totals per workload: runs, failed runs, cost USD, average duration, CPU, nodes and data read."]},
    {"identifier": f"{S}.gold_anomaly_scores", "description": ["Daily cost anomaly score per workload. robust_z = 0.6745*(cost - 28-day median)/MAD; is_anomaly when robust_z > 3.5 and cost >= 1.5x baseline."],
     "column_configs": cols(("robust_z", "Modified z-score of the day's cost against the previous 28 days", ["anomaly score", "z score"]),
                            ("is_anomaly", "True when the day is a statistically and materially significant cost anomaly", ["spike", "anomaly"]),
                            ("excess_cost_usd", "Cost above the 28-day median baseline in USD", ["overspend", "excess"]),
                            ("cost_ratio", "Cost divided by baseline median"), ("duration_ratio", "Average runtime divided by baseline median"),
                            ("data_volume_ratio", "Data read divided by baseline median"))},
    {"identifier": f"{S}.gold_optimisation_actions", "description": ["Ranked optimisation actions with evidence, target configuration and estimated 30-day USD saving."],
     "column_configs": cols(("est_saving_30d_usd", "Estimated saving over 30 days in USD if the action is applied", ["saving", "savings", "potential saving"]),
                            ("finding", "Type of waste: OVER_SCHEDULED, OVERSIZED_CLUSTER, FULL_RELOAD, ALL_PURPOSE_COMPUTE, FAILURE_WASTE", ["issue", "waste type"], True),
                            ("priority", "HIGH, MEDIUM or LOW", None, True))},
    {"identifier": f"{S}.ops_incidents", "description": ["Exceptions detected by the pipeline with evidence JSON, explainable risk score (0-100), proposed action and approval status."],
     "column_configs": cols(("risk_score", "0-100 additive risk score; risk_explanation shows how it was built", ["risk", "severity score"]),
                            ("incident_type", "DATA_QUALITY, COST_ANOMALY or RUN_FAILURE", ["incident kind"], True),
                            ("classification", "TRANSIENT, SOURCE_DATA, DEPENDENCY or COST", ["root cause class"], True),
                            ("status", "OPEN, APPROVED_TEST_EXECUTED, REJECTED or AUTO_RESOLVED", None, True))},
    {"identifier": f"{S}.gold_ai_incident_briefs", "description": ["AI (GPT-6.2) incident explanation per incident, grounded in the incident evidence; join to ops_incidents on incident_id."]},
    {"identifier": f"{S}.dq_results", "description": ["Data-quality check results per pipeline run and rule (schema, completeness, uniqueness, freshness, reconciliation). status PASS / WARN / FAIL."]},
    {"identifier": f"{S}.silver_quarantine", "description": ["Records rejected or de-duplicated during Silver processing, with reason, source file and raw payload. Nothing is silently dropped."]},
    {"identifier": f"{S}.silver_workload_register", "description": ["ERP workload register: owner, business domain, criticality (1-3), schedule, source update frequency and freshness SLA."]},
]
tables = sorted(tables, key=lambda t: t["identifier"])

examples = [
    ("What did each business domain spend in the last 30 days?",
     f"SELECT business_domain, ROUND(SUM(cost_usd), 2) AS cost_usd FROM {S}.gold_run_cost WHERE run_date >= date_sub((SELECT max(run_date) FROM {S}.gold_run_cost), 29) GROUP BY business_domain ORDER BY cost_usd DESC"),
    ("Which optimisation actions save the most money?",
     f"SELECT action_rank, workload_name, finding, target_config, est_saving_30d_usd, freshness_risk FROM {S}.gold_optimisation_actions ORDER BY est_saving_30d_usd DESC"),
    ("Show open incidents with the AI explanation",
     f"SELECT i.risk_score, i.incident_type, i.classification, i.entity, b.summary, b.next_action FROM {S}.ops_incidents i LEFT JOIN {S}.gold_ai_incident_briefs b ON b.incident_id = i.incident_id WHERE i.status = 'OPEN' ORDER BY i.risk_score DESC"),
    ("Which records were quarantined in the latest run and why?",
     f"SELECT dataset, reason, COUNT(*) AS records FROM {S}.silver_quarantine WHERE run_key = (SELECT max(run_key) FROM {S}.silver_quarantine) GROUP BY dataset, reason ORDER BY records DESC"),
]

space = {
    "version": 2,
    "config": {"sample_questions": sorted([{"id": nid(), "question": [q]} for q in [
        "Which workloads cost the most this month?",
        "Which optimisation actions save the most money?",
        "Why did crop_yield_forecast_ml cost spike?",
        "Which data quality checks failed in the latest run?",
        "Show open incidents with the AI explanation",
    ]], key=lambda x: x["id"])},
    "data_sources": {"tables": tables},
    "instructions": {
        "text_instructions": [{"id": nid(), "content": [
            "You answer questions about lakehouse cost, data quality and incidents of an agriculture enterprise.",
            "All money is USD. 'This month' or 'last 30 days' means run_date >= date_sub(max(run_date), 29), because the data is synthetic and ends on its latest run date.",
            "The latest pipeline run is the max(run_key) in dq_results or silver_quarantine.",
            "For why-questions about incidents, join ops_incidents to gold_ai_incident_briefs on incident_id and show the evidence, risk_explanation and the AI summary.",
            "Never invent savings; use est_saving_30d_usd from gold_optimisation_actions.",
        ]}],
        "example_question_sqls": sorted([{"id": nid(), "question": [q], "sql": [s]} for q, s in examples], key=lambda x: x["id"]),
        "join_specs": [{"id": nid(), "left": {"identifier": f"{S}.ops_incidents", "alias": "ops_incidents"},
                        "right": {"identifier": f"{S}.gold_ai_incident_briefs", "alias": "gold_ai_incident_briefs"},
                        "sql": ["`ops_incidents`.`incident_id` = `gold_ai_incident_briefs`.`incident_id`", "--rt=FROM_RELATIONSHIP_TYPE_ONE_TO_ONE--"]}],
    },
}
json.dump(space, open(os.path.join(HERE, "genie_agent.json"), "w"), indent=1)
print("ok", len(tables), "tables")
