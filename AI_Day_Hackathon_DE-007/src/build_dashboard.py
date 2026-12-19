"""Generates the DE-007 AI/BI dashboard JSON.  Run: uv run python src/build_dashboard.py -> src/dashboard.json"""
import json, os

HERE = os.path.dirname(os.path.abspath(__file__))
LATEST = "(SELECT run_key FROM v_current_run)"

DATASETS = {
    "ds_kpi": ("KPIs", "SELECT "
        "(SELECT round(sum(cost_usd), 2) FROM gold_run_cost WHERE run_date >= date_sub((SELECT max(run_date) FROM gold_run_cost), 29)) AS platform_cost, "
        "(SELECT round(sum(est_saving_30d_usd), 2) FROM gold_optimisation_actions) AS saving, "
        f"(SELECT count_if(status IN ('FAIL', 'WARN')) FROM dq_results WHERE run_key = {LATEST}) AS dq_issues, "
        "(SELECT count(*) FROM silver_quarantine) AS quarantined, "
        "(SELECT count(*) FROM ops_incidents WHERE status = 'OPEN') AS open_incidents, "
        "(SELECT count_if(is_anomaly) FROM gold_anomaly_scores WHERE run_date = (SELECT max(run_date) FROM gold_anomaly_scores)) AS anomalies"),
    "ds_daily": ("Daily cost by domain",
        "SELECT run_date, business_domain, round(sum(cost_usd), 2) AS cost_usd FROM gold_run_cost GROUP BY ALL ORDER BY run_date"),
    "ds_actions": ("Optimisation actions",
        "SELECT action_rank, priority, workload_name, business_domain, owner, finding, evidence, target_config, cost_30d_usd, est_saving_30d_usd, freshness_risk "
        "FROM gold_optimisation_actions ORDER BY action_rank"),
    "ds_dq": ("Data quality (latest run)",
        f"SELECT rule_id, dimension, dataset, status, failed, total, details FROM dq_results WHERE run_key = {LATEST} ORDER BY rule_id"),
    "ds_trend": ("Cost vs robust baseline (anomalous workloads)",
        "SELECT run_date, workload_name, 'Actual cost' AS series, cost_usd AS value FROM gold_anomaly_scores "
        "WHERE workload_id IN (SELECT workload_id FROM gold_anomaly_scores WHERE is_anomaly) "
        "UNION ALL SELECT run_date, workload_name, '28-day median baseline', baseline_median_cost FROM gold_anomaly_scores "
        "WHERE workload_id IN (SELECT workload_id FROM gold_anomaly_scores WHERE is_anomaly) ORDER BY run_date"),
    "ds_incidents": ("Incidents with AI brief",
        "SELECT i.risk_score, i.incident_type, i.classification, i.entity, i.affected_dataset, i.affected_records, i.business_impact_usd, "
        "i.risk_explanation, b.summary AS ai_summary, b.likely_root_cause AS ai_root_cause, b.next_action AS ai_next_action, "
        "i.action_type, CASE WHEN i.requires_approval THEN 'Approval required' ELSE 'Auto' END AS approval, i.status, b.source AS ai_source "
        "FROM ops_incidents i LEFT JOIN gold_ai_incident_briefs b ON b.incident_id = i.incident_id ORDER BY i.status DESC, i.risk_score DESC"),
    "ds_quar": ("Quarantined records by reason",
        "SELECT dataset, reason, count(*) AS records FROM silver_quarantine GROUP BY ALL ORDER BY records DESC"),
    "ds_log": ("Pipeline run log",
        "SELECT l.run_key, l.step, l.dataset, l.status, l.rows_in, l.rows_out, l.rows_quarantined, l.message, l.logged_at "
        "FROM ops_run_log l ORDER BY l.logged_at DESC LIMIT 40"),
    "ds_eval": ("Anomaly model evaluation",
        "SELECT method, workload_days_scored, true_pos, false_pos, false_neg, precision, recall, f1 FROM gold_model_evaluation"),
    "ds_summary": ("AI run briefing", "SELECT summary FROM gold_ai_run_summary ORDER BY generated_at DESC LIMIT 1"),
    "ds_domain_share": ("Cost share by domain (30 days)",
        "SELECT business_domain, round(sum(cost_usd), 2) AS cost_usd FROM gold_run_cost "
        "WHERE run_date >= date_sub((SELECT max(run_date) FROM gold_run_cost), 29) GROUP BY ALL ORDER BY cost_usd DESC"),
    "ds_inc_class": ("Open incidents by root-cause class",
        "SELECT classification, count(*) AS incidents FROM ops_incidents WHERE status = 'OPEN' GROUP BY ALL"),
    "ds_dq_status": ("DQ checks by status (latest run)",
        f"SELECT status, count(*) AS checks FROM dq_results WHERE run_key = {LATEST} GROUP BY ALL"),
}

USD = {"type": "number-currency", "currencyCode": "USD", "abbreviation": "compact", "decimalPlaces": {"type": "max", "places": 1}}
INT = {"type": "number-plain", "decimalPlaces": {"type": "max", "places": 0}}


def ds(n):
    return {"name": n, "displayName": DATASETS[n][0], "queryLines": [DATASETS[n][1]]}


def pos(x, y, w, h):
    return {"x": x, "y": y, "width": w, "height": h}


def text(name, lines, p):
    return {"widget": {"name": name, "multilineTextboxSpec": {"lines": lines}}, "position": p}


def counter(name, title, field, fmt, x):
    return {"widget": {"name": name,
        "queries": [{"name": "main_query", "query": {"datasetName": "ds_kpi", "fields": [{"name": field, "expression": f"`{field}`"}], "disaggregated": True}}],
        "spec": {"version": 2, "widgetType": "counter", "encodings": {"value": {"fieldName": field, "displayName": title, "format": fmt}},
                 "frame": {"title": title, "showTitle": True}}}, "position": pos(x, 2, 2, 3)}


def table(name, dsn, cols, title, p, fmts=None):
    fmts = fmts or {}
    return {"widget": {"name": name,
        "queries": [{"name": "main_query", "query": {"datasetName": dsn, "fields": [{"name": c, "expression": f"`{c}`"} for c, _ in cols], "disaggregated": True}}],
        "spec": {"version": 2, "widgetType": "table", "encodings": {"columns": [
            dict({"fieldName": c, "displayName": d}, **({"format": fmts[c]} if c in fmts else {})) for c, d in cols]},
            "frame": {"title": title, "showTitle": True}}}, "position": p}


def bar(name, dsn, x, y, color, title, p, horizontal=False, colors=None):
    fields = [{"name": x[0], "expression": f"`{x[0]}`"}, {"name": f"sum({y[0]})", "expression": f"SUM(`{y[0]}`)"}]
    if color:
        fields.append({"name": color[0], "expression": f"`{color[0]}`"})
    xe = {"fieldName": x[0], "scale": {"type": x[2]}, "displayName": x[1]}
    ye = {"fieldName": f"sum({y[0]})", "scale": {"type": "quantitative"}, "displayName": y[1]}
    enc = {"x": ye, "y": dict(xe, scale={"type": "categorical", "sort": {"by": "value"}})} if horizontal else {"x": xe, "y": ye}
    if color:
        sc = {"type": "categorical"}
        if colors:
            sc["mappings"] = [{"value": k, "color": v} for k, v in colors.items()]
        enc["color"] = {"fieldName": color[0], "scale": sc, "displayName": color[1]}
    return {"widget": {"name": name,
        "queries": [{"name": "main_query", "query": {"datasetName": dsn, "fields": fields, "disaggregated": False}}],
        "spec": {"version": 3, "widgetType": "bar", "encodings": enc, "frame": {"title": title, "showTitle": True}}}, "position": p}


def pie(name, dsn, cat, val, title, p, colors=None):
    sc = {"type": "categorical"}
    if colors:
        sc["mappings"] = [{"value": k, "color": v} for k, v in colors.items()]
    return {"widget": {"name": name,
        "queries": [{"name": "main_query", "query": {"datasetName": dsn, "fields": [
            {"name": cat, "expression": f"`{cat}`"}, {"name": f"sum({val})", "expression": f"SUM(`{val}`)"}], "disaggregated": False}}],
        "spec": {"version": 3, "widgetType": "pie", "encodings": {
            "angle": {"fieldName": f"sum({val})", "scale": {"type": "quantitative"}, "displayName": {"cost_usd": "Cost (USD)", "incidents": "Incidents", "checks": "Checks"}.get(val, val)},
            "color": {"fieldName": cat, "scale": sc, "displayName": {"business_domain": "Domain", "classification": "Root cause", "status": "Status"}.get(cat, cat)},
            "label": {"show": True}},
            "frame": {"title": title, "showTitle": True}}}, "position": p}

layout = [
    text("header", ["# Agri Lakehouse \u2014 Cost & Reliability Control Tower (DE-007)\n",
        "Scheduler telemetry (JSON), billing export (CSV) and the ERP workload register flow through **Bronze \u2192 Silver \u2192 Gold** with "
        "metadata-driven data-quality rules and quarantine. A **robust z-score** scores daily cost anomalies, rules size measurable savings, and "
        "**GPT-6.2 explains every incident from the run evidence**. Destructive actions need approval in the Ops app and run in safe test mode."], pos(0, 0, 12, 2)),
    counter("kpi-cost", "Platform cost (30 days)", "platform_cost", USD, 0),
    counter("kpi-saving", "Saving identified (30 days)", "saving", USD, 2),
    counter("kpi-dq", "DQ checks failing (latest run)", "dq_issues", INT, 4),
    counter("kpi-quar", "Records quarantined", "quarantined", INT, 6),
    counter("kpi-inc", "Open incidents", "open_incidents", INT, 8),
    counter("kpi-anom", "Cost anomalies (latest day)", "anomalies", INT, 10),
    bar("daily-cost", "ds_daily", ("run_date", "Day", "temporal"), ("cost_usd", "Cost (USD)"), ("business_domain", "Domain"),
        "Daily compute cost by business domain", pos(0, 5, 8, 6)),
    bar("saving-by-action", "ds_actions", ("workload_name", "Workload", "categorical"), ("est_saving_30d_usd", "Saving USD (30 days)"),
        ("priority", "Priority"), "Measurable saving per optimisation action", pos(8, 5, 4, 6), horizontal=True,
        colors={"HIGH": "#00A86B", "MEDIUM": "#FF8F00", "LOW": "#90A4AE"}),
    table("incidents", "ds_incidents", [("risk_score", "Risk"), ("incident_type", "Type"), ("classification", "Class"), ("entity", "Entity"),
        ("affected_dataset", "Affected dataset"), ("affected_records", "Records"), ("business_impact_usd", "Impact USD"),
        ("ai_summary", "AI summary"), ("ai_root_cause", "AI likely cause"), ("ai_next_action", "AI next action"), ("action_type", "Proposed action"),
        ("approval", "Approval"), ("status", "Status"), ("risk_explanation", "How the risk score was built"), ("ai_source", "Source")],
        "Incidents \u2014 evidence, explainable risk score and AI incident brief", pos(0, 11, 12, 7), {"business_impact_usd": USD}),
    table("dq", "ds_dq", [("rule_id", "Rule"), ("dimension", "Dimension"), ("dataset", "Dataset"), ("status", "Status"),
        ("failed", "Failed"), ("total", "Total"), ("details", "Details")], "Data-quality results (metadata-driven rules, latest run)", pos(0, 18, 7, 7)),
    bar("quarantine", "ds_quar", ("reason", "Reason", "categorical"), ("records", "Records"), ("dataset", "Dataset"),
        "Affected records in quarantine (nothing silently dropped)", pos(7, 18, 5, 7), horizontal=True),
    {"widget": {"name": "anomaly-trend",
        "queries": [{"name": "main_query", "query": {"datasetName": "ds_trend", "fields": [
            {"name": "run_date", "expression": "`run_date`"}, {"name": "series", "expression": "`series`"},
            {"name": "sum(value)", "expression": "SUM(`value`)"}], "disaggregated": False}}],
        "spec": {"version": 3, "widgetType": "line", "encodings": {
            "x": {"fieldName": "run_date", "scale": {"type": "temporal"}, "displayName": "Day"},
            "y": {"fieldName": "sum(value)", "scale": {"type": "quantitative"}, "displayName": "Daily cost (USD)"},
            "color": {"fieldName": "series", "scale": {"type": "categorical", "mappings": [
                {"value": "Actual cost", "color": "#C62828"}, {"value": "28-day median baseline", "color": "#2E7D32"}]}, "displayName": "Series"}},
            "frame": {"title": "Anomalous workload: actual daily cost vs robust baseline", "showTitle": True}}},
        "position": pos(0, 25, 7, 6)},
    table("evaluation", "ds_eval", [("method", "Method"), ("workload_days_scored", "Days scored"), ("true_pos", "TP"), ("false_pos", "FP"),
        ("false_neg", "FN"), ("precision", "Precision"), ("recall", "Recall"), ("f1", "F1")],
        "Anomaly model evaluation vs seeded ground truth", pos(7, 25, 5, 3)),
    table("summary", "ds_summary", [("summary", "AI briefing")], "AI run briefing (grounded in Gold tables)", pos(7, 28, 5, 3)),
    table("actions", "ds_actions", [("action_rank", "#"), ("priority", "Priority"), ("workload_name", "Workload"), ("owner", "Owner"),
        ("finding", "Finding"), ("evidence", "Evidence"), ("target_config", "Target configuration"), ("cost_30d_usd", "Cost 30d"),
        ("est_saving_30d_usd", "Saving 30d"), ("freshness_risk", "Freshness risk")],
        "Optimisation actions (explainable rules)", pos(0, 31, 12, 5), {"cost_30d_usd": USD, "est_saving_30d_usd": USD}),
    table("runlog", "ds_log", [("run_key", "Run"), ("step", "Step"), ("dataset", "Dataset"), ("status", "Status"), ("rows_in", "Rows in"),
        ("rows_out", "Rows out"), ("rows_quarantined", "Quarantined"), ("message", "Message"), ("logged_at", "Logged at")],
        "Structured pipeline run log", pos(0, 36, 12, 6)),
]

for item in layout:
    if item["position"]["y"] >= 5:
        item["position"]["y"] += 6
layout += [
    pie("pie-domain", "ds_domain_share", "business_domain", "cost_usd", "Where the money goes: cost share by domain (30 days)", pos(0, 5, 4, 6)),
    pie("pie-incidents", "ds_inc_class", "classification", "incidents", "Open incidents by root cause", pos(4, 5, 4, 6),
        {"COST": "#E53935", "DEPENDENCY": "#FF8F00", "SOURCE_DATA": "#8E24AA", "TRANSIENT": "#1E88E5"}),
    pie("pie-dq", "ds_dq_status", "status", "checks", "Data-quality checks (latest run)", pos(8, 5, 4, 6),
        {"PASS": "#00A86B", "WARN": "#FDD835", "FAIL": "#E53935"}),
]
# Data-driven "so what" strip under each chart/table (text from view v_chart_insights, exported to insights.json)
INSIGHTS = json.load(open(os.path.join(HERE, "insights.json"), encoding="utf-8-sig")) if os.path.exists(os.path.join(HERE, "insights.json")) else {}
extra = []
for item in layout:
    wname = item["widget"]["name"]
    ps = item["position"]
    if wname in INSIGHTS and ps["height"] >= 5:
        ps["height"] -= 1
        extra.append(text(f"ins-{wname}", [f"💡 **Insight:** {INSIGHTS[wname]}"], pos(ps["x"], ps["y"] + ps["height"], ps["width"], 1)))
    elif wname in INSIGHTS:
        item["widget"]["spec"]["frame"].update({"showDescription": True, "description": "💡 " + INSIGHTS[wname]})
layout += extra
dash = {
    "datasets": [ds(n) for n in DATASETS],
    "pages": [{"name": "control_tower", "displayName": "Control tower", "pageType": "PAGE_TYPE_CANVAS", "layoutVersion": "GRID_V1", "layout": layout}],
    "uiSettings": {"genieSpace": {"isEnabled": True, "overrideId": "01f1fb724c831bf0ba50c8db43353418", "enablementMode": "ENABLED"}, "theme": {
        "canvasBackgroundColor": {"light": "#0F3B2E", "dark": "#0B1F18"},
        "widgetBackgroundColor": {"light": "#FFFFFF", "dark": "#132A22"},
        "fontColor": {"light": "#12372A", "dark": "#E8F5E9"},
        "selectionColor": {"light": "#FF8F00", "dark": "#FFB300"},
        "visualizationColors": ["#00A86B", "#FF8F00", "#1E88E5", "#E53935", "#8E24AA", "#FDD835", "#00ACC1", "#6D4C41"],
        "widgetHeaderAlignment": "LEFT"}},
}
json.dump(dash, open(os.path.join(HERE, "dashboard.json"), "w"), indent=1)
open(os.path.join(HERE, "dataset_queries.sql"), "w").write(";\n".join(v[1] for v in DATASETS.values()) + ";\n")
print("ok", len(layout), "widgets")


