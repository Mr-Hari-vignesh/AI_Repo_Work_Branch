"""DE-007 Ops Console: inspect an exception, view its evidence, approve or reject a safe action.


Runs as a Databricks App. Reads/writes Unity Catalog tables through the SQL warehouse bound as the

app resource `sql-warehouse`. Approved actions execute in SAFE TEST MODE only: destructive changes are

applied to a shallow clone (sandbox_*), production tables are never modified from the app.

"""

import json

import os

import time

import uuid


import pandas as pd
import plotly.express as px

import streamlit as st

from databricks.sdk import WorkspaceClient

from databricks.sdk.service.sql import StatementParameterListItem, StatementState


CATALOG, SCHEMA = "hari_vignesh", "de007"

WAREHOUSE = os.getenv("DATABRICKS_WAREHOUSE_ID", "53ec8553d4e9b911")
GENIE_SPACE = os.getenv("GENIE_SPACE_ID", "01f1fb724c831bf0ba50c8db43353418")

st.set_page_config(page_title="DE-007 Agri Lakehouse Ops Console", page_icon="🌾", layout="wide")


st.markdown("""
<style>
.stApp {background: linear-gradient(180deg, #E8F5EE 0%, #F6FAF7 40%, #FFFFFF 100%);}
.hero {background: #0F2A20; border-radius: 18px;
       padding: 22px 28px; color: white; box-shadow: 0 8px 24px rgba(15,59,46,.25); margin-bottom: 14px;}
.hero h1 {color: white; font-size: 30px; margin: 0 0 6px 0; padding: 0;}
.hero p {color: #F1FFF7; margin: 0; font-size: 15px;}
.kpi {border-radius: 16px; padding: 16px 18px; color: white; box-shadow: 0 6px 18px rgba(0,0,0,.12); min-height: 118px;}
.kpi .lbl {font-size: 13px; opacity: .9; text-transform: uppercase; letter-spacing: .5px;}
.kpi .val {font-size: 28px; font-weight: 800; margin-top: 6px; line-height: 1.1;}
.kpi .sub {font-size: 12px; opacity: .9;}
.kpi {background: #0F2A20;} .k1 {border-top: 4px solid #00A86B;} .k2 {border-top: 4px solid #FF8F00;}
.k3 {border-top: 4px solid #E53935;} .k4 {border-top: 4px solid #1E88E5;}
.k5 {border-top: 4px solid #8E24AA;}
.insight {background: #FFF8E1; border-left: 5px solid #FF8F00; border-radius: 10px; padding: 10px 14px; margin: -6px 0 18px 0; color: #4E342E; font-size: 14px; box-shadow: 0 2px 8px rgba(0,0,0,.05);}
.stTabs [data-baseweb="tab-list"] {gap: 6px;}
.stTabs [data-baseweb="tab"] {background: #FFFFFF; border-radius: 10px 10px 0 0; padding: 8px 16px; border: 1px solid #D7EBDF;}
.stTabs [aria-selected="true"] {background: #00A86B !important; color: white !important;}
div[data-testid="stDataFrame"] {border-radius: 12px; overflow: hidden; box-shadow: 0 2px 10px rgba(0,0,0,.06);}
</style>
""", unsafe_allow_html=True)
PALETTE = ["#00A86B", "#FF8F00", "#1E88E5", "#E53935", "#8E24AA", "#FDD835", "#00ACC1", "#6D4C41"]



def insight(chart_id: str) -> None:
    txt = INS.get(chart_id)
    if txt:
        st.markdown(f'<div class="insight">💡 <b>Insight:</b> {txt}</div>', unsafe_allow_html=True)


def donut(df, names, values, title, colors=None):
    fig = px.pie(df, names=names, values=values, hole=0.55, title=title,
                 color=names, color_discrete_map=colors or {}, color_discrete_sequence=PALETTE)
    fig.update_traces(textposition="inside", textinfo="percent", insidetextfont=dict(color="white", size=13), marker=dict(line=dict(color="white", width=2)))
    fig.update_layout(height=360, margin=dict(t=50, b=10, l=10, r=10), showlegend=True,
                      legend=dict(orientation="v", x=1.0, y=0.5, font=dict(size=12)),
                      paper_bgcolor="rgba(0,0,0,0)", title_font=dict(size=16, color="#12372A"))
    return fig


def client() -> WorkspaceClient:

    # On-behalf-of-user: queries and Genie run with the signed-in user's permissions (app scopes "sql", "dashboards.genie").

    token = st.context.headers.get("X-Forwarded-Access-Token")

    if token:

        host = os.environ.get("DATABRICKS_HOST", "")

        host = host if host.startswith("http") else f"https://{host}"

        return WorkspaceClient(host=host, token=token, auth_type="pat")

    return WorkspaceClient()


w = client()


def sql(statement: str, params: dict | None = None) -> pd.DataFrame:

    p = [StatementParameterListItem(name=k, value=str(v)) for k, v in (params or {}).items()]

    r = w.statement_execution.execute_statement(statement=statement, warehouse_id=WAREHOUSE, catalog=CATALOG, schema=SCHEMA,

                                                parameters=p or None, wait_timeout="50s")

    while r.status.state in (StatementState.PENDING, StatementState.RUNNING):

        r = w.statement_execution.get_statement(r.statement_id)

    if r.status.state != StatementState.SUCCEEDED:

        raise RuntimeError(r.status.error.message if r.status.error else str(r.status.state))

    if not r.manifest or not r.manifest.schema or not r.manifest.schema.columns:

        return pd.DataFrame()

    cols = [c.name for c in r.manifest.schema.columns]

    rows = (r.result.data_array or []) if r.result else []

    return pd.DataFrame(rows, columns=cols)


def user() -> str:

    try:

        return st.context.headers.get("X-Forwarded-Email") or "app-user"

    except Exception:

        return "app-user"


def run_safe_action(action_type: str, incident_run_key: str) -> str:

    if action_type == "PURGE_DUPLICATE_BATCH":

        before = int(sql("SELECT count(*) FROM bronze_job_runs").iloc[0, 0])

        sql("CREATE OR REPLACE TABLE sandbox_bronze_job_runs SHALLOW CLONE bronze_job_runs")

        sql("DELETE FROM sandbox_bronze_job_runs WHERE _source_file IN (SELECT DISTINCT source_file FROM silver_quarantine "

            "WHERE dataset = 'job_telemetry' AND reason = 'DUPLICATE_IN_BATCH' AND run_key = :rk)", {"rk": incident_run_key})

        after = int(sql("SELECT count(*) FROM sandbox_bronze_job_runs").iloc[0, 0])

        return (f"TEST MODE: duplicate batch purged in sandbox_bronze_job_runs ({before} -> {after} rows, {before - after} removed). "

                "Production Bronze unchanged; Silver was already correct via MERGE.")

    if action_type == "REPROCESS_QUARANTINE":

        sql("CREATE OR REPLACE TABLE sandbox_silver_quarantine SHALLOW CLONE silver_quarantine")

        sql("UPDATE sandbox_silver_quarantine SET resolution_status = 'SENT_TO_SOURCE_OWNER' "

            "WHERE reason NOT LIKE 'DUPLICATE%' AND resolution_status = 'OPEN' AND run_key = :rk", {"rk": incident_run_key})

        n = sql("SELECT count(*) FROM sandbox_silver_quarantine WHERE resolution_status = 'SENT_TO_SOURCE_OWNER'").iloc[0, 0]

        return f"TEST MODE: {n} quarantined record(s) marked SENT_TO_SOURCE_OWNER in sandbox_silver_quarantine. Production unchanged."

    return f"TEST MODE: '{action_type}' simulated as a dry run (no data or job changed). Plan recorded for the owner."


def genie_ask(question: str, conversation_id: str | None) -> dict:

    """Genie Conversation API on behalf of the signed-in user (app scope "dashboards.genie")."""
    try:
        return _genie_ask(w, question, conversation_id)
    except Exception as e:
        if "scope" in str(e).lower():
            return {"conversation_id": conversation_id, "error": "Your app session was created before Genie access was added. "
                    "Open /.auth/logout on this app, click Authorize, and ask again."}
        raise


def _genie_ask(w: WorkspaceClient, question: str, conversation_id: str | None) -> dict:
    """Start or continue a conversation, poll until done, fetch the query result."""
    base = f"/api/2.0/genie/spaces/{GENIE_SPACE}"

    if conversation_id:

        m = w.api_client.do("POST", f"{base}/conversations/{conversation_id}/messages", body={"content": question})

        cid, mid = conversation_id, m["id"]

    else:

        m = w.api_client.do("POST", f"{base}/start-conversation", body={"content": question})

        cid, mid = m["conversation_id"], m["message_id"]

    for _ in range(90):

        msg = w.api_client.do("GET", f"{base}/conversations/{cid}/messages/{mid}")

        if msg.get("status") in ("COMPLETED", "FAILED", "CANCELLED", "QUERY_RESULT_EXPIRED"):

            break

        time.sleep(2)

    out = {"conversation_id": cid, "status": msg.get("status"), "text": None, "sql": None, "description": None, "df": None,

           "error": (msg.get("error") or {}).get("error")}

    for a in msg.get("attachments") or []:

        if a.get("text"):

            out["text"] = a["text"].get("content")

        if a.get("query"):

            out["sql"], out["description"] = a["query"].get("query"), a["query"].get("description")

            r = w.api_client.do("GET", f"{base}/conversations/{cid}/messages/{mid}/attachments/{a['attachment_id']}/query-result")

            sr = r.get("statement_response") or {}

            cols = [c["name"] for c in ((sr.get("manifest") or {}).get("schema") or {}).get("columns", [])]

            rows = (sr.get("result") or {}).get("data_array") or []

            out["df"] = pd.DataFrame(rows, columns=cols) if cols else None

    return out


st.markdown("""<div class="hero"><h1>🌾 Agri Lakehouse Ops Console</h1>
<p>DE-007 · Cost & reliability control tower · inspect exceptions, read the evidence and AI brief, ask Genie,
and approve safe actions (<b>safe test mode</b>: sandbox clones only, production never changed from this app).</p></div>""",
            unsafe_allow_html=True)

k = sql("SELECT (SELECT run_key FROM ctl_pipeline_runs ORDER BY started_at DESC LIMIT 1) AS run_key, "
        "(SELECT status FROM ctl_pipeline_runs ORDER BY started_at DESC LIMIT 1) AS run_status, "
        "(SELECT round(sum(cost_usd)) FROM gold_run_cost WHERE run_date >= date_sub((SELECT max(run_date) FROM gold_run_cost), 29)) AS cost, "
        "(SELECT round(sum(est_saving_30d_usd)) FROM gold_optimisation_actions) AS saving, "
        "(SELECT count(*) FROM ops_incidents WHERE status = 'OPEN') AS open_inc, "
        "(SELECT count(*) FROM silver_quarantine) AS quarantined")
if not k.empty:
    r0 = k.iloc[0]
    cards = [("k1", "Platform cost · 30 days", f"${float(r0.cost):,.0f}", "billed compute"),
             ("k2", "Savings identified", f"${float(r0.saving):,.0f}", f"{100 * float(r0.saving) / float(r0.cost):.0f}% of spend"),
             ("k3", "Open incidents", r0.open_inc, "need a decision"),
             ("k4", "Records quarantined", r0.quarantined, "nothing silently lost"),
             ("k5", "Latest run", "✅ OK" if r0.run_status == "SUCCEEDED" else f"⚠️ {r0.run_status}", r0.run_key)]
    for col, (cls, lbl, val, sub) in zip(st.columns(5), cards):
        col.markdown(f'<div class="kpi {cls}"><div class="lbl">{lbl}</div><div class="val">{val}</div><div class="sub">{sub}</div></div>',
                     unsafe_allow_html=True)
st.write("")

tab0, tab1, tab_genie, tab2, tab3 = st.tabs(["📊 Overview", "🚨 Incidents & approval", "💬 Ask Genie", "🔎 Trace a record", "🧾 Run log & audit"])

with tab0:
    INS = dict(sql("SELECT chart_id, insight FROM v_chart_insights").values.tolist())
    a, b = st.columns(2)
    dom = sql("SELECT business_domain, cast(sum(cost_usd) AS DOUBLE) AS cost_usd FROM gold_run_cost "
              "WHERE run_date >= date_sub((SELECT max(run_date) FROM gold_run_cost), 29) GROUP BY ALL")
    a.plotly_chart(donut(dom.astype({"cost_usd": float}), "business_domain", "cost_usd", "Where the money goes (cost by domain, 30 days)"), use_container_width=True)
    with a:
        insight("pie-domain")
    sav = sql("SELECT workload_name, cast(est_saving_30d_usd AS DOUBLE) AS saving FROM gold_optimisation_actions WHERE est_saving_30d_usd > 10")
    b.plotly_chart(donut(sav.astype({"saving": float}), "workload_name", "saving", "Savings opportunity by workload (USD / 30 days)"), use_container_width=True)
    with b:
        insight("saving-by-action")
    c, d = st.columns(2)
    inc = sql("SELECT classification, count(*) AS incidents FROM ops_incidents WHERE status = 'OPEN' GROUP BY ALL")
    c.plotly_chart(donut(inc.astype({"incidents": int}), "classification", "incidents", "Open incidents by root cause",
                         {"COST": "#E53935", "DEPENDENCY": "#FF8F00", "SOURCE_DATA": "#8E24AA", "TRANSIENT": "#1E88E5"}), use_container_width=True)
    with c:
        insight("pie-incidents")
    dq = sql("SELECT status, count(*) AS checks FROM dq_results WHERE run_key = (SELECT run_key FROM v_current_run) GROUP BY ALL")
    d.plotly_chart(donut(dq.astype({"checks": int}), "status", "checks", "Data-quality checks (latest run)",
                         {"PASS": "#00A86B", "WARN": "#FDD835", "FAIL": "#E53935"}), use_container_width=True)
    with d:
        insight("pie-dq")
    st.markdown("#### Optimisation actions")
    st.dataframe(sql("SELECT action_rank AS rank, priority, workload_name, finding, target_config, est_saving_30d_usd AS saving_usd_30d, freshness_risk "
                     "FROM gold_optimisation_actions ORDER BY action_rank"), use_container_width=True, hide_index=True)
    insight("actions")



with tab1:

    inc = sql("SELECT i.incident_id, i.detected_run_key, i.risk_score, i.incident_type, i.classification, i.entity, i.affected_dataset, "

              "i.affected_records, i.business_impact_usd, i.risk_explanation, i.evidence, i.proposed_action, i.action_type, i.status, "

              "b.summary, b.likely_root_cause, b.business_impact, b.next_action, b.approval_note, b.source AS ai_source "

              "FROM ops_incidents i LEFT JOIN gold_ai_incident_briefs b ON b.incident_id = i.incident_id "

              "ORDER BY CASE WHEN i.status = 'OPEN' THEN 0 ELSE 1 END, cast(i.risk_score AS DOUBLE) DESC")

    if inc.empty:

        st.success("No incidents.")

    else:

        st.dataframe(inc[["risk_score", "incident_type", "classification", "entity", "affected_records", "action_type", "status"]],

                     use_container_width=True, hide_index=True)
        insight("incidents")

        labels = [f"[{r.status}] risk {r.risk_score} | {r.incident_type} | {r.entity}" for r in inc.itertuples()]

        sel = st.selectbox("Select an incident", range(len(labels)), format_func=lambda i: labels[i])

        it = inc.iloc[sel]

        left, right = st.columns(2)

        with left:

            st.subheader("Evidence (from the pipeline run)")

            st.json(json.loads(it.evidence))

            st.markdown(f"**Risk score {it.risk_score}/100** = {it.risk_explanation}")

            st.markdown(f"**Affected dataset:** `{it.affected_dataset}` · **records:** {it.affected_records} · "

                        f"**impact USD:** {it.business_impact_usd if pd.notna(it.business_impact_usd) else 'n/a'}")

        with right:

            st.subheader(f"AI incident brief ({it.ai_source or 'pending'})")

            st.markdown(f"**Summary:** {it.summary}\n\n**Likely root cause:** {it.likely_root_cause}\n\n"

                        f"**Business impact:** {it.business_impact}\n\n**Next action:** {it.next_action}\n\n**Approval note:** {it.approval_note}")

            st.info(f"Proposed action: **{it.action_type}** — {it.proposed_action}")


        st.subheader("Affected records")

        if it.incident_type == "DATA_QUALITY":

            st.dataframe(sql("SELECT dataset, record_key, reason, regexp_extract(source_file, '[^/]+$', 0) AS source_file, raw_record "

                             "FROM silver_quarantine WHERE run_key = :rk ORDER BY reason LIMIT 200", {"rk": it.detected_run_key}),

                         use_container_width=True, hide_index=True)

        elif it.incident_type == "COST_ANOMALY":

            trend = sql("SELECT run_date, cast(cost_usd AS DOUBLE) AS actual_cost, cast(baseline_median_cost AS DOUBLE) AS baseline_median "

                        "FROM gold_anomaly_scores WHERE workload_name = :e ORDER BY run_date", {"e": it.entity})

            st.line_chart(trend.set_index("run_date"))

        else:

            st.dataframe(sql("SELECT run_id, run_date, status, error_category, error_message, cost_usd FROM gold_run_cost "

                             "WHERE workload_name = :e AND status = 'FAILED' ORDER BY start_time DESC LIMIT 50", {"e": it.entity}),

                         use_container_width=True, hide_index=True)


        st.subheader("Decision")

        comment = st.text_input("Comment for the audit trail", key=f"c_{it.incident_id}")

        if it.status != "OPEN":

            st.warning(f"Already decided: {it.status}")

        else:

            b1, b2 = st.columns(2)

            if b1.button("✅ Approve & execute in SAFE TEST MODE", type="primary"):

                result = run_safe_action(it.action_type, it.detected_run_key)

                sql("INSERT INTO ops_action_approvals VALUES (:a, :i, :t, 'APPROVED', :u, current_timestamp(), 'SAFE_TEST_MODE', :r, :c)",

                    {"a": str(uuid.uuid4()), "i": it.incident_id, "t": it.action_type, "u": user(), "r": result, "c": comment})

                sql("UPDATE ops_incidents SET status = 'APPROVED_TEST_EXECUTED' WHERE incident_id = :i", {"i": it.incident_id})

                st.success(result)

            if b2.button("❌ Reject"):

                sql("INSERT INTO ops_action_approvals VALUES (:a, :i, :t, 'REJECTED', :u, current_timestamp(), 'NONE', 'Not executed', :c)",

                    {"a": str(uuid.uuid4()), "i": it.incident_id, "t": it.action_type, "u": user(), "c": comment})

                sql("UPDATE ops_incidents SET status = 'REJECTED' WHERE incident_id = :i", {"i": it.incident_id})

                st.warning("Rejected and recorded in the audit trail.")


with tab_genie:

    st.subheader("Ask Genie about cost, savings, data quality and incidents")

    st.caption("Natural-language questions answered by the DE-007 Genie space with SQL on the governed Gold tables. "

               "The generated SQL is shown with every answer.")

    if "genie_cid" not in st.session_state:

        st.session_state.genie_cid, st.session_state.genie_hist = None, []

    samples = ["Which optimisation actions save the most money?", "Why did crop_yield_forecast_ml cost spike?",

               "Which data quality checks failed in the latest run?", "Which business domain spent the most in the last 30 days?"]

    cols_s = st.columns(len(samples))

    picked = None

    for i, q in enumerate(samples):

        if cols_s[i].button(q, key=f"gs{i}"):

            picked = q

    for h in st.session_state.genie_hist:

        with st.chat_message("user"):

            st.write(h["q"])

        with st.chat_message("assistant"):

            if h.get("error"):

                st.error(h["error"])

            if h.get("text"):

                st.markdown(h["text"])

            if h.get("description"):

                st.markdown(h["description"])

            if h.get("df") is not None:

                st.dataframe(h["df"], use_container_width=True, hide_index=True)

            if h.get("sql"):

                with st.expander("SQL generated by Genie"):

                    st.code(h["sql"], language="sql")

    typed = st.chat_input("Ask a question about the lakehouse...")

    question = typed or picked

    if question:

        with st.spinner("Genie is thinking..."):

            try:

                res = genie_ask(question, st.session_state.genie_cid)

                st.session_state.genie_cid = res["conversation_id"]

            except Exception as e:

                res = {"error": f"Genie call failed: {e}"}

        res["q"] = question

        st.session_state.genie_hist.append(res)

        st.rerun()

    if st.session_state.genie_hist and st.button("New conversation"):

        st.session_state.genie_cid, st.session_state.genie_hist = None, []

        st.rerun()

with tab2:

    st.subheader("Trace a record from source file to curated output")

    default = sql("SELECT run_id FROM silver_job_runs WHERE workload_id = 'W02' ORDER BY start_time DESC LIMIT 1")

    rid = st.text_input("run_id", value=default.iloc[0, 0] if not default.empty else "")

    if rid:

        st.markdown("**1 · Bronze (raw, as delivered — every delivery kept)**")

        st.dataframe(sql("SELECT regexp_extract(_source_file, '[^/]+$', 0) AS landing_file, _ingested_at, status, node_count, avg_cpu_pct, "

                         "start_time, end_time FROM bronze_job_runs WHERE run_id = :r", {"r": rid}), use_container_width=True, hide_index=True)

        st.markdown("**2 · Quarantine events (duplicates / rejects)**")

        st.dataframe(sql("SELECT reason, severity, regexp_extract(source_file, '[^/]+$', 0) AS source_file, run_key FROM silver_quarantine "

                         "WHERE record_key = :r", {"r": rid}), use_container_width=True, hide_index=True)

        st.markdown("**3 · Silver (validated, one row per run_id) → 4 · Gold (costed with billing)**")

        st.dataframe(sql("SELECT run_id, regexp_extract(landing_file, '[^/]+$', 0) AS landing_file, silver_run_key, is_late_arrival, usage_id, "

                         "regexp_extract(billing_file, '[^/]+$', 0) AS billing_file, gold_cost_usd, workload_name, business_domain "

                         "FROM v_record_lineage WHERE run_id = :r", {"r": rid}), use_container_width=True, hide_index=True)


with tab3:

    st.subheader("Approval audit trail")

    st.dataframe(sql("SELECT decided_at, decision, action_type, execution_mode, execution_result, decided_by, comment "

                     "FROM ops_action_approvals ORDER BY decided_at DESC"), use_container_width=True, hide_index=True)

    insight("runlog")
    st.subheader("Structured run log")

    st.dataframe(sql("SELECT run_key, step, dataset, status, rows_in, rows_out, rows_quarantined, message, logged_at "

                     "FROM ops_run_log ORDER BY logged_at DESC LIMIT 60"), use_container_width=True, hide_index=True)


