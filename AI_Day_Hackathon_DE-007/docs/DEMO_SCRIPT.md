# DE-007 demo script (target 4:00, record with Win + Alt + R or Teams/Clipchamp, 1080p, mic on)

Open beforehand (all signed in): deck, Databricks Job page, Catalog `hari_vignesh.de007`, dashboard, Ops app (https://de007-agri-ops-hari-7474644116043573.aws.databricksapps.com/).

| Time | Screen | Say / do |
|---|---|---|
| 0:00–0:30 | Deck slide 2 (Problem) | "An agriculture enterprise can't tell which workloads are expensive, and can't tell a transient glitch from bad source data or a late partner feed. I built a minimum viable control tower: reliable ingestion, data-quality proof, an explainable anomaly score, AI incident briefs and a safe approval workflow." |
| 0:30–1:00 | Deck slide 3 (Architecture) | "Three sources in two formats land in a volume. Bronze uses COPY INTO, so a retry never loads a file twice. Silver validates, de-duplicates and MERGEs; anything bad goes to quarantine with the raw payload, so nothing is silently lost. Gold builds cost, rules, anomaly scores and incidents. One job, five idempotent tasks." |
| 1:00–1:30 | Databricks → Jobs → *DE-007 Agri Lakehouse...* → run history | Show the run with the repaired DQ task: "A task failed, I repaired it, and the re-run produced zero duplicates: that is retry safety in practice." Then Catalog → `de007` tables, open `ctl_dq_rules`: "Quality rules are metadata; a new rule is one INSERT." |
| 1:30–2:30 | Dashboard (Control tower) | KPIs: cost 30d ~USD 1.7k, saving ~USD 1k, DQ checks failing, quarantined, open incidents, anomalies. "Then I injected faults: a re-delivered file, a billing schema change, malformed values, a missing weather feed, a failed fertilizer dependency and a cost spike." Incidents table: risk score + **how it was built** + AI summary. DQ table: DQ05 duplicate batch, DQ06 freshness. Anomaly chart: crop-yield actual vs median baseline. Evaluation: precision/recall 1.0. Savings table: 4 measurable actions. |
| 2:20–2:30 | Published dashboard → **Ask Genie** | Ask: *Which optimisation actions save the most money?* → Genie writes SQL on Gold and answers. "Business users self-serve, on governed tables." |
| 2:30–3:30 | Ops app | Select **crop_yield_forecast_ml COST_ANOMALY**: evidence JSON (z = 50, cost ×3.8, runtime ×3.8, data ×0.98): "the score comes from the metrics, not from AI. The AI brief explains it: runtime up with flat data means a config change." Then select **DQ05 duplicate batch** (or show the audit tab): "Approve runs only in safe test mode on a shallow clone: 48 rows removed in the sandbox, production untouched, decision in the audit trail." **Ask Genie** tab: click *Why did crop_yield_forecast_ml cost spike?* and expand the generated SQL. **Trace a record** tab: one run_id from landing file → bronze → silver → billing → gold. |
| 3:30–4:00 | Deck slides 6 + 8 | "10 of 10 injected faults detected, 10 of 10 tests pass, USD 1,019 per 30 days of measurable savings. Limitations: synthetic data and one anomaly feature. Next: system tables, alerts and change-controlled write-back." |

**If something is slow:** use the deck screenshots and `docs/test_evidence.md`.
**Talking points if asked:**
- Why median/MAD? Mean/stddev is pulled by the very spikes you want to find. The materiality gate (≥ 1.5×) removed a false positive.
- Why does the AI not decide? It explains from evidence; humans approve; numbers always come from SQL; fallback if the model fails.
- Why safe test mode? Purging Bronze is destructive; we prove the effect on a clone, then the owner applies it through change control.



