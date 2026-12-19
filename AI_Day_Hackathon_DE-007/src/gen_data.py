"""DE-007 synthetic data generator (agriculture lakehouse workloads).

Writes three sources in two formats into data/landing:
  register/  ERP workload register            (CSV)
  telemetry/ job run telemetry, one file/day   (JSON lines)
  billing/   compute billing export, one file/day (CSV)

drop_01_baseline : 44 days of normal operation incl. realistic small defects
                   (late arrivals, duplicate rows, malformed values)
drop_02_incident : one day with injected faults (schema change, duplicate batch,
                   malformed billing values, delayed partner feed, failed dependency, cost spike)

Run: uv run python src/gen_data.py
"""
import csv, json, os, random
from datetime import datetime, timedelta

random.seed(7)
ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data")
LAND = os.path.join(ROOT, "landing")
START = datetime(2026, 11, 4)          # drop_01: 2026-11-04 .. 2026-12-17 (44 days)
INCIDENT_DAY = datetime(2026, 12, 18)  # drop_02
PRICE = {"JOBS": 0.15, "ALL_PURPOSE": 0.55, "SERVERLESS": 0.35}  # USD / DBU

# id, name, domain, owner, criticality(1-3), runs/day, source updates/day, sla_h, compute, nodes, cpu%, minutes, data_gb, load, fail_rate
W = [
    ("W01", "soil_sensor_iot_ingest", "IoT & Field", "field-iot-team", 2, 24, 4, 6, "JOBS", 4, 48, 9, 6, "INCREMENTAL", 0.01),
    ("W02", "crop_yield_forecast_ml", "Agronomy", "agronomy-ds-team", 3, 1, 1, 24, "JOBS", 16, 22, 95, 60, "INCREMENTAL", 0.02),
    ("W03", "harvest_erp_sync", "Supply Chain", "erp-integration", 3, 2, 2, 12, "JOBS", 6, 62, 70, 420, "FULL", 0.01),
    ("W04", "grain_inventory_recon", "Finance", "finance-data", 3, 4, 4, 6, "ALL_PURPOSE", 4, 55, 25, 15, "INCREMENTAL", 0.01),
    ("W05", "fertilizer_supplier_feed", "Supply Chain", "partner-integration", 2, 2, 2, 12, "JOBS", 2, 50, 12, 3, "INCREMENTAL", 0.02),
    ("W06", "weather_partner_feed", "Agronomy", "partner-integration", 2, 4, 4, 12, "SERVERLESS", 0, 0, 6, 8, "INCREMENTAL", 0.01),
    ("W07", "farm_crm_customer_sync", "Sales & CRM", "crm-data", 2, 2, 2, 24, "JOBS", 2, 58, 10, 4, "INCREMENTAL", 0.01),
    ("W08", "livestock_health_events", "Compliance", "animal-health", 3, 4, 4, 6, "SERVERLESS", 0, 0, 5, 3, "INCREMENTAL", 0.01),
    ("W09", "commodity_price_feed", "Finance", "finance-data", 2, 6, 6, 4, "SERVERLESS", 0, 0, 3, 1, "INCREMENTAL", 0.01),
    ("W10", "irrigation_schedule_optimizer", "Agronomy", "agronomy-ds-team", 2, 1, 1, 24, "JOBS", 4, 60, 30, 20, "INCREMENTAL", 0.01),
    ("W11", "dealer_sales_mart", "Sales & CRM", "bi-team", 1, 1, 1, 24, "JOBS", 4, 57, 35, 40, "INCREMENTAL", 0.01),
    ("W12", "traceability_compliance_report", "Compliance", "compliance-office", 3, 1, 1, 24, "JOBS", 2, 52, 20, 10, "INCREMENTAL", 0.0),
]
ERRORS = {
    "TRANSIENT": ["Spot instance lost during stage 4 (retrying)", "Cloud storage request throttled (HTTP 503)"],
    "SOURCE_DATA": ["Schema mismatch: column moisture_pct cannot be cast to DOUBLE", "NULL in primary key farm_id"],
    "DEPENDENCY": ["Upstream dependency not ready: partner SFTP file fertilizer_orders_YYYYMMDD.csv not found"],
}


def dbu(compute, nodes, minutes, gb):
    return round(gb * 0.3, 3) if compute == "SERVERLESS" else round(nodes * minutes / 60 * 4.0, 3)


def make_run(w, day, i, cost_mult=1.0, force_fail=None, extra=None):
    wid, name, dom, own, crit, rpd, _, _, comp, nodes, cpu, mins, gb, load, fr = w
    start = day + timedelta(minutes=int(i * 1440 / rpd) + random.randint(0, 9))
    minutes = max(1.0, random.gauss(mins, mins * 0.08)) * cost_mult
    status, err = "SUCCESS", None
    if force_fail:
        status, err = "FAILED", random.choice(ERRORS[force_fail]).replace("YYYYMMDD", day.strftime("%Y%m%d"))
        minutes = minutes * 0.3
    elif random.random() < fr:
        status, err = "FAILED", random.choice(ERRORS["TRANSIENT"] + ERRORS["SOURCE_DATA"])
    end = start + timedelta(minutes=minutes)
    gbr = round(max(0.1, random.gauss(gb, gb * 0.05)) * (cost_mult if comp == "SERVERLESS" else 1), 2)
    run = {
        "run_id": f"{wid}-{start:%Y%m%d%H%M}-{i:02d}", "workload_id": wid, "workload_name": name,
        "start_time": start.strftime("%Y-%m-%dT%H:%M:%S"), "end_time": end.strftime("%Y-%m-%dT%H:%M:%S"),
        "status": status, "error_message": err, "compute_type": comp, "node_count": nodes,
        "avg_cpu_pct": None if comp == "SERVERLESS" else round(min(98, max(5, random.gauss(cpu, 4))), 1),
        "data_read_gb": gbr, "load_type": load, "trigger": "SCHEDULE",
    }
    if extra:
        run.update(extra)
    bill = {"usage_id": "U-" + run["run_id"], "run_id": run["run_id"], "workload_id": wid,
            "usage_date": start.strftime("%Y-%m-%d"), "sku": f"{comp}_COMPUTE",
            "dbu_quantity": dbu(comp, nodes, minutes, gbr), "unit_price_usd": PRICE[comp]}
    return run, bill


def write_jsonl(path, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")


def write_csv(path, rows, cols):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        wr = csv.DictWriter(f, fieldnames=cols)
        wr.writeheader()
        wr.writerows(rows)


BILL_COLS = ["usage_id", "run_id", "workload_id", "usage_date", "sku", "dbu_quantity", "unit_price_usd"]

# ---------- ERP workload register (CSV) ----------
write_csv(os.path.join(LAND, "drop_01_baseline", "register", "workload_register.csv"),
          [{"workload_id": w[0], "workload_name": w[1], "business_domain": w[2], "owner": w[3],
            "business_criticality": w[4], "schedule_runs_per_day": w[5], "source_updates_per_day": w[6],
            "freshness_sla_hours": w[7]} for w in W],
          ["workload_id", "workload_name", "business_domain", "owner", "business_criticality",
           "schedule_runs_per_day", "source_updates_per_day", "freshness_sla_hours"])

# ---------- drop_01: baseline with realistic small defects ----------
late_pool, gt = [], []
for d in range(44):
    day = START + timedelta(days=d)
    runs, bills = [], []
    for w in W:
        for i in range(w[5]):
            r, b = make_run(w, day, i)
            runs.append(r); bills.append(b)
    # late arrivals: 2 runs of this day are delivered two days later
    if d < 42:
        for _ in range(2):
            k = random.randrange(len(runs))
            late_pool.append((d + 2, runs.pop(k)))
    runs += [r for (dd, r) in late_pool if dd == d]
    # duplicate row inside the file (at-least-once delivery)
    if d % 9 == 3:
        runs.append(dict(runs[0]))
    # malformed value from the scheduler agent
    if d % 11 == 5:
        runs[1] = dict(runs[1], avg_cpu_pct="n/a", node_count="four")
    write_jsonl(os.path.join(LAND, "drop_01_baseline", "telemetry", f"telemetry_{day:%Y%m%d}.json"), runs)
    write_csv(os.path.join(LAND, "drop_01_baseline", "billing", f"billing_{day:%Y%m%d}.csv"), bills, BILL_COLS)

# ---------- drop_02: incident day with injected faults ----------
day = INCIDENT_DAY
runs, bills = [], []
for w in W:
    if w[0] == "W06":            # delayed partner file: weather feed did not run
        continue
    for i in range(w[5]):
        if w[0] == "W02":        # cost spike: 3.5x runtime after a model feature change
            r, b = make_run(w, day, i, cost_mult=3.5, extra={"photon_enabled": False})
        elif w[0] == "W05":      # failed upstream dependency
            r, b = make_run(w, day, i, force_fail="DEPENDENCY", extra={"photon_enabled": False})
        else:
            r, b = make_run(w, day, i, extra={"photon_enabled": random.random() < 0.5})  # schema evolution: new field
        runs.append(r); bills.append(b)
write_jsonl(os.path.join(LAND, "drop_02_incident", "telemetry", f"telemetry_{day:%Y%m%d}.json"), runs)
# duplicate batch: the scheduler re-delivered the same file under a new name
write_jsonl(os.path.join(LAND, "drop_02_incident", "telemetry", f"telemetry_{day:%Y%m%d}_redelivery.json"), runs)
# billing schema change (new column) + malformed values
for j, b in enumerate(bills):
    b["sku_region"] = "eu-west-1"
    if j in (3, 7):
        b["dbu_quantity"] = "12,5"       # locale-formatted decimal
    if j == 11:
        b["dbu_quantity"] = "-4.0"       # negative usage
write_csv(os.path.join(LAND, "drop_02_incident", "billing", f"billing_{day:%Y%m%d}.csv"), bills, BILL_COLS + ["sku_region"])

# ---------- ground truth for evaluation (never loaded as a source) ----------
gt = [
    ("W01", "OVER_SCHEDULED", None), ("W02", "OVERSIZED_CLUSTER", None), ("W02", "COST_ANOMALY", "2026-12-18"),
    ("W03", "FULL_RELOAD", None), ("W04", "ALL_PURPOSE_COMPUTE", None), ("W05", "FAILED_DEPENDENCY", "2026-12-18"),
    ("W06", "STALE_DATA", "2026-12-18"), ("ALL", "DUPLICATE_BATCH", "2026-12-18"), ("ALL", "BILLING_SCHEMA_CHANGE", "2026-12-18"),
    ("ALL", "MALFORMED_BILLING_VALUES", "2026-12-18"),
]
write_csv(os.path.join(ROOT, "ground_truth.csv"),
          [{"workload_id": a, "issue_type": b, "issue_date": c or ""} for a, b, c in gt],
          ["workload_id", "issue_type", "issue_date"])
n = sum(len(open(os.path.join(dp, f)).readlines()) for dp, _, fs in os.walk(LAND) for f in fs)
print("files written, total lines:", n)
