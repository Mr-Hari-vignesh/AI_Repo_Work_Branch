-- DE-007 | 02_silver.sql : typed, validated, de-duplicated Silver with quarantine (incremental by watermark, idempotent MERGE)
USE CATALOG hari_vignesh;
USE SCHEMA de007;

-- ---------- reference: workload register (latest version per workload) ----------
CREATE OR REPLACE TABLE silver_workload_register AS
SELECT workload_id, workload_name, business_domain, owner,
       cast(business_criticality AS INT) AS business_criticality,
       cast(schedule_runs_per_day AS INT) AS schedule_runs_per_day,
       cast(source_updates_per_day AS INT) AS source_updates_per_day,
       cast(freshness_sla_hours AS INT) AS freshness_sla_hours,
       _source_file AS source_file, _ingested_at AS bronze_ingested_at
FROM bronze_workload_register
QUALIFY row_number() OVER (PARTITION BY workload_id ORDER BY _ingested_at DESC) = 1;

UPDATE ctl_watermarks SET last_ingested_at = (SELECT max(_ingested_at) FROM bronze_workload_register), updated_at = current_timestamp()
WHERE dataset = 'bronze_workload_register';

-- ---------- job telemetry ----------
CREATE TABLE IF NOT EXISTS silver_job_runs (
  run_id STRING, workload_id STRING, start_time TIMESTAMP, end_time TIMESTAMP, run_date DATE, duration_min DOUBLE,
  status STRING, error_message STRING, error_category STRING, compute_type STRING, node_count INT, avg_cpu_pct DOUBLE,
  data_read_gb DOUBLE, load_type STRING, photon_enabled BOOLEAN, is_late_arrival BOOLEAN, source_file STRING, file_date DATE,
  record_hash STRING, bronze_ingested_at TIMESTAMP, loaded_run_key STRING, silver_loaded_at TIMESTAMP)
COMMENT 'Validated job runs, one row per run_id';

CREATE OR REPLACE TABLE stg_job_runs AS
WITH src AS (
  SELECT b.*, to_json(struct(b.*)) AS raw_record
  FROM bronze_job_runs b
  WHERE b._ingested_at > (SELECT last_ingested_at FROM ctl_watermarks WHERE dataset = 'bronze_job_runs')
), p AS (
  SELECT run_id, workload_id, try_to_timestamp(start_time) AS start_ts, try_to_timestamp(end_time) AS end_ts,
         status, error_message, compute_type, node_count AS node_count_raw, try_cast(node_count AS INT) AS node_count,
         avg_cpu_pct AS cpu_raw, try_cast(avg_cpu_pct AS DOUBLE) AS avg_cpu_pct, try_cast(data_read_gb AS DOUBLE) AS data_read_gb,
         load_type, try_cast(get_json_object(raw_record, '$.photon_enabled') AS BOOLEAN) AS photon_enabled,
         _source_file AS source_file,
         try_to_date(regexp_extract(_source_file, 'telemetry_([0-9]{8})', 1), 'yyyyMMdd') AS file_date,
         _ingested_at, raw_record,
         sha2(concat_ws('|', run_id, workload_id, start_time, end_time, status, error_message, compute_type, node_count, avg_cpu_pct, data_read_gb, load_type), 256) AS record_hash
  FROM src
), v AS (
  SELECT p.*,
    CASE WHEN p.run_id IS NULL THEN 'MISSING_KEY'
         WHEN wr.workload_id IS NULL THEN 'UNKNOWN_WORKLOAD'
         WHEN start_ts IS NULL OR end_ts IS NULL THEN 'INVALID_TIMESTAMP'
         WHEN end_ts < start_ts THEN 'END_BEFORE_START'
         WHEN node_count_raw IS NOT NULL AND node_count IS NULL THEN 'INVALID_NODE_COUNT'
         WHEN cpu_raw IS NOT NULL AND avg_cpu_pct IS NULL THEN 'INVALID_CPU_PCT'
         WHEN status NOT IN ('SUCCESS', 'FAILED') THEN 'INVALID_STATUS' END AS invalid_reason,
    row_number() OVER (PARTITION BY p.run_id ORDER BY p._ingested_at, p.source_file) AS rn
  FROM p LEFT JOIN silver_workload_register wr ON p.workload_id = wr.workload_id
)
SELECT v.*,
  s.record_hash AS existing_hash,
  CASE WHEN invalid_reason IS NOT NULL THEN invalid_reason
       WHEN rn > 1 THEN 'DUPLICATE_IN_BATCH'
       WHEN s.run_id IS NOT NULL AND s.record_hash = v.record_hash THEN 'DUPLICATE_ALREADY_LOADED' END AS quarantine_reason
FROM v LEFT JOIN silver_job_runs s ON v.run_id = s.run_id;

MERGE INTO silver_job_runs t
USING (
  SELECT run_id, workload_id, start_ts AS start_time, end_ts AS end_time, to_date(start_ts) AS run_date,
         round((unix_timestamp(end_ts) - unix_timestamp(start_ts)) / 60.0, 2) AS duration_min, status, error_message,
         CASE WHEN error_message IS NULL THEN NULL
              WHEN lower(error_message) RLIKE 'dependency|not found|not ready|upstream' THEN 'DEPENDENCY'
              WHEN lower(error_message) RLIKE 'schema|cast|null in primary|parse|malformed' THEN 'SOURCE_DATA'
              WHEN lower(error_message) RLIKE 'timeout|throttl|spot|503|retry' THEN 'TRANSIENT'
              ELSE 'UNKNOWN' END AS error_category,
         compute_type, node_count, avg_cpu_pct, data_read_gb, load_type, photon_enabled,
         to_date(start_ts) < file_date AS is_late_arrival, source_file, file_date, record_hash, _ingested_at AS bronze_ingested_at,
         (SELECT run_key FROM v_current_run) AS loaded_run_key, current_timestamp() AS silver_loaded_at
  FROM stg_job_runs WHERE quarantine_reason IS NULL
) s ON t.run_id = s.run_id
WHEN MATCHED AND t.record_hash <> s.record_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

MERGE INTO silver_quarantine t
USING (
  SELECT sha2(concat_ws('|', 'job_telemetry', source_file, raw_record, quarantine_reason), 256) AS quarantine_id,
         (SELECT run_key FROM v_current_run) AS run_key, 'job_telemetry' AS dataset, run_id AS record_key, quarantine_reason AS reason,
         CASE WHEN quarantine_reason LIKE 'DUPLICATE%' THEN 'INFO' ELSE 'ERROR' END AS severity,
         source_file, raw_record, current_timestamp() AS quarantined_at, 'OPEN' AS resolution_status
  FROM stg_job_runs WHERE quarantine_reason IS NOT NULL
) s ON t.quarantine_id = s.quarantine_id
WHEN NOT MATCHED THEN INSERT *;

INSERT INTO ops_run_log
SELECT (SELECT run_key FROM v_current_run), '02_silver', 'silver_job_runs', 'SUCCEEDED', count(*), count_if(quarantine_reason IS NULL),
       count_if(quarantine_reason IS NOT NULL),
       'late arrivals=' || count_if(quarantine_reason IS NULL AND to_date(start_ts) < file_date) || '; quarantine reasons: ' || coalesce(concat_ws(', ', collect_set(quarantine_reason)), 'none'),
       current_timestamp()
FROM stg_job_runs;

UPDATE ctl_watermarks SET last_ingested_at = coalesce((SELECT max(_ingested_at) FROM stg_job_runs), last_ingested_at), updated_at = current_timestamp()
WHERE dataset = 'bronze_job_runs';

-- ---------- billing usage ----------
CREATE TABLE IF NOT EXISTS silver_billing_usage (
  usage_id STRING, run_id STRING, workload_id STRING, usage_date DATE, sku STRING, dbu_quantity DOUBLE, unit_price_usd DOUBLE,
  cost_usd DOUBLE, sku_region STRING, source_file STRING, record_hash STRING, bronze_ingested_at TIMESTAMP, loaded_run_key STRING, silver_loaded_at TIMESTAMP)
COMMENT 'Validated billing usage, one row per usage_id';

CREATE OR REPLACE TABLE stg_billing_usage AS
WITH src AS (
  SELECT b.*, to_json(struct(b.*)) AS raw_record
  FROM bronze_billing_usage b
  WHERE b._ingested_at > (SELECT last_ingested_at FROM ctl_watermarks WHERE dataset = 'bronze_billing_usage')
), p AS (
  SELECT usage_id, run_id, workload_id, try_to_date(usage_date) AS usage_dt, sku, dbu_quantity AS dbu_raw,
         try_cast(dbu_quantity AS DOUBLE) AS dbu, try_cast(unit_price_usd AS DOUBLE) AS price,
         get_json_object(raw_record, '$.sku_region') AS sku_region, _source_file AS source_file, _ingested_at, raw_record,
         sha2(concat_ws('|', usage_id, run_id, workload_id, usage_date, sku, dbu_quantity, unit_price_usd), 256) AS record_hash
  FROM src
), v AS (
  SELECT p.*,
    CASE WHEN p.usage_id IS NULL OR p.run_id IS NULL THEN 'MISSING_KEY'
         WHEN wr.workload_id IS NULL THEN 'UNKNOWN_WORKLOAD'
         WHEN usage_dt IS NULL THEN 'INVALID_DATE'
         WHEN dbu IS NULL THEN 'INVALID_DBU_VALUE'
         WHEN dbu < 0 THEN 'NEGATIVE_USAGE'
         WHEN price IS NULL OR price <= 0 THEN 'INVALID_PRICE' END AS invalid_reason,
    row_number() OVER (PARTITION BY p.usage_id ORDER BY p._ingested_at, p.source_file) AS rn
  FROM p LEFT JOIN silver_workload_register wr ON p.workload_id = wr.workload_id
)
SELECT v.*, CASE WHEN invalid_reason IS NOT NULL THEN invalid_reason
                 WHEN rn > 1 THEN 'DUPLICATE_IN_BATCH'
                 WHEN s.usage_id IS NOT NULL AND s.record_hash = v.record_hash THEN 'DUPLICATE_ALREADY_LOADED' END AS quarantine_reason
FROM v LEFT JOIN silver_billing_usage s ON v.usage_id = s.usage_id;

MERGE INTO silver_billing_usage t
USING (
  SELECT usage_id, run_id, workload_id, usage_dt AS usage_date, sku, dbu AS dbu_quantity, price AS unit_price_usd,
         round(dbu * price, 4) AS cost_usd, sku_region, source_file, record_hash, _ingested_at AS bronze_ingested_at,
         (SELECT run_key FROM v_current_run) AS loaded_run_key, current_timestamp() AS silver_loaded_at
  FROM stg_billing_usage WHERE quarantine_reason IS NULL
) s ON t.usage_id = s.usage_id
WHEN MATCHED AND t.record_hash <> s.record_hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

MERGE INTO silver_quarantine t
USING (
  SELECT sha2(concat_ws('|', 'billing_usage', source_file, raw_record, quarantine_reason), 256) AS quarantine_id,
         (SELECT run_key FROM v_current_run) AS run_key, 'billing_usage' AS dataset, usage_id AS record_key, quarantine_reason AS reason,
         CASE WHEN quarantine_reason LIKE 'DUPLICATE%' THEN 'INFO' ELSE 'ERROR' END AS severity,
         source_file, raw_record, current_timestamp() AS quarantined_at, 'OPEN' AS resolution_status
  FROM stg_billing_usage WHERE quarantine_reason IS NOT NULL
) s ON t.quarantine_id = s.quarantine_id
WHEN NOT MATCHED THEN INSERT *;

INSERT INTO ops_run_log
SELECT (SELECT run_key FROM v_current_run), '02_silver', 'silver_billing_usage', 'SUCCEEDED', count(*), count_if(quarantine_reason IS NULL),
       count_if(quarantine_reason IS NOT NULL), 'quarantine reasons: ' || coalesce(concat_ws(', ', collect_set(quarantine_reason)), 'none'),
       current_timestamp()
FROM stg_billing_usage;

UPDATE ctl_watermarks SET last_ingested_at = coalesce((SELECT max(_ingested_at) FROM stg_billing_usage), last_ingested_at), updated_at = current_timestamp()
WHERE dataset = 'bronze_billing_usage';

