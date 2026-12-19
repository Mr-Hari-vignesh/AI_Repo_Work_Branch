-- DE-007 | 01_bronze.sql : start a pipeline run and ingest new landing files (idempotent COPY INTO)
-- COPY INTO tracks loaded files: re-running (retry) never loads the same file twice.
-- All fields land as strings; mergeSchema absorbs additive source changes; _rescued_data keeps anything unparseable.
USE CATALOG hari_vignesh;
USE SCHEMA de007;

INSERT INTO ctl_pipeline_runs SELECT 'RUN-' || date_format(current_timestamp(), 'yyyyMMdd-HHmmss'), current_timestamp(), 'JOB', 'RUNNING', NULL;

COPY INTO bronze_workload_register FROM (
  SELECT *, _metadata.file_path AS _source_file, _metadata.file_modification_time AS _file_modified_at, current_timestamp() AS _ingested_at
  FROM '/Volumes/hari_vignesh/de007/landing/register/')
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'false', 'rescuedDataColumn' = '_rescued_data')
COPY_OPTIONS ('mergeSchema' = 'true');

COPY INTO bronze_job_runs FROM (
  SELECT *, _metadata.file_path AS _source_file, _metadata.file_modification_time AS _file_modified_at, current_timestamp() AS _ingested_at
  FROM '/Volumes/hari_vignesh/de007/landing/telemetry/')
FILEFORMAT = JSON
FORMAT_OPTIONS ('primitivesAsString' = 'true', 'rescuedDataColumn' = '_rescued_data')
COPY_OPTIONS ('mergeSchema' = 'true');

COPY INTO bronze_billing_usage FROM (
  SELECT *, _metadata.file_path AS _source_file, _metadata.file_modification_time AS _file_modified_at, current_timestamp() AS _ingested_at
  FROM '/Volumes/hari_vignesh/de007/landing/billing/')
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'false', 'rescuedDataColumn' = '_rescued_data')
COPY_OPTIONS ('mergeSchema' = 'true');

INSERT INTO ops_run_log
SELECT r.run_key, '01_bronze', d.dataset, 'SUCCEEDED', d.n, d.n, 0,
       d.files || ' new file(s) ingested', current_timestamp()
FROM v_current_run r
CROSS JOIN (
  SELECT 'bronze_job_runs' AS dataset, count(*) AS n, count(DISTINCT _source_file) AS files FROM bronze_job_runs WHERE _ingested_at > (SELECT last_ingested_at FROM ctl_watermarks WHERE dataset = 'bronze_job_runs')
  UNION ALL
  SELECT 'bronze_billing_usage', count(*), count(DISTINCT _source_file) FROM bronze_billing_usage WHERE _ingested_at > (SELECT last_ingested_at FROM ctl_watermarks WHERE dataset = 'bronze_billing_usage')
  UNION ALL
  SELECT 'bronze_workload_register', count(*), count(DISTINCT _source_file) FROM bronze_workload_register WHERE _ingested_at > (SELECT last_ingested_at FROM ctl_watermarks WHERE dataset = 'bronze_workload_register')
) d;
