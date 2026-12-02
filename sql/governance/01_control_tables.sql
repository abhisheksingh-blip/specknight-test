-- Control tables for the Amazon refresh job (AC-1, AC-6, AC-8, AC-10). Idempotent.
-- Parameters: :catalog, :raw_schema

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :raw_schema || '.extract_runs') (
  extract_run_id STRING NOT NULL COMMENT 'Unique ID of one SP-API report or API window extract',
  job_run_id STRING COMMENT 'Run ID of job amazon-sales-refresh that performed the extract',
  dataset STRING NOT NULL COMMENT 'Dataset: order_lines, returns_fba, returns_mfn, settlement, settlement_list, listings, catalog_items or _promote',
  seller_account STRING NOT NULL COMMENT 'Seller account (secret key prefix); * for promotion rows',
  marketplace_id STRING COMMENT 'Amazon marketplace ID',
  report_type STRING COMMENT 'SP-API report type or API name',
  report_id STRING COMMENT 'SP-API report ID, NULL for API extracts',
  data_start_time TIMESTAMP COMMENT 'Start of the extracted data window',
  data_end_time TIMESTAMP COMMENT 'End of the extracted data window; the watermark for the next run',
  status STRING NOT NULL COMMENT 'SUCCEEDED, FAILED or NO_DATA',
  record_count BIGINT COMMENT 'Records written to the normalized file',
  original_file_path STRING COMMENT 'Volume path of the original file as received',
  normalized_file_path STRING COMMENT 'Volume path of the normalized JSONL file',
  started_at TIMESTAMP COMMENT 'Extract start time',
  finished_at TIMESTAMP COMMENT 'Extract end time',
  error_message STRING COMMENT 'Error for FAILED extracts (never contains credentials)',
  unexpected_fields STRING COMMENT 'Source fields not on the allowlist or known-ignored list (schema drift), comma separated'
)
COMMENT 'SP-API extract run log (watermarks, report IDs, files, counts)'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :raw_schema || '.load_audit') (
  job_run_id STRING NOT NULL COMMENT 'Job run of amazon-sales-refresh',
  dataset STRING NOT NULL COMMENT 'Bronze dataset',
  target_table STRING COMMENT 'Table the loaded count was taken from',
  extracted_records BIGINT COMMENT 'Records written by the extract tasks',
  loaded_records BIGINT COMMENT 'Records of this run whose business key is in the target with this run as lineage',
  rejected_records BIGINT COMMENT 'Records of this run in quarantine',
  rescued_records BIGINT COMMENT 'Records of this run with unexpected fields in bronze _rescued_data',
  max_source_timestamp TIMESTAMP COMMENT 'Latest successful extract end for the dataset',
  max_updated_at TIMESTAMP COMMENT 'Latest _updated_at in the target table',
  check_status STRING COMMENT 'PASSED or FAILED',
  check_message STRING COMMENT 'Why the check failed',
  checked_at TIMESTAMP COMMENT 'Time of the check'
)
COMMENT 'Load audit written by quality_checks'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
