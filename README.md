# specknight-test

This repository has two independent bundles:

- The Amazon sales lakehouse (DS-1), described below. Its bundle is at the repository root.
- The lead scoring analysis (TES-1) in [`lead_scoring/`](lead_scoring/README.md). It ingests the Datablist AI lead scoring CSV into bronze, silver and gold tables, scores each lead from its job title, company, website and notes, and feeds the AI/BI dashboard "Lead Scoring Analysis". It has its own catalog and its own service principal; run its `databricks bundle` commands from `lead_scoring/`. Its unit tests run with the rest (`python -m unittest discover -s tests`).

## Amazon sales lakehouse (DS-1)

A Declarative Automation Bundle that loads Amazon Seller Central data from the Selling Partner API (SP-API) into governed Delta tables in Unity Catalog. The tables feed a future Amazon sales dashboard; the dashboard itself is a later story.

```
SP-API ──extract tasks──▶ /Volumes/<catalog>/raw/landing/_staging/<run>  ──promote_landing──▶ original/ + normalized/
        (orders, reports,                                                                         │ Auto Loader
         catalog items)                                                                           ▼
 raw.extract_runs ◀─ watermarks/lineage      raw.bronze_* ──rules──▶ raw.quarantine
                                                  │ AUTO CDC (SCD1)
                                                  ▼
                       curated.order_items, products, returns, settlement_transactions
                       curated.orders, refunds (MVs) ──▶ reporting.daily_sales (MV)
                                                  │
                       quality_checks ─▶ raw.load_audit (fails the job on drift, staleness, count mismatch)
```

Job `amazon-sales-refresh` runs daily at 05:00 UTC under service principal `amazon-sales-sp`:

`setup_governance` → `setup_governance_control_tables` → `setup_governance_tags` → `extract_orders` ‖ `extract_reports` ‖ `extract_catalog` → `promote_landing` → `refresh_pipeline` → `quality_checks` → `purge_expired_pii`.

If any task fails, later tasks don't run and `alert_recipients` get an email. Extracts land in a run-specific staging folder, and the pipeline only sees them after every extract has succeeded. A failed run therefore never changes the curated tables, and the next run re-extracts from the last promoted watermark.

`samples.*` and dashboard `01f1e82454e910b7815284a7386ab138` are out of scope. Nothing in this bundle reads, writes, grants or re-points them.

## Repository layout

| Path | Purpose |
|---|---|
| `databricks.yml`, `resources/*.yml` | Bundle: variables, `dev`/`prod` targets, schemas, volume, pipeline, job |
| `src/amazon_sales/extract/` | SP-API client, orders/reports/catalog extractors, landing writer, run log, CLI entry points |
| `src/amazon_sales/pipeline/` | Lakeflow pipeline: bronze (Auto Loader), silver (quarantine + AUTO CDC), reporting |
| `src/amazon_sales/transforms.py` | Pure DataFrame logic used by the pipeline and the unit tests |
| `src/amazon_sales/schemas.py` | Every table's columns, types and comments (DDL source, consumer contract) |
| `src/amazon_sales/quality/` | Quality rules, post-load checks, tags, PII retention |
| `sql/governance/` | Mask function, control tables, volume comment and tags (idempotent) |
| `tests/unit/` | Unit tests (`python -m unittest discover -s tests`) |
| `tests/integration/` | Dev end-to-end test, AC-2 reconciliation notebook, AC-11 dashboard regression, AC-12 queries |

## Prerequisites (one-off, done by admins)

1. **Catalog.** Run `CREATE CATALOG amazon_sales COMMENT 'Amazon Seller Central sales data (DS-1)'`, then `ALTER CATALOG amazon_sales OWNER TO amazon_sales_engineers`, then grant `USE CATALOG` to `amazon_sales_readers` and `amazon_sales_pii_readers`. To use a different catalog, set the `catalog` variable.
2. **Identities.**
   - Create the groups `amazon_sales_engineers`, `amazon_sales_readers` and `amazon_sales_pii_readers`, and the service principal `amazon-sales-sp`.
   - Grant the service principal `USE CATALOG, CREATE SCHEMA` on the catalog and `CAN_USE` on the SQL warehouse.
   - Add the service principal to `amazon_sales_pii_readers`. Otherwise the mask hides `ship_postal_code` from the pipeline, and the curated copy is always NULL.
3. **SP-API app.** Register a private SP-API application with the roles Selling Partner Insights, Finance and Accounting, Inventory and Order Tracking, and Product Listing. Do not request restricted (PII) roles. The seller account owner then authorizes it, which gives one refresh token per account.
4. **Secrets.** Run these commands, once per seller account:
   ```
   databricks secrets create-scope amazon-sp-api
   databricks secrets put-secret amazon-sp-api <account>-lwa_client_id
   databricks secrets put-secret amazon-sp-api <account>-lwa_client_secret
   databricks secrets put-secret amazon-sp-api <account>-refresh_token
   databricks secrets put-acl amazon-sp-api <sp-application-id> READ
   databricks secrets put-acl amazon-sp-api amazon_sales_engineers MANAGE
   ```
5. **Network.** If serverless egress control is on, allow `api.amazon.com` and `sellingpartnerapi-{na,eu,fe}.amazon.com`.

## Local development

```
python -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"
python -m unittest discover -s tests     # or: pytest tests/unit
python -m build --wheel
```

The Spark tests (`test_transforms.py` and the rule evaluation tests) need open-source `pyspark` and Java 17. They are skipped automatically when only `databricks-connect` is installed.

## Deploy and run

```
databricks bundle validate --strict -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev amazon_sales_refresh

databricks bundle validate --strict -t prod --var service_principal_application_id=<id> \
  --var warehouse_id=<id> --var marketplace_ids=ATVPDKIKX0DER --var 'alert_recipients=["team@example.com"]'
databricks bundle deploy -t prod ...
```

The `dev` target prefixes the schemas (`dev_<user>_raw`, and so on) and pauses the schedule.

After the first `prod` deploy, run the governance tasks. Then an engineer in `amazon_sales_engineers` moves ownership to the group:
```
ALTER SCHEMA amazon_sales.raw OWNER TO amazon_sales_engineers;   -- and curated, reporting
ALTER VOLUME amazon_sales.raw.landing OWNER TO amazon_sales_engineers;
GRANT SELECT, MODIFY ON TABLE amazon_sales.raw.extract_runs TO `<sp-application-id>`;   -- and load_audit
ALTER TABLE amazon_sales.raw.extract_runs OWNER TO amazon_sales_engineers;              -- and load_audit
```

### Job parameters (overridable on *Run now*)

| Parameter | Default | Meaning |
|---|---|---|
| `catalog` | `${var.catalog}` | Target catalog. Keep it equal to the bundle variable, because the pipeline uses the variable. |
| `seller_accounts` | `default` | Comma-separated secret-key prefixes |
| `marketplace_ids` | `ATVPDKIKX0DER` | Comma-separated marketplace IDs (see `extract/marketplaces.py`) |
| `backfill_start_date` | `2024-01-01` | First date loaded when no watermark exists |
| `window_start` / `window_end` | empty | Manual re-extract of a purchase period. Safe because loads are idempotent. |
| `overlap_hours` | `48` | Hours re-read before the watermark |
| `datasets` | all | Subset of `order_lines,returns_fba,returns_mfn,settlement,listings,catalog_items` |

## Table catalogue (consumer contract)

| Table | Grain / key | Notes |
|---|---|---|
| `curated.order_items` | `amazon_order_id, order_item_id` | Latest status (AUTO CDC SCD1, ordered by `last_update_date`, `_ingested_at`). `ship_postal_code` is masked. Clustered by `purchase_date_local, marketplace_id`. |
| `curated.orders` | `amazon_order_id` | MV: header plus summed amounts. No postal code. |
| `curated.products` | `marketplace_id, seller_sku` | Listings snapshot plus Catalog Items brand and category. Brand and category arrive on the run after a SKU first appears. |
| `curated.returns` | `return_id` | FBA and MFN returns; links to orders by `amazon_order_id, seller_sku`. |
| `curated.settlement_transactions` | `settlement_id, line_number` | Sales, refunds, Amazon and FBA fees. |
| `curated.refunds` | `settlement_id, amazon_order_id, order_item_id, adjustment_id` | MV over settlement refunds; links to `order_items`. |
| `reporting.daily_sales` | `sales_date, marketplace_id, seller_sku, currency_code` | Gross (non-cancelled), refunds and `net_item_sales`. No buyer data. |
| `raw.bronze_*` | One row per received line | All strings, plus lineage. Engineers only. |
| `raw.quarantine` | Rejected rows | `reject_reason` is one of `missing_order_id`, `missing_order_item_id`, `missing_purchase_date`, `unparseable_amount`, `unknown_currency`, `missing_settlement_id`, `missing_sku`, `missing_asin`. |
| `raw.extract_runs`, `raw.load_audit` | Control tables | Watermarks and lineage; per-run loaded, rejected and rescued counts. |

Every curated row has `_extract_run_id` (joins `raw.extract_runs`), `_source_file`, `_ingested_at` and `_updated_at`. Every normalized line also carries `_original_file`, the received document in `landing/original/`.

Amounts stay in their original currency as `decimal(18,2)`. Refund amounts are negative, as in settlement reports. `purchase_date_local` uses the marketplace time zone, which is what Seller Central reports use.

## Runbook

- **`CredentialError ... re-authorize`.** The refresh token was revoked or expired. The seller account owner re-authorizes the app, and an engineer updates `<account>-refresh_token` in `amazon-sp-api`. Then rerun the job; it resumes from the last promoted watermark.
- **`SourceUnavailableError`.** SP-API kept throttling or failing after 8 attempts and 2 task retries. Rerun later.
- **`schema drift` from `quality_checks`.** Amazon added or renamed a column, and the new field is in `_rescued_data`. Add the column to `ALLOWLISTS` in `extract/landing.py` and to `_DESCRIPTIONS` in `schemas.py`, deploy, and full-refresh the affected bronze table. The original files in `landing/original/` allow reprocessing.
- **`stale` from `quality_checks`.** No successful, promoted extract for the dataset within `freshness_max_hours`. Check the earlier failed runs.
- **`count mismatch`.** Extracted ≠ loaded + rejected. Compare `raw.extract_runs` with the curated rows for the run's `_extract_run_id`s.
- **Quarantine triage.** Query `SELECT reject_reason, count(*) FROM raw.quarantine GROUP BY ALL`. `payload` holds the bronze row without PII.
- **AC-2 reconciliation.** Upload a Seller Central *All Orders* export to `landing/reconciliation/`, then run `tests/integration/reconcile_portal_export.py` on a cluster with the wheel installed, for one closed period and marketplace. Counts and per-currency `item_price` sums must match exactly.
- **AC-11 dashboard regression.** Run `python tests/integration/dashboard_regression.py --capture baseline.json` before a deploy and `--compare baseline.json` after it.
- **AC-12 performance.** Run `tests/integration/perf_queries.sql` on the team SQL warehouse and record the timings (target ≤ 10 s).
- **End-to-end tests (dev).** Run `AMAZON_SALES_INTEGRATION=1 DATABRICKS_CONFIG_PROFILE=<dev> DATABRICKS_WAREHOUSE_ID=<id> python -m unittest tests.integration.test_pipeline_e2e`.

### Rollback

Everything is additive.
- **Stop loads:** pause the job schedule.
- **Bad code:** revert and redeploy.
- **Corrupted pipeline tables:** run `databricks bundle run -t prod amazon_sales_pipeline --full-refresh <table>`.
- **Control tables:** use `RESTORE TABLE ... TO VERSION AS OF n`.
- **Full removal:** run `databricks bundle destroy -t prod`, then drop the catalog and the secret scope.
