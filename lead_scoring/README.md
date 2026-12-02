# Lead scoring analysis (TES-1)

This bundle scores every lead in the Datablist "AI lead scoring" sample CSV (<https://www.datablist.com/learn/csv/download-sample-csv-files>). It uses a bronze, silver and gold layout and shows the results in the AI/BI dashboard **Lead Scoring Analysis**. Each score is explained by four factors: job title, company, website and notes. See [docs/scoring_model.md](docs/scoring_model.md).

This is a separate bundle (`lead_scoring`) from the amazon-sales bundle at the repository root. It has its own catalog and its own `run_as` service principal. Run all `databricks bundle` commands from this directory.

```
/Volumes/<catalog>/<schema>/landing/ai_lead_scoring/*.csv   (uploaded by hand)
   │ Auto Loader (pipeline lead_scoring_bronze_silver)
   ▼
bronze_leads_raw ──▶ silver_leads (clean, deduplicated, features)
                 └─▶ silver_leads_rejected (missing_key, unparseable_value, rescued_data_present, duplicate_key)
silver_leads ──▶ silver_lead_notes_signal (once per lead, notes hash and scoring version; keyword or ai_query)
silver_leads + notes signal ──▶ gold_scored_leads (no contact fields) ──▶ 7 gold_*_v views ──▶ dashboard
reconcile ──▶ gold_lead_scoring_run_audit (fails the job unless bronze = silver + rejected and gold = silver)
```

Job `lead_scoring_refresh` runs these tasks in order: `ingest_bronze_silver` → `notes_signal` → `build_gold` → `gold_views` → `apply_governance` → `reconcile`.
- Each task is retried once.
- The job times out after 30 minutes.
- The weekly schedule is **paused** (open question 7).

Nothing reads or writes the `samples` catalog. The code refuses a `catalog` named `samples`.

## Layout

| Path | Purpose |
|---|---|
| `databricks.yml`, `resources/*.yml` | Bundle variables, `dev`/`prod` targets, schema and landing volume, pipeline, job and dashboard |
| `config/source_column_map.yml` | CSV header → logical field, with PII and type flags (**provisional**) |
| `config/scoring_rules.yml` | Versioned scoring rules, weights and tiers (**provisional**) |
| `src/lead_scoring/` | Pure PySpark logic shared by the pipeline and the tasks |
| `src/pipelines/bronze_silver.py` | Pipeline datasets |
| `src/tasks/*.py` | Job tasks `notes_signal`, `build_gold` and `reconcile` |
| `src/sql/gold_views.sql`, `src/sql/governance.sql` | `mask_pii`, the dashboard views and the grants (idempotent) |
| `dashboards/lead_scoring.lvdash.json` | Dashboard with 7 datasets and 3 pages |
| `../tests/unit/test_lead_scoring_*.py`, `../tests/integration/test_lead_scoring_e2e.py` | Tests |

## Prerequisites (done by admins, by hand)

1. **Catalog (open question 2).** Choose a writable catalog. It must not be `samples`. Then:
   - grant `lead_scoring_sp` `USE CATALOG` and `CREATE SCHEMA` on it;
   - grant `USE CATALOG` to `lead_scoring_analysts` and `lead_scoring_consumers`.
2. **Identities.**
   - Create the account groups `lead_scoring_engineers`, `lead_scoring_analysts`, `lead_scoring_consumers` and `lead_scoring_pii_readers`. Leave `lead_scoring_pii_readers` empty until open question 6 is decided; until then everyone sees `***` for name, email and phone.
   - Create the service principal `lead_scoring_sp` and grant it `CAN_USE` on warehouse `6ccd38a80fc899e0`.
   - If you use `notes_method=ai_query`, also grant `lead_scoring_sp` `CAN_QUERY` on the AI endpoint.
3. **Source file (open question 5).** Confirm which Datablist file is used (size and version) and that its licence allows storing it. Download it by hand; the workspace never calls the site.

## Map the real CSV headers

1. Bronze turns each CSV header into snake_case, for example `Job Title` becomes `job_title`.
2. In `config/source_column_map.yml`, point each logical field at its header:
   - Use a list when a value spans several headers, for example `[first_name, last_name]`.
   - Use `null` when the file has no such column. The field then stays NULL and scores 0.
3. Set `pii: true` on every contact column.
4. Remove the PROVISIONAL marker.
5. Run the unit tests. The validator fails fast on mistakes.

## Local development

From the repository root:

```
pip install -e ".[dev]"
python -m unittest discover -s tests
```

The Spark evaluation tests need open-source `pyspark` and Java 17. They are skipped when only `databricks-connect` is installed. The config, bundle, SQL and dashboard checks always run.

## Deploy and run

```
cd lead_scoring
databricks bundle validate --strict -t dev --var catalog=<catalog>
databricks bundle deploy -t dev --var catalog=<catalog>
databricks fs cp leads.csv dbfs:/Volumes/<catalog>/<dev_schema>/landing/ai_lead_scoring/leads.csv
databricks bundle run lead_scoring_refresh -t dev --var catalog=<catalog>
```

- In `dev`, the schema name gets a per-user prefix. `databricks bundle summary -t dev` shows the resolved name.
- Upload the CSV **before the first run**. Auto Loader cannot infer the columns of an empty folder.

For production:

```
databricks bundle validate --strict -t prod --var catalog=<catalog> --var run_as_sp=<sp_application_id> \
  --var 'alert_recipients=["lead-scoring-engineers@example.com"]'
databricks bundle deploy -t prod --var catalog=<catalog> --var run_as_sp=<sp_application_id> \
  --var 'alert_recipients=["lead-scoring-engineers@example.com"]'
databricks bundle run lead_scoring_refresh -t prod --var catalog=<catalog>
```

Then check that the latest row of `gold_lead_scoring_run_audit` has `passed = true`. To run on a schedule, set `pause_status: UNPAUSED` in `resources/lead_scoring_refresh.job.yml` and redeploy.

## Using AI for the notes signal (open question 4)

```
databricks bundle run lead_scoring_refresh -t dev --var catalog=<catalog> --params notes_method=ai_query
```

- Only leads without a stored signal for the current `scoring_version` are sent to `ai_query`. Blank notes are never sent.
- `failOnError => false` keeps the run going when the model fails. A failed or out-of-set answer falls back to the keyword rules and is stored with `notes_method='keyword_fallback'`.
- If the `databricks-*` foundation-model names are retired in your workspace, set `--var ai_endpoint=<endpoint>`.

## Integration tests

```
LEAD_SCORING_INTEGRATION=1 LEAD_SCORING_CATALOG=<catalog> LEAD_SCORING_SCHEMA=<dev_schema> \
DATABRICKS_CONFIG_PROFILE=<profile> DATABRICKS_WAREHOUSE_ID=6ccd38a80fc899e0 \
DATABRICKS_NON_PII_PROFILE=<profile of a user outside lead_scoring_pii_readers> \
python -m unittest tests.integration.test_lead_scoring_e2e
```

## Rollback

- **Code:** check out the previous commit, run `databricks bundle deploy -t <target>`, then rerun the job.
- **Scoring rules:** revert `config/scoring_rules.yml` to the previous `scoring_version`, redeploy, then rerun. The stored notes signals for that version are reused.
- **Remove everything:** run `databricks bundle destroy -t <target>`. Then the catalog owner runs `DROP SCHEMA <catalog>.<schema> CASCADE`.

No other workspace object depends on these objects.
