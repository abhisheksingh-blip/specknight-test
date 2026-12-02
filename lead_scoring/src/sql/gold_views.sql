-- Mask function and dashboard views on gold_scored_leads (AC-9, AC-12). Idempotent.
-- Run by job task gold_views on the SQL warehouse.
-- Parameters: :catalog, :schema, :pii_readers_group
-- Parameter markers cannot be used inside function or view bodies, so each statement is built
-- as text after validating every value against a strict name pattern.

SELECT assert_true(
  :catalog RLIKE '^[A-Za-z0-9_-]+$'
  AND lower(:catalog) <> 'samples'
  AND :schema RLIKE '^[A-Za-z0-9_-]+$'
  AND :pii_readers_group RLIKE '^[A-Za-z0-9_.-]+$',
  'catalog, schema and pii_readers_group must be plain names, and catalog must not be samples'
);

DECLARE OR REPLACE VARIABLE p STRING;
DECLARE OR REPLACE VARIABLE stmt STRING;
SET VAR p = '`' || :catalog || '`.`' || :schema || '`.';

SET VAR stmt = 'CREATE OR REPLACE FUNCTION ' || p || 'mask_pii(v STRING) RETURNS STRING '
  || 'COMMENT ''Lead contact mask: returns the value only to members of ' || :pii_readers_group || ', *** otherwise (TES-1)'' '
  || 'RETURN CASE WHEN v IS NULL THEN NULL WHEN is_account_group_member(''' || :pii_readers_group || ''') THEN v ELSE ''***'' END';
EXECUTE IMMEDIATE stmt;

SET VAR stmt = 'CREATE OR REPLACE VIEW ' || p || 'gold_leads_by_tier_v '
  || 'COMMENT ''Dashboard: count of leads by priority_tier.'' AS '
  || 'SELECT priority_tier, CASE priority_tier WHEN ''Hot'' THEN 1 WHEN ''Warm'' THEN 2 ELSE 3 END AS tier_order, '
  || 'count(*) AS lead_count FROM ' || p || 'gold_scored_leads GROUP BY priority_tier';
EXECUTE IMMEDIATE stmt;

SET VAR stmt = 'CREATE OR REPLACE VIEW ' || p || 'gold_score_distribution_v '
  || 'COMMENT ''Dashboard: distribution of lead_score in 10-point buckets (90-100 is the last bucket).'' AS '
  || 'SELECT concat(CAST(b * 10 AS STRING), ''-'', CAST(CASE WHEN b = 9 THEN 100 ELSE b * 10 + 9 END AS STRING)) AS score_bucket, '
  || 'CAST(b * 10 AS INT) AS bucket_start, count(*) AS lead_count '
  || 'FROM (SELECT least(floor(lead_score / 10), 9) AS b FROM ' || p || 'gold_scored_leads) '
  || 'GROUP BY b';
EXECUTE IMMEDIATE stmt;

SET VAR stmt = 'CREATE OR REPLACE VIEW ' || p || 'gold_score_by_seniority_v '
  || 'COMMENT ''Dashboard: lead count and average lead_score by seniority_level.'' AS '
  || 'SELECT coalesce(seniority_level, ''Unknown'') AS seniority_level, count(*) AS lead_count, '
  || 'round(avg(lead_score), 1) AS avg_score FROM ' || p || 'gold_scored_leads GROUP BY 1';
EXECUTE IMMEDIATE stmt;

SET VAR stmt = 'CREATE OR REPLACE VIEW ' || p || 'gold_score_by_function_v '
  || 'COMMENT ''Dashboard: lead count and average lead_score by job_function.'' AS '
  || 'SELECT coalesce(job_function, ''Unknown'') AS job_function, count(*) AS lead_count, '
  || 'round(avg(lead_score), 1) AS avg_score FROM ' || p || 'gold_scored_leads GROUP BY 1';
EXECUTE IMMEDIATE stmt;

SET VAR stmt = 'CREATE OR REPLACE VIEW ' || p || 'gold_score_by_company_attribute_v '
  || 'COMMENT ''Dashboard: lead count and average lead_score by attribute_name/attribute_value (industry, company_size_band, country).'' AS '
  || 'SELECT attribute_name, attribute_value, count(*) AS lead_count, round(avg(lead_score), 1) AS avg_score FROM ('
  || 'SELECT ''industry'' AS attribute_name, coalesce(industry, ''Unknown'') AS attribute_value, lead_score FROM ' || p || 'gold_scored_leads '
  || 'UNION ALL SELECT ''company_size_band'', coalesce(company_size_band, ''Unknown''), lead_score FROM ' || p || 'gold_scored_leads '
  || 'UNION ALL SELECT ''country'', coalesce(country, ''Unknown''), lead_score FROM ' || p || 'gold_scored_leads'
  || ') GROUP BY attribute_name, attribute_value';
EXECUTE IMMEDIATE stmt;

SET VAR stmt = 'CREATE OR REPLACE VIEW ' || p || 'gold_website_share_v '
  || 'COMMENT ''Dashboard: lead count and share of leads with versus without a valid company website.'' AS '
  || 'SELECT has_valid_website, CASE WHEN has_valid_website THEN ''With website'' ELSE ''Without website'' END AS website_label, '
  || 'lead_count, lead_count / sum(lead_count) OVER () AS share FROM ('
  || 'SELECT has_valid_website, count(*) AS lead_count FROM ' || p || 'gold_scored_leads GROUP BY has_valid_website)';
EXECUTE IMMEDIATE stmt;

SET VAR stmt = 'CREATE OR REPLACE VIEW ' || p || 'gold_top_leads_v '
  || 'COMMENT ''Dashboard: top-scoring leads with score drivers; full_name, email, phone masked via mask_pii unless member of the PII readers group.'' AS '
  || 'SELECT g.lead_key, g.lead_score, g.priority_tier, g.score_drivers, g.title_points, g.company_points, '
  || 'g.website_points, g.notes_points, g.company_name, g.company_domain, g.job_title, g.seniority_level, '
  || 'g.job_function, g.industry, g.company_size_band, g.country, g.has_valid_website, g.notes_signal, '
  || 'g.notes_reason, g.scoring_version, g.scored_at, '
  || p || 'mask_pii(s.full_name) AS full_name, ' || p || 'mask_pii(s.email) AS email, '
  || p || 'mask_pii(s.phone) AS phone '
  || 'FROM ' || p || 'gold_scored_leads g JOIN ' || p || 'silver_leads s ON g.lead_key = s.lead_key '
  || 'ORDER BY g.lead_score DESC, g.lead_key';
EXECUTE IMMEDIATE stmt;
