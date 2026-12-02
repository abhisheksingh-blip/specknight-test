-- Table, view and function grants for the lead scoring schema (AC-11, AC-12). Idempotent.
-- Run by job task apply_governance after gold_views. Schema- and volume-level grants (engineers
-- SELECT/MODIFY/CREATE TABLE, USE SCHEMA for analysts and consumers) are declared in the bundle.
-- PII column tags are applied by the build_gold task (bronze header names come from the column map).
-- Parameters: :catalog, :schema, :engineers_group, :analysts_group, :consumers_group
-- All grants go to groups. Views read silver as their owner, so consumers need no silver grant.

SELECT assert_true(
  :catalog RLIKE '^[A-Za-z0-9_-]+$'
  AND lower(:catalog) <> 'samples'
  AND :schema RLIKE '^[A-Za-z0-9_-]+$'
  AND :engineers_group RLIKE '^[A-Za-z0-9_.-]+$'
  AND :analysts_group RLIKE '^[A-Za-z0-9_.-]+$'
  AND :consumers_group RLIKE '^[A-Za-z0-9_.-]+$',
  'catalog, schema and group names must be plain names, and catalog must not be samples'
);

DECLARE OR REPLACE VARIABLE p STRING;
DECLARE OR REPLACE VARIABLE stmt STRING;
SET VAR p = '`' || :catalog || '`.`' || :schema || '`.';

-- Analysts: read bronze, silver and gold (AC-11).
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'bronze_leads_raw TO `' || :analysts_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'silver_leads TO `' || :analysts_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'silver_leads_rejected TO `' || :analysts_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'silver_lead_notes_signal TO `' || :analysts_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'gold_scored_leads TO `' || :analysts_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'gold_lead_scoring_run_audit TO `' || :analysts_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'gold_leads_by_tier_v TO `' || :analysts_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'gold_score_distribution_v TO `' || :analysts_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'gold_score_by_seniority_v TO `' || :analysts_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'gold_score_by_function_v TO `' || :analysts_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'gold_score_by_company_attribute_v TO `' || :analysts_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'gold_website_share_v TO `' || :analysts_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'gold_top_leads_v TO `' || :analysts_group || '`';
EXECUTE IMMEDIATE stmt;

-- Consumers (sales and marketing): gold only; never bronze or silver (AC-12).
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'gold_scored_leads TO `' || :consumers_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'gold_leads_by_tier_v TO `' || :consumers_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'gold_score_distribution_v TO `' || :consumers_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'gold_score_by_seniority_v TO `' || :consumers_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'gold_score_by_function_v TO `' || :consumers_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'gold_score_by_company_attribute_v TO `' || :consumers_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'gold_website_share_v TO `' || :consumers_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT SELECT ON TABLE ' || p || 'gold_top_leads_v TO `' || :consumers_group || '`';
EXECUTE IMMEDIATE stmt;

-- mask_pii is evaluated for the querying user, who needs EXECUTE on it.
SET VAR stmt = 'GRANT EXECUTE ON FUNCTION ' || p || 'mask_pii TO `' || :engineers_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT EXECUTE ON FUNCTION ' || p || 'mask_pii TO `' || :analysts_group || '`';
EXECUTE IMMEDIATE stmt;
SET VAR stmt = 'GRANT EXECUTE ON FUNCTION ' || p || 'mask_pii TO `' || :consumers_group || '`';
EXECUTE IMMEDIATE stmt;
