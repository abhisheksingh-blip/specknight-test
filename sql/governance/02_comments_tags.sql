-- Volume comment and tags on the control tables. Idempotent.
-- Tags on pipeline-managed tables are applied by the quality_checks task once they exist.
-- Parameters: :catalog, :raw_schema

SELECT assert_true(
  :catalog RLIKE '^[A-Za-z0-9_-]+$' AND :raw_schema RLIKE '^[A-Za-z0-9_-]+$',
  'catalog and raw_schema must be plain names'
);

DECLARE OR REPLACE VARIABLE raw_prefix STRING;
DECLARE OR REPLACE VARIABLE stmt STRING;
SET VAR raw_prefix = '`' || :catalog || '`.`' || :raw_schema || '`.';

SET VAR stmt = 'COMMENT ON VOLUME ' || raw_prefix || 'landing IS ''Amazon extracts: original/, normalized/, _staging/, reconciliation/ (DS-1)''';
EXECUTE IMMEDIATE stmt;

SET VAR stmt = 'SET TAG ON TABLE ' || raw_prefix || 'extract_runs `source` = `amazon_sp_api`';
EXECUTE IMMEDIATE stmt;

SET VAR stmt = 'SET TAG ON TABLE ' || raw_prefix || 'load_audit `source` = `amazon_sp_api`';
EXECUTE IMMEDIATE stmt;
