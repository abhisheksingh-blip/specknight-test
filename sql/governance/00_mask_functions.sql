-- Column mask for Amazon PII columns (AC-9). Run by job task setup_governance.
-- Parameters: :catalog, :raw_schema, :pii_readers_group
-- A parameter marker cannot be used inside a function body, so the statement is built
-- as text after validating every value against a strict name pattern.

SELECT assert_true(
  :catalog RLIKE '^[A-Za-z0-9_-]+$'
  AND :raw_schema RLIKE '^[A-Za-z0-9_-]+$'
  AND :pii_readers_group RLIKE '^[A-Za-z0-9_.-]+$',
  'catalog, raw_schema and pii_readers_group must be plain names'
);

DECLARE OR REPLACE VARIABLE mask_ddl STRING;

SET VAR mask_ddl = 'CREATE OR REPLACE FUNCTION `' || :catalog || '`.`' || :raw_schema || '`.mask_pii(v STRING) '
  || 'RETURNS STRING '
  || 'COMMENT ''Amazon PII mask: returns the value only to members of ' || :pii_readers_group || ', NULL otherwise (DS-1)'' '
  || 'RETURN CASE WHEN is_account_group_member(''' || :pii_readers_group || ''') THEN v ELSE NULL END';

EXECUTE IMMEDIATE mask_ddl;
