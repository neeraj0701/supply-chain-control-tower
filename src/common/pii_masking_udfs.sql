-- =============================================================================
-- src/sql/common/pii_masking_udfs.sql
-- Reusable PII masking UDFs for Silver layer.
-- Compatible with Databricks Free Edition & Unity Catalog.
-- =============================================================================

USE CATALOG IDENTIFIER(:catalog);

CREATE OR REPLACE FUNCTION silver.mask_contact_email(email STRING)
RETURNS STRING
LANGUAGE SQL
COMMENT 'Masks email local-part while preserving domain for analytics'
RETURN CASE
  WHEN email IS NULL THEN NULL
  WHEN INSTR(email, '@') > 1 THEN
    CONCAT(
      LEFT(SPLIT_PART(LOWER(TRIM(email)), '@', 1), 2),
      '***@',
      SPLIT_PART(LOWER(TRIM(email)), '@', 2)
    )
  ELSE '***'
END;

CREATE OR REPLACE FUNCTION silver.mask_person_name(full_name STRING)
RETURNS STRING
LANGUAGE SQL
COMMENT 'Masks full name to initials (e.g., Priya Nair -> P*** N***)'
RETURN CASE
  WHEN full_name IS NULL OR TRIM(full_name) = '' THEN NULL
  ELSE CONCAT_WS(
    ' ',
    TRANSFORM(
      FILTER(SPLIT(TRIM(full_name), '\\s+'), p -> p != ''),
      p -> CONCAT(LEFT(p, 1), '***')
    )
  )
END;