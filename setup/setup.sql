-- One-time setup, run by someone allowed to create catalogs. Safe to re-run.
-- Enter the name in the `catalog` box, then run everything. It must match the
-- target's `catalog` in databricks.yml: rearc_quest_dev, _staging or _prod.

-- CREATE CATALOG cannot take a parameter directly, so the statement is built as text.
DECLARE OR REPLACE VARIABLE statement STRING;
SET VAR statement = 'CREATE CATALOG IF NOT EXISTS `' || :catalog
  || '` COMMENT "BLS productivity (pr) and US population"';
EXECUTE IMMEDIATE statement;
USE CATALOG IDENTIFIER(:catalog);

CREATE SCHEMA IF NOT EXISTS landing COMMENT 'Raw source files, stored unmodified';
CREATE SCHEMA IF NOT EXISTS ops     COMMENT 'Ingestion log and source file checks';
CREATE SCHEMA IF NOT EXISTS bronze  COMMENT 'Source rows as received, plus file lineage';
CREATE SCHEMA IF NOT EXISTS silver  COMMENT 'Trimmed, typed and validated tables';
CREATE SCHEMA IF NOT EXISTS gold    COMMENT 'Answers to the three questions';

CREATE VOLUME IF NOT EXISTS landing.raw
  COMMENT 'Written only by the ingestion job; read by the pipeline';