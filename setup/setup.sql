-- One-time setup, run by someone allowed to create catalogs. Safe to re-run.
-- Change the catalog name here: rearc_quest_dev, rearc_quest_staging or rearc_quest_prod.
DECLARE OR REPLACE VARIABLE catalog_name STRING DEFAULT 'rearc_quest_dev';

-- CREATE CATALOG cannot take a parameter directly, so the statement is built as text.
DECLARE OR REPLACE VARIABLE statement STRING;
SET VAR statement = 'CREATE CATALOG IF NOT EXISTS `' || catalog_name
  || '` COMMENT "BLS productivity (pr) and US population"';
EXECUTE IMMEDIATE statement;
USE CATALOG IDENTIFIER(catalog_name);

CREATE SCHEMA IF NOT EXISTS landing COMMENT 'Raw source files, stored unmodified';
CREATE SCHEMA IF NOT EXISTS ops     COMMENT 'Ingestion log and source file checks';
CREATE SCHEMA IF NOT EXISTS bronze  COMMENT 'Source rows as received, plus file lineage';
CREATE SCHEMA IF NOT EXISTS silver  COMMENT 'Trimmed, typed and validated tables';
CREATE SCHEMA IF NOT EXISTS gold    COMMENT 'Answers to the three questions';

CREATE VOLUME IF NOT EXISTS landing.raw
  COMMENT 'Written only by the ingestion job; read by the pipeline';