-- One-time setup, run by someone allowed to create catalogs. Safe to re-run.
-- The catalog name appears in the first two statements only. It must match the
-- target's `catalog` variable in databricks.yml.
CREATE CATALOG IF NOT EXISTS rearc_quest_prod
  COMMENT 'BLS productivity (pr) and US population';
USE CATALOG rearc_quest_prod;

CREATE SCHEMA IF NOT EXISTS landing COMMENT 'Raw source files, stored unmodified';
CREATE SCHEMA IF NOT EXISTS ops     COMMENT 'Ingestion log and source file checks';
CREATE SCHEMA IF NOT EXISTS bronze  COMMENT 'Source rows as received, plus file lineage';
CREATE SCHEMA IF NOT EXISTS silver  COMMENT 'Trimmed, typed and validated tables';
CREATE SCHEMA IF NOT EXISTS gold    COMMENT 'Answers to the three questions';

CREATE VOLUME IF NOT EXISTS landing.raw
  COMMENT 'Written only by the ingestion job; read by the pipeline';
