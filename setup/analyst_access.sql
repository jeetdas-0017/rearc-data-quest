-- Read-only access for analysts: Gold, and nothing else. Safe to re-run.
-- Run as the owner of the catalog.
-- Change the catalog name here: rearc_quest_dev, rearc_quest_staging or rearc_quest_prod.
DECLARE OR REPLACE VARIABLE catalog_name STRING DEFAULT 'rearc_quest_dev';
-- A group that exists in your account:
DECLARE OR REPLACE VARIABLE group_name STRING DEFAULT 'analysts';

USE CATALOG IDENTIFIER(catalog_name);

-- GRANT cannot take these parameters directly, so each statement is built as text.
DECLARE OR REPLACE VARIABLE statement STRING;

SET VAR statement = 'GRANT USE CATALOG ON CATALOG `' || catalog_name || '` TO `' || group_name || '`';
EXECUTE IMMEDIATE statement;

-- SELECT on the schema also covers Gold tables added later.
-- No grant is given on landing, ops, bronze or silver, so they stay closed.
SET VAR statement = 'GRANT USE SCHEMA, SELECT ON SCHEMA gold TO `' || group_name || '`';
EXECUTE IMMEDIATE statement;

-- Check: only USE CATALOG should appear here for the group...
SET VAR statement = 'SHOW GRANTS `' || group_name || '` ON CATALOG `' || catalog_name || '`';
EXECUTE IMMEDIATE statement;
-- ...USE SCHEMA and SELECT here...
SET VAR statement = 'SHOW GRANTS `' || group_name || '` ON SCHEMA gold';
EXECUTE IMMEDIATE statement;
-- ...and nothing granted on the schema itself here.
SET VAR statement = 'SHOW GRANTS `' || group_name || '` ON SCHEMA silver';
EXECUTE IMMEDIATE statement;