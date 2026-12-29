-- Read-only access for analysts: Gold, and nothing else. Safe to re-run.
-- Enter the catalog, and a group that exists in your account, in the boxes.
-- Run as the owner of the catalog.
USE CATALOG IDENTIFIER(:catalog);

-- GRANT cannot take these parameters directly, so each statement is built as text.
DECLARE OR REPLACE VARIABLE statement STRING;

SET VAR statement = 'GRANT USE CATALOG ON CATALOG `' || :catalog || '` TO `' || :analyst_group || '`';
EXECUTE IMMEDIATE statement;

-- SELECT on the schema also covers Gold tables added later.
-- No grant is given on landing, ops, bronze or silver, so they stay closed.
SET VAR statement = 'GRANT USE SCHEMA, SELECT ON SCHEMA gold TO `' || :analyst_group || '`';
EXECUTE IMMEDIATE statement;

-- Check: only USE CATALOG should appear here for the group...
SET VAR statement = 'SHOW GRANTS `' || :analyst_group || '` ON CATALOG `' || :catalog || '`';
EXECUTE IMMEDIATE statement;
-- ...USE SCHEMA and SELECT here...
SET VAR statement = 'SHOW GRANTS `' || :analyst_group || '` ON SCHEMA gold';
EXECUTE IMMEDIATE statement;
-- ...and nothing granted on the schema itself here.
SET VAR statement = 'SHOW GRANTS `' || :analyst_group || '` ON SCHEMA silver';
EXECUTE IMMEDIATE statement;