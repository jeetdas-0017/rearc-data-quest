-- Read-only access for analysts: Gold, and nothing else. Safe to re-run.
-- Replace `analysts` with a group that exists in your account.
-- Run as the owner of the catalog.
USE CATALOG rearc_quest_prod;

GRANT USE CATALOG ON CATALOG rearc_quest_prod TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA gold TO `analysts`;

-- SELECT on the schema also covers Gold tables added later.
-- No grant is given on landing, ops, bronze or silver, so they stay closed.

-- Check: only USE CATALOG should appear here for the group...
SHOW GRANTS `analysts` ON CATALOG rearc_quest_prod;
-- ...USE SCHEMA and SELECT here...
SHOW GRANTS `analysts` ON SCHEMA gold;
-- ...and nothing granted on the schema itself here.
SHOW GRANTS `analysts` ON SCHEMA silver;
