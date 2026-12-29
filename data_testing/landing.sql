-- Landing checks: did every source file arrive, and is it logged properly?
-- Change the catalog name below to test dev, staging or prod.
--   PASS  = as expected
--   CHECK = not an error by itself, but look at it
--   FAIL  = a problem to fix
USE CATALOG IDENTIFIER(:catalog);

WITH checks AS (
  SELECT 1 AS id, 'BLS files used by a Bronze table, landed and current' AS check_name,
         10 AS expected,
         (SELECT count(*) FROM ops.source_files
          WHERE status = 'ok' AND used_by LIKE 'pr\_%') AS actual,
         'FAIL' AS if_different
  UNION ALL
  SELECT 2, 'BLS files that are new, removed or never landed', 0,
         (SELECT count(*) FROM ops.source_files WHERE status <> 'ok'), 'CHECK'
  UNION ALL
  SELECT 3, 'Population files landed', 1,
         (SELECT count(DISTINCT file_name) FROM ops.ingestion_log
          WHERE source = 'population' AND action <> 'removed'), 'FAIL'
  UNION ALL
  SELECT 4, 'Log rows with a missing path, size or date', 0,
         (SELECT count(*) FROM ops.ingestion_log
          WHERE landed_path IS NULL OR logged_at IS NULL
             OR size_bytes IS NULL OR size_bytes <= 0), 'FAIL'
  UNION ALL
  SELECT 5, 'Log rows with an invalid SHA-256 hash', 0,
         (SELECT count(*) FROM ops.ingestion_log
          WHERE sha256 IS NULL OR length(sha256) <> 64), 'FAIL'
  UNION ALL
  -- Each version has its own folder, so one path must never hold two contents.
  SELECT 6, 'Landed paths that were overwritten', 0,
         (SELECT count(*) FROM (
            SELECT landed_path FROM ops.ingestion_log
            GROUP BY landed_path HAVING count(DISTINCT sha256) > 1)), 'FAIL'
)
SELECT id, check_name, expected, actual,
       CASE WHEN actual = expected THEN 'PASS' ELSE if_different END AS result
FROM checks
ORDER BY id;
