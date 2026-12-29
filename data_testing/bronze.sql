-- Bronze checks: one result row per table, using the newest version of each file.
-- Change the catalog name below to test dev, staging or prod.
--   PASS  = as expected
--   CHECK = the row count differs from December 2026. Normal after a BLS update.
--   FAIL  = empty table, blank or repeated keys, unreadable rows, or the newest
--           landed file has not been loaded
USE CATALOG IDENTIFIER(:catalog);

WITH all_rows AS (
  SELECT 'pr_data_all' AS table_name, _source_file, _source_modified_at, _rescued_data,
         nullif(trim(series_id), '') || '|' || nullif(trim(year), '') || '|'
           || nullif(trim(period), '') AS row_key
  FROM bronze.pr_data_all
  UNION ALL
  SELECT 'pr_data_current', _source_file, _source_modified_at, _rescued_data,
         nullif(trim(series_id), '') || '|' || nullif(trim(year), '') || '|'
           || nullif(trim(period), '')
  FROM bronze.pr_data_current
  UNION ALL
  SELECT 'pr_series', _source_file, _source_modified_at, _rescued_data,
         nullif(trim(series_id), '') FROM bronze.pr_series
  UNION ALL
  SELECT 'pr_class', _source_file, _source_modified_at, _rescued_data,
         nullif(trim(class_code), '') FROM bronze.pr_class
  UNION ALL
  SELECT 'pr_duration', _source_file, _source_modified_at, _rescued_data,
         nullif(trim(duration_code), '') FROM bronze.pr_duration
  UNION ALL
  SELECT 'pr_footnote', _source_file, _source_modified_at, _rescued_data,
         nullif(trim(footnote_code), '') FROM bronze.pr_footnote
  UNION ALL
  SELECT 'pr_measure', _source_file, _source_modified_at, _rescued_data,
         nullif(trim(measure_code), '') FROM bronze.pr_measure
  UNION ALL
  SELECT 'pr_period', _source_file, _source_modified_at, _rescued_data,
         nullif(trim(period), '') FROM bronze.pr_period
  UNION ALL
  SELECT 'pr_seasonal', _source_file, _source_modified_at, _rescued_data,
         nullif(trim(seasonal_code), '') FROM bronze.pr_seasonal
  UNION ALL
  SELECT 'pr_sector', _source_file, _source_modified_at, _rescued_data,
         nullif(trim(sector_code), '') FROM bronze.pr_sector
  UNION ALL
  -- One row holds the whole API response, so its first record stands in for a key.
  SELECT 'us_population', _source_file, _source_modified_at, CAST(NULL AS STRING),
         get_json_object(value, '$.data[0]') FROM bronze.us_population
),
-- Row counts taken from the source files in December 2026
expected (table_name, file_name, expected_rows) AS (
  VALUES ('pr_data_all', 'pr.data.1.AllData', 92449),
         ('pr_data_current', 'pr.data.0.Current', 46280),
         ('pr_series', 'pr.series', 337),
         ('pr_class', 'pr.class', 2),
         ('pr_duration', 'pr.duration', 4),
         ('pr_footnote', 'pr.footnote', 1),
         ('pr_measure', 'pr.measure', 22),
         ('pr_period', 'pr.period', 5),
         ('pr_seasonal', 'pr.seasonal', 2),
         ('pr_sector', 'pr.sector', 6),
         ('us_population', 'us_population.json', 1)
),
newest AS (
  SELECT table_name,
         max_by(_source_file, struct(_source_modified_at, _source_file)) AS newest_file,
         count(DISTINCT _source_file) AS file_versions
  FROM all_rows
  GROUP BY table_name
),
counted AS (
  SELECT n.table_name, n.newest_file, n.file_versions,
         count(*) AS row_count,
         count_if(r.row_key IS NULL) AS blank_keys,
         count(r.row_key) - count(DISTINCT r.row_key) AS repeated_keys,
         count(r._rescued_data) AS unreadable_rows
  FROM newest n
  JOIN all_rows r ON r.table_name = n.table_name AND r._source_file = n.newest_file
  GROUP BY n.table_name, n.newest_file, n.file_versions
),
landed AS (
  SELECT file_name, max_by(landed_path, logged_at) AS landed_path
  FROM ops.ingestion_log
  GROUP BY file_name
),
combined AS (
  SELECT e.table_name, e.expected_rows,
         coalesce(c.row_count, 0) AS actual_rows,
         c.blank_keys, c.repeated_keys, c.unreadable_rows, c.file_versions,
         coalesce(regexp_replace(c.newest_file, '^dbfs:', '') = l.landed_path, false)
           AS newest_file_loaded
  FROM expected e
  LEFT JOIN counted c ON c.table_name = e.table_name
  LEFT JOIN landed l ON l.file_name = e.file_name
)
SELECT *,
       CASE WHEN actual_rows = 0 OR blank_keys > 0 OR repeated_keys > 0
                 OR unreadable_rows > 0 OR NOT newest_file_loaded THEN 'FAIL'
            WHEN actual_rows <> expected_rows THEN 'CHECK'
            ELSE 'PASS' END AS result
FROM combined
ORDER BY table_name;
