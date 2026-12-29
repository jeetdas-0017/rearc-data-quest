-- Silver checks: nothing was lost or changed on the way from Bronze, and the
-- cleaned data follows the rules.
-- Change the catalog name below to test dev, staging or prod.
--   PASS  = as expected
--   CHECK = not an error by itself, but look at it
--   FAIL  = a problem to fix
USE CATALOG rearc_quest_staging;

WITH bronze_data AS (
  SELECT trim(series_id) AS series_id, try_cast(trim(year) AS INT) AS year,
         trim(period) AS period, try_cast(trim(value) AS DECIMAL(18, 3)) AS value
  FROM bronze.pr_data_all
  WHERE _source_file = (
    SELECT max_by(_source_file, struct(_source_modified_at, _source_file))
    FROM bronze.pr_data_all)
),
bronze_series AS (
  SELECT trim(series_id) AS series_id
  FROM bronze.pr_series
  WHERE _source_file = (
    SELECT max_by(_source_file, struct(_source_modified_at, _source_file))
    FROM bronze.pr_series)
),
bronze_population AS (
  SELECT json_array_length(get_json_object(value, '$.data')) AS records
  FROM bronze.us_population
  WHERE _source_file = (
    SELECT max_by(_source_file, struct(_source_modified_at, _source_file))
    FROM bronze.us_population)
),
checks AS (
  -- Compared with Bronze
  SELECT 1 AS id, 'observations: row count equals Bronze' AS check_name,
         (SELECT count(*) FROM bronze_data) AS expected,
         (SELECT count(*) FROM silver.observations) AS actual,
         'FAIL' AS if_different
  UNION ALL
  SELECT 2, 'observations: Bronze rows missing or with a different value', 0,
         (SELECT count(*) FROM bronze_data b
          LEFT ANTI JOIN silver.observations o
            ON o.series_id = b.series_id AND o.year = b.year
           AND o.period = b.period AND o.value = b.value), 'FAIL'
  UNION ALL
  SELECT 3, 'series: row count equals Bronze',
         (SELECT count(*) FROM bronze_series),
         (SELECT count(*) FROM silver.series), 'FAIL'
  UNION ALL
  SELECT 4, 'population: row count equals the API response',
         (SELECT max(records) FROM bronze_population),
         (SELECT count(*) FROM silver.population), 'FAIL'
  -- observations
  UNION ALL
  SELECT 5, 'observations: repeated series, year and period', 0,
         (SELECT count(*) FROM (
            SELECT 1 FROM silver.observations
            GROUP BY series_id, year, period HAVING count(*) > 1)), 'FAIL'
  UNION ALL
  SELECT 6, 'observations: missing or invalid values', 0,
         (SELECT count(*) FROM silver.observations
          WHERE series_id IS NULL OR value IS NULL
             OR year IS NULL OR year NOT BETWEEN 1900 AND 2100
             OR period IS NULL OR period NOT IN ('Q01', 'Q02', 'Q03', 'Q04', 'Q05')), 'FAIL'
  UNION ALL
  SELECT 7, 'observations: text with leftover spaces', 0,
         (SELECT count(*) FROM silver.observations
          WHERE series_id <> trim(series_id) OR period <> trim(period)), 'FAIL'
  UNION ALL
  SELECT 8, 'observations: annual average flag is wrong', 0,
         (SELECT count(*) FROM silver.observations
          WHERE NOT (is_annual_average <=> (period = 'Q05'))), 'FAIL'
  -- series
  UNION ALL
  SELECT 9, 'series: repeated series_id', 0,
         (SELECT count(*) - count(DISTINCT series_id) FROM silver.series), 'FAIL'
  UNION ALL
  SELECT 10, 'series: missing title or code description', 0,
         (SELECT count(*) FROM silver.series
          WHERE series_title IS NULL OR sector_name IS NULL OR worker_class IS NULL
             OR measure IS NULL OR unit IS NULL OR seasonality IS NULL), 'FAIL'
  UNION ALL
  SELECT 11, 'observations without a matching series', 0,
         (SELECT count(*) FROM silver.observations o
          LEFT ANTI JOIN silver.series s ON s.series_id = o.series_id), 'FAIL'
  -- population
  UNION ALL
  SELECT 12, 'population: repeated years', 0,
         (SELECT count(*) - count(DISTINCT year) FROM silver.population), 'FAIL'
  UNION ALL
  SELECT 13, 'population: missing or not positive', 0,
         (SELECT count(*) FROM silver.population
          WHERE population IS NULL OR population <= 0), 'FAIL'
  UNION ALL
  -- The source has no 2020 row, so one gap is expected.
  SELECT 14, 'population: years missing between first and last', 1,
         (SELECT max(year) - min(year) + 1 - count(DISTINCT year)
          FROM silver.population), 'CHECK'
  -- The pipeline's own checks
  UNION ALL
  SELECT 15, 'quality_checks: total of all four counts', 0,
         (SELECT sum(duplicate_observations + duplicate_population_years
                     + observations_without_series + current_rows_missing_from_all)
          FROM silver.quality_checks), 'FAIL'
)
SELECT id, check_name, expected, actual,
       CASE WHEN actual = expected THEN 'PASS' ELSE if_different END AS result
FROM checks
ORDER BY id;
