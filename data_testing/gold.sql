-- Gold checks: each answer is worked out again from Silver in a different way.
-- Change the catalog name below to test dev, staging or prod.
--   PASS  = as expected
--   CHECK = differs from December 2026. Normal after a source update.
--   FAIL  = a problem to fix
USE CATALOG IDENTIFIER(:catalog);

WITH six_years AS (
  SELECT CAST(population AS DOUBLE) AS population
  FROM silver.population
  WHERE year BETWEEN 2013 AND 2018
),
average AS (
  SELECT sum(population) / count(*) AS mean, count(*) AS n FROM six_years
),
-- The standard deviation formula written out, instead of the built-in function
spread AS (
  SELECT max(a.mean) AS mean,
         sqrt(sum(power(p.population - a.mean, 2)) / (max(a.n) - 1)) AS sample_sd,
         sqrt(sum(power(p.population - a.mean, 2)) / max(a.n)) AS population_sd
  FROM six_years p CROSS JOIN average a
),
quarter_totals AS (
  SELECT series_id, year, sum(value) AS total, 'sum of quarters' AS basis
  FROM silver.observations
  WHERE period IN ('Q01', 'Q02', 'Q03', 'Q04')
  GROUP BY series_id, year
),
yearly AS (
  SELECT * FROM quarter_totals
  UNION ALL
  -- Series with no quarters at all use the annual average.
  SELECT o.series_id, o.year, o.value, 'annual average'
  FROM silver.observations o
  LEFT ANTI JOIN quarter_totals q ON q.series_id = o.series_id
  WHERE o.period = 'Q05'
),
checks AS (
  -- Question 1
  SELECT 1 AS id, 'Q1: years used for the mean and standard deviation' AS check_name,
         6 AS expected,
         (SELECT max(years_counted) FROM gold.population_summary) AS actual,
         'FAIL' AS if_different
  UNION ALL
  SELECT 2, 'Q1: summary rows that match the recalculated figures', 1,
         (SELECT count(*) FROM gold.population_summary g CROSS JOIN spread s
          WHERE abs(g.mean_population - s.mean) <= 0.01
            AND abs(g.stddev_sample - s.sample_sd) <= 0.01
            AND abs(g.stddev_population - s.population_sd) <= 0.01), 'FAIL'
  -- Question 2
  UNION ALL
  SELECT 3, 'Q2: one row for every series',
         (SELECT count(DISTINCT series_id) FROM silver.observations),
         (SELECT count(*) FROM gold.best_year), 'FAIL'
  UNION ALL
  SELECT 4, 'Q2: repeated series', 0,
         (SELECT count(*) - count(DISTINCT series_id) FROM gold.best_year), 'FAIL'
  UNION ALL
  SELECT 5, 'Q2: rows whose value or basis differs from Silver', 0,
         (SELECT count(*) FROM gold.best_year g
          LEFT ANTI JOIN yearly y
            ON y.series_id = g.series_id AND y.year = g.best_year
           AND y.total = g.value AND y.basis = g.basis), 'FAIL'
  UNION ALL
  SELECT 6, 'Q2: series where another year has a higher value', 0,
         (SELECT count(DISTINCT g.series_id) FROM gold.best_year g
          JOIN yearly y ON y.series_id = g.series_id
          WHERE y.total > g.value), 'FAIL'
  UNION ALL
  SELECT 7, 'Q2: ties that did not go to the latest year', 0,
         (SELECT count(DISTINCT g.series_id) FROM gold.best_year g
          JOIN yearly y ON y.series_id = g.series_id
          WHERE y.total = g.value AND y.year > g.best_year), 'FAIL'
  UNION ALL
  SELECT 8, 'Q2: series that use the annual average', 54,
         (SELECT count(*) FROM gold.best_year WHERE basis = 'annual average'), 'CHECK'
  -- Question 3
  UNION ALL
  SELECT 9, 'Q3: one row for every PRS30006032 Q01 value',
         (SELECT count(*) FROM silver.observations
          WHERE series_id = 'PRS30006032' AND period = 'Q01'),
         (SELECT count(*) FROM gold.series_with_population), 'FAIL'
  UNION ALL
  SELECT 10, 'Q3: rows for another series or period', 0,
         (SELECT count(*) FROM gold.series_with_population
          WHERE series_id <> 'PRS30006032' OR period <> 'Q01'), 'FAIL'
  UNION ALL
  SELECT 11, 'Q3: values that differ from Silver', 0,
         (SELECT count(*) FROM gold.series_with_population g
          LEFT ANTI JOIN silver.observations o
            ON o.series_id = g.series_id AND o.year = g.year
           AND o.period = g.period AND o.value = g.value), 'FAIL'
  UNION ALL
  -- <=> also compares NULLs: a year Silver lacks must stay NULL, not be filled in.
  SELECT 12, 'Q3: population that differs from Silver', 0,
         (SELECT count(*) FROM gold.series_with_population g
          LEFT JOIN silver.population p ON p.year = g.year
          WHERE NOT (g.population <=> p.population)), 'FAIL'
  UNION ALL
  SELECT 13, 'Q3: rows with a population', 11,
         (SELECT count(population) FROM gold.series_with_population), 'CHECK'
)
SELECT id, check_name, expected, actual,
       CASE WHEN actual = expected THEN 'PASS' ELSE if_different END AS result
FROM checks
ORDER BY id;
