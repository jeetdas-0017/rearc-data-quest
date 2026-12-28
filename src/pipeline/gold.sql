-- Gold: one table per quest question. This SQL is the primary version.
-- src/checks/gold_pyspark_check.py holds the PySpark alternative and compares the two.

-- Question 1: mean and standard deviation of the US population, 2013 to 2018
CREATE OR REFRESH MATERIALIZED VIEW gold.population_summary (
  CONSTRAINT all_six_years_present EXPECT (years_counted = 6) ON VIOLATION FAIL UPDATE
)
COMMENT 'Mean and standard deviation of annual US population, 2013-2018 inclusive'
AS SELECT
  MIN(year) AS first_year,
  MAX(year) AS last_year,
  COUNT(*) AS years_counted,
  ROUND(AVG(population), 2) AS mean_population,
  ROUND(STDDEV_SAMP(population), 2) AS stddev_sample,
  ROUND(STDDEV_POP(population), 2) AS stddev_population
FROM silver.population
WHERE year BETWEEN 2013 AND 2018;

-- Question 2: the year with the largest sum of quarterly values, for every series
CREATE OR REFRESH MATERIALIZED VIEW gold.best_year (
  CONSTRAINT label_present EXPECT (series_title IS NOT NULL)
)
COMMENT 'Best year per series. Sums Q01-Q04, or uses Q05 when a series has no quarterly rows. Ties go to the latest year.'
AS WITH basis AS (
  SELECT series_id, MAX(NOT is_annual_average) AS has_quarters
  FROM silver.observations
  GROUP BY series_id
),
yearly AS (
  SELECT o.series_id, b.has_quarters, o.year,
         SUM(o.value) AS value, COUNT(*) AS periods_counted
  FROM silver.observations o
  JOIN basis b ON o.series_id = b.series_id
  -- Keep quarters when the series has them, otherwise keep the annual average
  WHERE o.is_annual_average <> b.has_quarters
  GROUP BY o.series_id, b.has_quarters, o.year
),
ranked AS (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY series_id ORDER BY value DESC, year DESC) AS position,
         COUNT(*) OVER (PARTITION BY series_id, value) AS years_with_this_value
  FROM yearly
)
SELECT
  r.series_id,
  s.series_title,
  r.year AS best_year,
  r.value,
  CASE WHEN r.has_quarters THEN 'sum of quarters' ELSE 'annual average' END AS basis,
  r.periods_counted,
  r.years_with_this_value > 1 AS is_tied,
  s.sector_name,
  s.measure,
  s.unit
FROM ranked r
LEFT JOIN silver.series s ON r.series_id = s.series_id
WHERE r.position = 1;

-- Question 3: PRS30006032 in Q01 of each year, with that year's population
CREATE OR REFRESH MATERIALIZED VIEW gold.series_with_population (
  CONSTRAINT value_present EXPECT (value IS NOT NULL)
)
COMMENT 'PRS30006032, Q01, by year. Population is NULL for years the source does not cover.'
AS SELECT o.series_id, o.year, o.period, o.value, p.population
FROM silver.observations o
LEFT JOIN silver.population p ON o.year = p.year
WHERE o.series_id = 'PRS30006032' AND o.period = 'Q01';

-- Guard: best_year must hold exactly one row for every series
CREATE OR REFRESH MATERIALIZED VIEW gold.best_year_check (
  CONSTRAINT one_row_per_series
    EXPECT (row_count = series_expected AND series_found = series_expected)
    ON VIOLATION FAIL UPDATE
)
COMMENT 'Fails the update if best_year has missing or extra rows'
AS SELECT
  (SELECT COUNT(*) FROM gold.best_year) AS row_count,
  (SELECT COUNT(DISTINCT series_id) FROM gold.best_year) AS series_found,
  (SELECT COUNT(DISTINCT series_id) FROM silver.observations) AS series_expected;
