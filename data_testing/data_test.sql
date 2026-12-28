
SELECT 'bronze.pr_data_all' AS item, count(*) AS result FROM rearc_quest_staging.bronze.pr_data_all
UNION ALL SELECT 'gold.best_year', count(*) FROM rearc_quest_staging.gold.best_year
UNION ALL SELECT 'gold.series_with_population', count(*) FROM rearc_quest_staging.gold.series_with_population;