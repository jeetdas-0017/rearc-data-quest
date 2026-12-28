# Databricks notebook source
# MAGIC %md
# MAGIC # Gold in PySpark, checked against the SQL version
# MAGIC Run after the pipeline. Each cell builds one answer in PySpark and stops
# MAGIC with an error if it differs from the Gold table that SQL produced.

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "rearc_quest_dev")
CATALOG = dbutils.widgets.get("catalog")

observations = spark.read.table(f"{CATALOG}.silver.observations")
series = spark.read.table(f"{CATALOG}.silver.series")
population = spark.read.table(f"{CATALOG}.silver.population")


def check(name, pyspark_df):
    """Compare rows in both directions, so extra and missing rows are both caught."""
    sql_df = spark.read.table(f"{CATALOG}.gold.{name}").select(pyspark_df.columns)
    only_sql = sql_df.exceptAll(pyspark_df).count()
    only_pyspark = pyspark_df.exceptAll(sql_df).count()
    if only_sql or only_pyspark:
        raise ValueError(f"{name}: {only_sql} rows only in SQL, {only_pyspark} only in PySpark")
    print(f"{name}: SQL and PySpark match ({pyspark_df.count()} rows)")

# COMMAND ----------

# MAGIC %md ## Question 1

# COMMAND ----------

population_summary = population.where(F.col("year").between(2013, 2018)).agg(
    F.min("year").alias("first_year"),
    F.max("year").alias("last_year"),
    F.count("*").alias("years_counted"),
    F.round(F.avg("population"), 2).alias("mean_population"),
    F.round(F.stddev_samp("population"), 2).alias("stddev_sample"),
    F.round(F.stddev_pop("population"), 2).alias("stddev_population"),
)
check("population_summary", population_summary)
population_summary.show(truncate=False)

# COMMAND ----------

# MAGIC %md ## Question 2

# COMMAND ----------

by_series = Window.partitionBy("series_id")
best_first = by_series.orderBy(F.desc("value"), F.desc("year"))

best_year = (
    observations
    .withColumn("has_quarters", F.max(~F.col("is_annual_average")).over(by_series))
    .where(F.col("is_annual_average") != F.col("has_quarters"))
    .groupBy("series_id", "has_quarters", "year")
    .agg(F.sum("value").alias("value"), F.count("*").alias("periods_counted"))
    .withColumn("position", F.row_number().over(best_first))
    .withColumn("is_tied", F.count("*").over(Window.partitionBy("series_id", "value")) > 1)
    .where("position = 1")
    .join(series, "series_id", "left")
    .select(
        "series_id", "series_title", F.col("year").alias("best_year"), "value",
        F.when(F.col("has_quarters"), "sum of quarters")
        .otherwise("annual average").alias("basis"),
        "periods_counted", "is_tied", "sector_name", "measure", "unit",
    )
)
check("best_year", best_year)
best_year.orderBy("series_id").show(10, truncate=False)

# COMMAND ----------

# MAGIC %md ## Question 3

# COMMAND ----------

series_with_population = (
    observations
    .where((F.col("series_id") == "PRS30006032") & (F.col("period") == "Q01"))
    .join(population.select("year", "population"), "year", "left")
    .select("series_id", "year", "period", "value", "population")
)
check("series_with_population", series_with_population)
series_with_population.orderBy("year").show(50, truncate=False)
