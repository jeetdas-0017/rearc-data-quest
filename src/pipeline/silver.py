"""Silver: trimmed, typed, de-duplicated tables built from Bronze.

Bronze keeps every file version it has ever seen. Silver uses only the newest
version of each file, because BLS republishes whole files with revisions.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F


def latest(table):
    """Rows from the newest file version, with every source column trimmed."""
    df = spark.read.table(f"bronze.{table}")
    newest = df.agg(
        F.max_by("_source_file", F.struct("_source_modified_at", "_source_file"))
        .alias("_source_file")
    )
    df = df.join(F.broadcast(newest), "_source_file", "left_semi")
    columns = [c for c in df.columns if not c.startswith("_")]
    # Empty strings become NULL so that "missing" is only ever represented one way.
    return df.select(*[F.expr(f"nullif(trim(`{c}`), '')").alias(c) for c in columns])


@dp.materialized_view(
    name="silver.observations",
    comment="One row per series, year and period. Q05 is the annual average, not a quarter.",
)
@dp.expect_all_or_drop({
    "series_id_present": "series_id IS NOT NULL",
    "year_valid": "year BETWEEN 1900 AND 2100",
    "period_valid": "period IN ('Q01', 'Q02', 'Q03', 'Q04', 'Q05')",
    "value_numeric": "value IS NOT NULL",
})
def observations():
    # try_cast turns unreadable text into NULL, which the rules above then drop and count.
    # pr.data.1.AllData already contains every row of pr.data.0.Current.
    return latest("pr_data_all").select(
        "series_id",
        F.expr("try_cast(year AS INT)").alias("year"),
        "period",
        F.expr("try_cast(value AS DECIMAL(18, 3))").alias("value"),
        "footnote_codes",
        (F.col("period") == "Q05").alias("is_annual_average"),
    )


@dp.materialized_view(
    name="silver.series",
    comment="One row per series, with BLS codes replaced by readable text",
)
@dp.expect_or_drop("series_id_present", "series_id IS NOT NULL")
@dp.expect_all({
    "title_present": "series_title IS NOT NULL",
    "all_codes_matched": "sector_name IS NOT NULL AND worker_class IS NOT NULL "
                         "AND measure IS NOT NULL AND unit IS NOT NULL "
                         "AND seasonality IS NOT NULL",
})
def series():
    sector = latest("pr_sector").select("sector_code", "sector_name")
    worker_class = latest("pr_class").select(
        "class_code", F.col("class_text").alias("worker_class"))
    measure = latest("pr_measure").select(
        "measure_code", F.col("measure_text").alias("measure"))
    duration = latest("pr_duration").select(
        "duration_code", F.col("duration_text").alias("unit"))
    seasonal = latest("pr_seasonal").select(
        F.col("seasonal_code").alias("seasonal"),
        F.col("seasonal_text").alias("seasonality"))
    # Left joins: an unknown code should fail a rule, not make the series disappear.
    return (
        latest("pr_series")
        .join(sector, "sector_code", "left")
        .join(worker_class, "class_code", "left")
        .join(measure, "measure_code", "left")
        .join(duration, "duration_code", "left")
        .join(seasonal, "seasonal", "left")
        .select("series_id", "series_title", "sector_name", "worker_class",
                "measure", "unit", "duration_code", "seasonality")
    )


POPULATION_SCHEMA = """data ARRAY<STRUCT<
    `Nation ID`: STRING, `Nation`: STRING, `Year`: INT, `Population`: DOUBLE>>"""


@dp.materialized_view(
    name="silver.population",
    comment="US population by year (ACS 1-year estimates). The source has no 2020 row.",
)
@dp.expect_all_or_drop({
    "year_valid": "year BETWEEN 1900 AND 2100",
    "population_positive": "population > 0",
})
def population():
    return (
        latest("us_population")
        .select(F.explode(F.from_json("value", POPULATION_SCHEMA)["data"]).alias("r"))
        .select(
            F.col("r")["Year"].alias("year"),
            F.col("r")["Nation ID"].alias("nation_id"),
            F.col("r")["Nation"].alias("nation"),
            F.col("r")["Population"].cast("bigint").alias("population"),
        )
    )


@dp.materialized_view(
    name="silver.quality_checks",
    comment="One row of cross-table checks. Every count should be 0.",
)
@dp.expect_all_or_fail({
    "no_duplicate_observations": "duplicate_observations = 0",
    "no_duplicate_population_years": "duplicate_population_years = 0",
})
@dp.expect_all({
    "every_series_described": "observations_without_series = 0",
    "current_inside_all_data": "current_rows_missing_from_all = 0",
})
def quality_checks():
    keys = ["series_id", "year", "period"]
    obs = spark.read.table("silver.observations")
    known = spark.read.table("silver.series")
    pop = spark.read.table("silver.population")
    current = latest("pr_data_current").select(
        "series_id", F.expr("try_cast(year AS INT)").alias("year"), "period",
        F.expr("try_cast(value AS DECIMAL(18, 3))").alias("value"))

    def count(df, name):
        return df.agg(F.count("*").alias(name))

    return (
        count(obs.groupBy(keys).count().where("count > 1"), "duplicate_observations")
        .crossJoin(count(pop.groupBy("year").count().where("count > 1"),
                         "duplicate_population_years"))
        .crossJoin(count(obs.join(known, "series_id", "left_anti"),
                         "observations_without_series"))
        .crossJoin(count(current.join(obs, keys + ["value"], "left_anti"),
                         "current_rows_missing_from_all"))
    )
