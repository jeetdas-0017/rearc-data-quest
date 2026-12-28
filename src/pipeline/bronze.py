"""Bronze: source rows as received, plus where each row came from.

Settings (pipeline configuration):
  bls_path         folder holding the BLS files
  population_path  folder holding us_population.json
Sub-folders are searched too, so the same code reads the flat `manual` volume
now and the versioned `raw` volume later.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

BLS_PATH = spark.conf.get("bls_path")
POPULATION_PATH = spark.conf.get("population_path")

DATA_COLUMNS = ["series_id", "year", "period", "value", "footnote_codes"]

# table name: (source file, key columns, columns that must exist)
BLS_TABLES = {
    "pr_data_all": ("pr.data.1.AllData", ["series_id", "year", "period"], DATA_COLUMNS),
    "pr_data_current": ("pr.data.0.Current", ["series_id", "year", "period"], DATA_COLUMNS),
    "pr_series": ("pr.series", ["series_id"],
                  ["series_id", "sector_code", "class_code", "measure_code",
                   "duration_code", "seasonal", "series_title"]),
    "pr_class": ("pr.class", ["class_code"], ["class_code", "class_text"]),
    "pr_duration": ("pr.duration", ["duration_code"], ["duration_code", "duration_text"]),
    "pr_footnote": ("pr.footnote", ["footnote_code"], ["footnote_code", "footnote_text"]),
    "pr_measure": ("pr.measure", ["measure_code"], ["measure_code", "measure_text"]),
    "pr_period": ("pr.period", ["period"], ["period", "period_name"]),
    "pr_seasonal": ("pr.seasonal", ["seasonal_code"], ["seasonal_code", "seasonal_text"]),
    "pr_sector": ("pr.sector", ["sector_code"], ["sector_code", "sector_name"]),
}

# Landed for reference only, so they need no table.
DOCUMENTATION_FILES = ["pr.txt", "pr.contacts"]


def lineage():
    return [
        F.col("_metadata.file_path").alias("_source_file"),
        F.col("_metadata.file_modification_time").alias("_source_modified_at"),
        F.current_timestamp().alias("_ingested_at"),
    ]


def read_bls(file_name, required):
    df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("sep", "\t")
        .option("header", "true")
        .option("pathGlobFilter", file_name)
        # The folders hold no key=value partitions, so don't look for any.
        .option("cloudFiles.partitionColumns", "")
        .load(BLS_PATH)
    )
    # BLS pads its headers ("series_id        "), and Delta rejects spaces in
    # column names. Only the names are cleaned here; values stay untouched.
    columns = {c: c.strip().lower() for c in df.columns}
    missing = set(required) - set(columns.values())
    if missing:
        raise ValueError(f"{file_name} is missing columns: {sorted(missing)}")
    return df.select(*[F.col(f"`{c}`").alias(n) for c, n in columns.items()], *lineage())


def create_bls_table(table, file_name, keys, required):
    # Bronze only records rule failures. Silver decides what to drop.
    rules = {f"{k}_not_null": f"{k} IS NOT NULL AND trim({k}) <> ''" for k in keys}
    rules["matches_schema"] = "_rescued_data IS NULL"

    @dp.table(name=f"bronze.{table}", comment=f"BLS {file_name}, rows as received")
    @dp.expect_all(rules)
    def bronze_table():
        return read_bls(file_name, required)


for table, (file_name, keys, required) in BLS_TABLES.items():
    create_bls_table(table, file_name, keys, required)


@dp.table(name="bronze.us_population", comment="Population API response, one row per file")
@dp.expect("has_records", "get_json_object(value, '$.data[0]') IS NOT NULL")
def us_population():
    # Kept as one string: its field names contain spaces, so Silver parses it.
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("wholeText", "true")
        .option("pathGlobFilter", "us_population.json")
        .option("cloudFiles.partitionColumns", "")
        .schema("value STRING")
        .load(POPULATION_PATH)
        .select("value", *lineage())
    )


# The rules only warn: Silver keeps using the last good version of a removed
# file, because stale figures are better than empty tables. A person decides
# whether a new file needs a table.
@dp.materialized_view(
    name="ops.source_files",
    comment="One row per BLS file: whether it is still published and which table uses it",
)
@dp.expect_all({
    "every_file_has_a_table": "status <> 'new file, no table'",
    "no_used_file_removed": "status <> 'removed by BLS, last version kept'",
    "every_file_landed": "status <> 'never landed'",
})
def source_files():
    expected = [(file_name, table) for table, (file_name, _, _) in BLS_TABLES.items()]
    expected += [(file_name, "documentation") for file_name in DOCUMENTATION_FILES]
    expected = spark.createDataFrame(expected, "file_name STRING, used_by STRING")

    # The newest log row for a file is its current state.
    latest = (
        spark.read.table("ops.ingestion_log")
        .where("source = 'bls_pr'")
        .groupBy("file_name")
        .agg(F.max_by(F.struct("action", "source_modified", "logged_at"), "logged_at")
             .alias("log"))
    )
    removed = F.col("log.action") == "removed"
    return (
        expected.join(latest, "file_name", "full_outer")
        .select(
            "file_name",
            "used_by",
            F.when(F.col("log").isNull(), "never landed")
            .when(removed & F.col("used_by").isNull(), "removed by BLS, was not used")
            .when(removed, "removed by BLS, last version kept")
            .when(F.col("used_by").isNull(), "new file, no table")
            .otherwise("ok").alias("status"),
            F.col("log.source_modified").alias("source_modified"),
            F.col("log.logged_at").alias("last_change_logged_at"),
        )
    )
