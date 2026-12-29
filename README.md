# BLS productivity and US population pipeline

Loads the BLS productivity (`pr`) files and US population figures into Databricks every day, and answers three questions in Gold tables. `PROCESS.md` explains why it is built this way.

```
rearc_quest_daily (job, 9:45 AM Eastern)
  ingest_raw        downloads new or changed files  ->  landing.raw volume
  refresh_pipeline  bronze -> silver -> gold
  check_gold        rebuilds each answer in PySpark and fails if any row differs
```

| Table | Answer |
|---|---|
| `gold.population_summary` | Mean and standard deviation of US population, 2013-2018 |
| `gold.best_year` | Best year for every BLS series, with a readable title |
| `gold.series_with_population` | PRS30006032 in Q01 of each year, with that year's population |

## Setup

You need a Databricks workspace with Unity Catalog and serverless compute, and permission to create a catalog. The workspace must be able to reach `download.bls.gov` and `honolulu-api.datausa.io`.

Pipelines and jobs are created in the Databricks UI, once for each environment:

| | dev | staging | prod |
|---|---|---|---|
| Catalog | `rearc_quest_dev` | `rearc_quest_staging` | `rearc_quest_prod` |
| Git folder | `rearc-data-quest` | `rearc-staging` | `rearc-prod` |
| Branch | the one being worked on | `main` | `prod` |
| Job schedule | paused | paused | daily, 9:45 AM Eastern |

For each environment:

1. **Catalog:** set the name at the top of `setup/setup.sql` and run it.
2. **Git folder:** create it from this repository and choose the branch.
3. **Pipeline:** create a serverless, triggered ETL pipeline. Use `src/pipeline` in the Git folder as both the root folder and the source path. Set the default catalog before the first run, and the default schema to `bronze`. Add two settings:
   - `bls_path`: `/Volumes/<catalog>/landing/raw/bls/pr/`
   - `population_path`: `/Volumes/<catalog>/landing/raw/population/`
4. **Job:** add the parameters `catalog` and `contact_email`, a failure email, and three tasks in this order: the notebook `src/landing/ingest_raw`, the pipeline, and the notebook `src/checks/gold_pyspark_check`. BLS requires a contact email.
5. **Run the job.** All three tasks should be green. In prod, then turn on the schedule.

A pipeline cannot move to another catalog, and a table can belong to only one pipeline, so never share one between environments.

In prod, also create the dashboard, Genie space and alert. To give analysts access, set the catalog and group at the top of `setup/analyst_access.sql` and run it.

## What people can use

| For | Use | Notes |
|---|---|---|
| Anyone | Dashboard: Productivity and population | Filter best years by sector, measure and unit |
| Anyone | Genie space with the same name | Ask questions in plain English. Check important figures against the dashboard |
| Analysts | The `gold` schema | Read-only |

The dashboard and Genie space read Gold only. The dashboard uses each viewer's own access.

## Making a change

1. Create a branch in `rearc-data-quest`, edit the code and run the dev job.
2. Commit, open a pull request and merge it into `main`.
3. Choose **Pull** in `rearc-staging`. Run the staging job, then the four scripts in `data_testing`.
4. If everything passes, merge `main` into `prod`, choose **Pull** in `rearc-prod` and run the prod job.

Nothing is deployed automatically. Pipeline and job settings are not stored in Git, so change them in all three environments.

## When something goes wrong

Failure emails name the task. Fix the cause, then choose **Repair run** on the job.

| Symptom | Meaning | What to do |
|---|---|---|
| `ingest_raw`: 403 | BLS rejected the request | Check that `contact_email` is a real address |
| `ingest_raw`: listing format changed | The BLS page looks different | Update `LISTING_LINE` in `src/landing/ingest_raw.py`. Nothing was marked as removed |
| `refresh_pipeline`: missing columns | BLS renamed or dropped a column | Compare the new file in `landing.raw` with `BLS_TABLES` in `src/pipeline/bronze.py` |
| `refresh_pipeline`: duplicate rule failed | A key appears twice, so sums would be wrong | Query `silver.quality_checks`, then the affected file |
| `refresh_pipeline`: `all_six_years_present` failed | The population source lost a year | Check the newest file in `landing.raw/population` |
| `check_gold` failed | SQL and PySpark disagree | Someone changed one version and not the other |
| Error after changing `bls_path` or `population_path` | Old streaming checkpoint | Run the pipeline once with a full refresh |

**New or removed BLS files** do not fail the job. The alert emails you once when this happens. To see which file it is: `SELECT * FROM ops.source_files WHERE status <> 'ok'`.

## Common changes

- **Add a BLS file:** add one line to `BLS_TABLES` in `src/pipeline/bronze.py`.
- **Change an answer:** edit `src/pipeline/gold.sql` and `src/checks/gold_pyspark_check.py` together. If a column changes, update the dashboard and Genie space too.
- **Change the schedule:** edit the prod job in the Databricks UI.
- **Run the tests:** `pip install pytest requests`, then `pytest`. They need no workspace.
