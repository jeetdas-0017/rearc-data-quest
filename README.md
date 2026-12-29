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

## First deployment

You need a Databricks workspace with Unity Catalog and serverless compute, permission to create a catalog, and the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html). The workspace must be able to reach `download.bls.gov` and `honolulu-api.datausa.io`.

`databricks.yml` and `resources/` define the pipeline and job once. The target you deploy to decides the catalog, the name prefix and whether the schedule is on:

| Target | Catalog | Deployed by | Schedule |
|---|---|---|---|
| `dev` | `rearc_quest_dev` | a pull request | paused |
| `staging` | `rearc_quest_staging` | a merge to `main` | paused |
| `prod` | `rearc_quest_prod` | your approval, after staging passes | daily, 9:45 AM Eastern |

1. **Catalogs:** run `setup/setup.sql` once for each catalog, changing the name at the top.
2. **GitHub:** create three environments, `dev`, `staging` and `prod`. Add required reviewers to `prod`; without them, prod deploys straight after staging. Then set:

   | Setting | Type | Value |
   |---|---|---|
   | `DATABRICKS_HOST` | Repository variable | Workspace URL |
   | `CONTACT_EMAIL` | Repository variable | BLS requires one, and job failures are sent to it |
   | `DATABRICKS_TOKEN` | Secret in each environment | Token of the identity that deploys there |

3. **Deploy:** merge to `main` and approve prod. All three tasks in each job should be green.
4. **Reports:** in prod, create the dashboard, Genie space and alert in the Databricks UI.
5. **Analysts:** set the catalog and group at the top of `setup/analyst_access.sql` and run it.

To deploy without GitHub, sign in with `databricks auth login`, then run `databricks bundle deploy --target prod` and `databricks bundle run rearc_quest_daily --target prod`. Set the email first in the variable `BUNDLE_VAR_contact_email`.

Always deploy an environment as the same user or service principal. A second identity would create a second pipeline, which would fail because a table can belong to only one pipeline.

## What people can use

| For | Use | Notes |
|---|---|---|
| Anyone | Dashboard: Productivity and population | Filter best years by sector, measure and unit |
| Anyone | Genie space with the same name | Ask questions in plain English. Check important figures against the dashboard |
| Analysts | The `gold` schema | Read-only |

The dashboard and Genie space read Gold only. The dashboard uses each viewer's own access.

## Making a change

```
pull request   tests + validation -> dev
merge to main  tests + validation -> staging -> approval -> prod
```

1. Create a branch, edit the code and open a pull request into `main`. GitHub deploys it to dev and runs the job.
2. If the checks are green, merge. GitHub deploys to staging and runs the job there.
3. Run the four scripts in `data_testing` on staging if the change affects the data, then approve prod in GitHub.

Every deployment runs the real job, so a wrong answer stops the release. Do not edit the pipelines or jobs in the Databricks UI: the next deployment overwrites those edits. To undo a release, revert the merge on GitHub and approve prod again.

Dev is shared, so the last pull request deployed is the one running there.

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
- **Change the schedule:** edit `resources/job.yml`.
- **Run the tests:** `pip install pytest requests`, then `pytest`. They need no workspace.
