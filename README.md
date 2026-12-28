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

1. Run `setup/setup.sql` in the SQL editor. It creates the `rearc_quest_prod` catalog. To use another name, change it there and in `databricks.yml`.
2. Sign in: `databricks auth login --host https://<your-workspace-url>`
3. Set the contact email. BLS requires one, and job failures are sent to it.
   - macOS or Linux: `export BUNDLE_VAR_contact_email=data-team@example.com`
   - Windows PowerShell: `$env:BUNDLE_VAR_contact_email = "data-team@example.com"`
4. Deploy, then run once:

   ```
   databricks bundle validate --target prod
   databricks bundle deploy --target prod
   databricks bundle run rearc_quest_daily --target prod
   ```

The run should end with all three tasks green. The daily schedule is then on.

5. Add the dashboard, Genie space and alert. In `databricks.yml`, uncomment the line `- resources/analytics/*.yml`, then deploy again. This comes second because they need the Gold tables to exist. If your SQL warehouse is not called `Serverless Starter Warehouse`, change the name under `warehouse_id`.
6. Give analysts access. Put your group's name in `setup/analyst_access.sql` and run it, then share the dashboard and Genie space with the group. Members also need permission to use the SQL warehouse.

Always deploy prod as the same user or service principal. A second identity would create a second pipeline, which would fail because a table can belong to only one pipeline.

## What people can use

| For | Use | Notes |
|---|---|---|
| Anyone | Dashboard: Productivity and population | Filter best years by sector, measure and unit |
| Anyone | Genie space with the same name | Ask questions in plain English. Check important figures against the dashboard |
| Analysts | The `gold` schema | Read-only |

The dashboard and Genie space read Gold only. The dashboard uses each viewer's own access.

## Automatic deployment

`.github/workflows/deploy.yml` works in this order:

```
pull request   tests + validation
merge to main  tests + validation -> staging -> approval -> prod
```

Each deployment runs the real job, so a wrong answer in staging stops the release. Run `setup/setup.sql` once more with the name `rearc_quest_staging` before the first merge.

In GitHub, create two environments, `staging` and `prod`. Add required reviewers to `prod`; without them, prod deploys straight after staging. Then set:

| Setting | Type | Value |
|---|---|---|
| `DATABRICKS_HOST` | Variable | Workspace URL |
| `CONTACT_EMAIL` | Variable | Same email as above |
| `DATABRICKS_TOKEN` | Secret in each environment | Token of the identity that deploys there |

Use a different service principal for each environment, so the staging one cannot change prod. Replace the tokens with GitHub OIDC when you can, so there are no stored secrets to rotate.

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
- **Change an answer:** edit `src/pipeline/gold.sql` and `src/checks/gold_pyspark_check.py` together. If a column changes, update `src/analytics` and `resources/analytics/genie.yml` too.
- **Change the schedule:** edit `resources/job.yml`.
- **Test your own copy:** run `setup/setup.sql` with the name `rearc_quest_dev`, then deploy with `--target dev`. Names get your prefix and the schedule stays paused.
- **Run the tests:** `pip install pytest requests pyyaml`, then `pytest`. They need no workspace.
