# BLS productivity and US population pipeline

This project loads the BLS productivity (`pr`) files and US population figures into Databricks every day, and answers three questions in Gold tables. This one document covers the thinking behind it and how to run it.

- **Why it is built this way:** [Approach](#approach), [Assumptions](#assumptions), [Architecture](#architecture), [Decisions](#decisions-where-the-brief-was-open), [Trade-offs](#trade-offs-before-real-production), [Next stages](#next-stages), [AI usage](#ai-usage), [Retrospective](#retrospective)
- **How to run it:** [Setup](#setup), [What people can use](#what-people-can-use), [Making a change](#making-a-change), [When something goes wrong](#when-something-goes-wrong)

## The answers

| Question | Table | Result, December 2026 |
|---|---|---|
| Mean and standard deviation of US population, 2013-2018 | `gold.population_summary` | Mean 322,069,808. Sample standard deviation 4,158,441 |
| Best year for every BLS series | `gold.best_year` | One row for each of 337 series, with a readable title. Seven have a tied best year |
| PRS30006032 in Q01 of each year, with that year's population | `gold.series_with_population` | One row per year. Population is empty where the source has none |

## Approach

**1. Look at the data before writing code.** The files hold details that would quietly give wrong answers:

| What the data showed | What it changed |
|---|---|
| Q05 is an annual average, not a fifth quarter | It is left out of the best-year sum |
| 54 series have only Q05 rows | They need their own rule, or they would have no answer |
| Every row of `pr.data.0.Current` is also in `pr.data.1.AllData` | Only AllData is used, because loading both would double-count |
| Column names and values are padded with spaces | Names are cleaned in Bronze and values in Silver. Otherwise `PRS30006032` would match nothing |
| The population source has no 2020 row | The year is kept with an empty population, not dropped or estimated |

**2. Ask what happens on the second run.** Loading files once is easy. The harder part is a source that adds, revises or removes files, so ingestion was designed around those cases.

**3. Give each layer one job.** Landing keeps the original files, Bronze shows what was received, Silver decides what is valid, and Gold answers the questions. When a number looks wrong, it can be traced back one layer at a time.

**4. Do not trust an answer worked out only once.** Every answer exists in SQL and in PySpark, and the daily job fails if they differ. This caught a real error, described under [AI usage](#ai-usage).

**5. Build it for the people who take over.** Settings are in code, failures are emailed, and each likely failure has a fix listed below.

## Assumptions

| Assumption | If it is wrong |
|---|---|
| "All its quarters" means Q01 to Q04 | Best years would need to be worked out again with Q05 included |
| BLS changes a file's date or size when it changes the content | A silent change would be missed until the next normal one |
| The newest version of a file replaces older ones completely | Rows missing from the newest file would be lost from Silver, although Bronze still has them |
| A BLS file that disappears may come back, so its last version stays in use | Figures could be out of date. `ops.source_files` flags this |
| Once a day is often enough. BLS stamps its files 8:30 AM Eastern, so the job runs at 9:45 | Change the schedule in `resources/job.yml` |
| Readers do not know BLS codes, so every series has a title, sector, measure and unit | Nothing breaks. The original `series_id` is kept too |
| The client has Unity Catalog and serverless compute | The setup would need changes |

## Architecture

```
BLS folder, population API -> landing.raw (volume) -> bronze -> silver -> gold
        ingest_raw notebook                  Spark Declarative Pipeline

rearc_quest_daily (job, 9:45 AM Eastern)
  ingest_raw        downloads new or changed files
  refresh_pipeline  bronze -> silver -> gold
  check_gold        rebuilds each answer in PySpark and fails if any row differs
```

| Layer | Choice | Why |
|---|---|---|
| Landing | A notebook, outside the pipeline | It downloads files over HTTP and keeps its own log. A declarative pipeline defines tables |
| Bronze | Streaming tables | Auto Loader loads each file path once, so nothing is processed twice. Values stay as text, exactly as received |
| Silver | Materialized views | BLS republishes whole files with revised values. Recalculating from the newest version means an old value is never counted next to its correction |
| Gold | Materialized views, one per question | SQL is primary because each is a short aggregation that analysts can read and change. `src/checks/gold_pyspark_check.py` is the PySpark version |

**Data quality.** Each layer reacts differently to a problem:

- **Bronze** stops if a required column is missing. It counts empty keys but keeps the rows, so it shows what BLS really sent.
- **Silver** drops and counts rows with a bad key, year, period or value. Duplicate keys stop the update.
- **Gold** stops if a population year is missing, or if `best_year` does not have exactly one row per series.

### Re-running ingestion

| Source change | What happens |
|---|---|
| Nothing | Date and size match the log, so no BLS file is downloaded |
| File added | Found from the folder listing and landed. `ops.source_files` flags it if no table uses it |
| File changed | Landed in its own versioned folder. Silver switches to the newest version |
| Rows removed from a file | They disappear from Silver, for the same reason |
| File removed | Logged and flagged. Tables keep its last version |
| Page unreadable | The run stops, so missing lines are not mistaken for removed files |

The population API gives no modified date, so it is fetched each run and landed only if its records changed.

### Making it deployable

The pipeline, job and schedule are defined once in a Databricks bundle: `databricks.yml` and `resources/`. GitHub Actions deploys them to dev, staging and prod. Each has its own catalog, so a test cannot change prod data. The catalog script is separate because creating catalogs is usually an administrator's job.

For a short time each environment ran from its own Git folder, set up by hand in the Databricks UI. It needed fewer files, but settings were not in Git and nothing stopped an untested change from reaching prod, so the bundle was brought back.

**Handover.** Before leaving, I would have the client's team deploy it themselves from this document, repair one deliberately failed run, and move the deploying identity to their service principal.

### Extras

- **Dashboard and Genie space.** Both read Gold only. The dashboard explains the best-year rule on the page. Genie's instructions tell it not to compare different units, not to call summed percent changes a growth rate, and not to estimate the missing 2020 population.
- **Read-only analysts.** `setup/analyst_access.sql` grants one group access to Gold and nothing else. The dashboard uses each viewer's own access, so it cannot be used to get around those grants.
- **Source file alert.** An email is sent when BLS adds or removes a file, which would not fail the job.

These reports are made in the Databricks UI and read prod only, so they have no version history in Git.

## Decisions where the brief was open

- **Series with only Q05 rows:** the annual average is used, and the `basis` column says so.
- **Ties:** the latest year wins, and `is_tied` flags it.
- **Missing quarters:** these years still count, and `periods_counted` shows how many quarters were added.
- **Percent-change series:** 188 series are percent changes. Their summed quarters rank the years but are not growth rates.
- **Standard deviation:** the brief does not say which kind, so both sample and population versions are reported.
- **Removed files:** slightly old figures that are clearly flagged were judged better than empty tables.

## Setup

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

Common changes:

- **Add a BLS file:** add one line to `BLS_TABLES` in `src/pipeline/bronze.py`.
- **Change an answer:** edit `src/pipeline/gold.sql` and `src/checks/gold_pyspark_check.py` together. If a column changes, update the dashboard and Genie space too.
- **Change the schedule:** edit `resources/job.yml`.
- **Run the tests:** `pip install pytest requests`, then `pytest`. They need no workspace.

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

## Trade-offs before real production

- **Identity:** all three environments currently deploy and run as one personal account, with one token stored in GitHub. For a client, use one service principal per environment, so the staging identity cannot change prod, and GitHub OIDC instead of stored tokens.
- **Schema drift:** new columns are kept in Bronze and ignored by Silver until someone adds them. Renamed columns stop the pipeline.
- **Volume and cost:** the source is about 6 MB, so no tuning is needed. Each BLS release adds a full copy to Bronze, so old versions should be removed on a schedule.
- **Environments:** dev, staging and prod are separate catalogs in one workspace. A larger client would use separate workspaces.

## Next stages

The source is about 6 MB, so recalculating Silver and Gold in full is simple and safe. The design should change only when there is a reason, so each action below has a signal that says when to take it.

### Stage 1: before a client relies on it

These do not depend on data size. The identity and workspace changes listed above come first, then:

1. **Test the business rules automatically.** The current tests cover ingestion only. Add small ones for ties, Q05-only series and missing quarters.
2. **Alert on old data.** Warn if BLS has published nothing new for longer than expected. The current alert covers only added and removed files.
3. **Put the dashboard, Genie space and alert in Git,** so they have a version history and can be recreated.

### Stage 2: when the data scales

In the order I would expect to need them:

| Signal | Action | Why |
|---|---|---|
| Bronze storage grows with every release | Agree how long to keep old file versions, then archive or delete the rest on a schedule | Every release adds a full copy. Decide this first, because revision history can only be built from versions that were kept |
| The Silver refresh becomes slow or costly | Load only the differences between file versions, using AUTO CDC from snapshots | BLS republishes whole files. Appending would keep outdated values, and a basic merge would miss deleted rows |
| Queries read far more data than they return | Add liquid clustering on `series_id` and `year` | Most questions filter or group by these columns |
| More BLS surveys are added, or new questions need new tables | Move to a star schema: `fact_observations` with series, sector, measure and period dimensions | New questions can then reuse the same tables |
| Someone asks what a figure or label was at an earlier date | Keep history: SCD Type 2 on the series dimension, and dated versions of revised values | Silver shows only the newest version today |
| Many users, or teams calculating a measure differently | Add summary tables and shared metric definitions | Faster dashboards, and one agreed meaning for each measure |
| Files reach several GB | Download in parallel and stream to storage | Files are fetched one at a time and held in memory today |
| `check_gold` takes longer than the refresh | Run the full comparison in staging, and row counts and totals in prod | By then, checking the answers costs more than producing them |

**How to decide.** Track refresh time, cost per run and Bronze size each month, and agree limits with the client. Change one thing at a time, and compare the answers in dev and staging before and after, so that a faster pipeline still gives the same results.

## AI usage

I used Claude to profile the source files, draft the code, tests, bundle and documentation, explain concepts, and diagnose errors.

How the output was checked:

- Ingestion, Bronze, Silver and Gold were tested on local Spark with the real BLS files before they ran in Databricks.
- Every answer exists in SQL and PySpark, compared row by row. Best year was also checked in pandas for all 337 series.
- Row counts and quality checks were confirmed in Databricks.

What had to be corrected:

- `best_year` in Databricks held every year except the best one. The PySpark comparison caught it, no pipeline rule did, so `best_year_check` was added.
- Switching the source folder failed because the streaming checkpoint still pointed to the old one. A full refresh fixed it.
- Early advice said that deleting a pipeline deletes its tables. It does not by default, which led to an ownership error between two pipelines.

## Retrospective

<!-- TODO: write this yourself. What was hardest to get right, and what would you do differently? -->
