# Process

## Architecture

```
BLS folder, population API -> landing.raw (volume) -> bronze -> silver -> gold
        ingest_raw notebook                  Spark Declarative Pipeline
```

**Landing is a notebook, not part of the pipeline.** It downloads files over HTTP and keeps its own log, while a declarative pipeline defines tables.

**Bronze is streaming tables.** Auto Loader loads each file path once. Values stay as text, exactly as received. A missing required column stops the pipeline; empty keys are counted but kept, so Bronze shows what BLS really sent.

**Silver is materialized views.** BLS republishes whole files with revised values. Silver recalculates from the newest version of each file, so an old value cannot be counted alongside its correction. Bad rows are dropped and counted, and duplicate keys stop the update.

**Gold is one table per question.** SQL is primary for all three, because each is a short aggregation that the client's analysts can read and change. `src/checks/gold_pyspark_check.py` is the PySpark alternative. It runs after every refresh and fails if any row differs, so the second version also works as a test.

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

## Decisions where the brief was open

- **Best year, Q05:** Q05 is the annual average, not a quarter, so it is left out of the sum. 54 of the 337 series have only Q05 rows; for those, the annual average is used and the `basis` column says so.
- **Best year, ties:** seven series tie. The latest year wins and `is_tied` flags it.
- **Best year, missing quarters:** these years still count, and `periods_counted` shows how many quarters were added.
- **Percent-change series:** 188 series are percent changes. Their summed quarters rank the years but are not growth rates.
- **Standard deviation:** the brief does not say which kind, so both sample and population versions are reported.
- **2020 population:** the source has no 2020 row. Question 3 keeps the year with an empty population.
- **`pr.data.0.Current`:** every row is also in `pr.data.1.AllData`, so using both would double-count. It is used only to check that AllData is complete.
- **Removed files:** slightly old figures that are clearly flagged were judged better than empty tables.

## Making it deployable

**How the client gets it.** The pipeline, job and schedule are defined as code in a Databricks bundle, so every environment is built from the same files. The client runs one SQL script per catalog, then GitHub Actions deploys. The catalog script is separate because creating catalogs is usually an administrator's job.

**How it keeps running.** One daily job lands files, refreshes the tables and checks the answers, in that order. Failures are emailed. The README lists each likely failure and its fix.

**How changes are made safely.** A pull request runs the tests, validates the bundle, and deploys to dev. A merge deploys to staging. Prod follows only if staging passed and a reviewer approved. Each deployment runs the real job, which fails if any answer is wrong. Dev, staging and prod each have their own catalog.

**What was tried instead.** For a short time each environment ran from its own Git folder, set up by hand in the Databricks UI. It needed fewer files, but settings were not in Git and nothing stopped an untested change from reaching prod, so the bundle was brought back.

**Handover.** Before leaving, I would have the client's team deploy it themselves from the README, repair one deliberately failed run, and move the deploying identity to their service principal.

## Going further

- **Dashboard and Genie space.** Both read Gold only, use readable titles and explain the best-year rule on the page. Genie's instructions tell it not to compare different units, not to call summed percent changes a growth rate, and not to estimate the missing 2020 population.
- **Read-only analysts.** `setup/analyst_access.sql` grants one group access to Gold and nothing else. The dashboard runs with the viewer's own access, so it cannot be used to get around those grants.
- **Source file alert.** An email is sent when BLS adds or removes a file, which would not fail the job.
- **Reports made in the UI.** The dashboard, Genie space and alert are created in the Databricks UI and read prod only. They have no version history in Git.

## Before real production

- **Identity:** all three environments currently deploy and run as one personal account, with one token stored in GitHub. For a client, use one service principal per environment, so the staging identity cannot change prod, and GitHub OIDC instead of stored tokens.
- **Schema drift:** new columns are kept in Bronze and ignored by Silver until someone adds them. Renamed columns stop the pipeline.
- **Volume and cost:** the source is about 6 MB, so no tuning is needed. Each BLS release adds a full copy to Bronze, so old versions should be removed on a schedule.
- **Environments:** dev, staging and prod are separate catalogs in one workspace. A larger client would use separate workspaces.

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
