# Databricks notebook source
# MAGIC %md
# MAGIC # Part 1: land raw source files
# MAGIC Copies the BLS `pr` folder and the US population API response into
# MAGIC `landing.raw`, unmodified. Only new or changed files are written.
# MAGIC Every change is appended to `ops.ingestion_log`, which is also how the
# MAGIC next run knows what it already has.

# COMMAND ----------

import hashlib
import json
import os
import re
import time
from datetime import datetime, timezone

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

dbutils.widgets.text("contact_email", "")
dbutils.widgets.text("catalog", "")

CATALOG = dbutils.widgets.get("catalog").strip()
CONTACT_EMAIL = dbutils.widgets.get("contact_email").strip()
if not CATALOG:
    raise ValueError("Set catalog, for example rearc_quest_dev")
if "@" not in CONTACT_EMAIL:
    raise ValueError("Set contact_email: BLS blocks robots that give no contact details")

BLS_URL = "https://download.bls.gov/pub/time.series/pr/"
POPULATION_URL = (
    "https://honolulu-api.datausa.io/tesseract/data.jsonrecords"
    "?cube=acs_yg_total_population_1&drilldowns=Year%2CNation"
    "&locale=en&measures=Population"
)
RAW = f"/Volumes/{CATALOG}/landing/raw"
LOG_TABLE = f"{CATALOG}.ops.ingestion_log"

# COMMAND ----------

# MAGIC %md ## Ingestion log
# MAGIC Append-only. The newest row per file is that file's current state.

# COMMAND ----------

LOG_SCHEMA = """source STRING, file_name STRING, action STRING, source_modified STRING,
size_bytes BIGINT, sha256 STRING, landed_path STRING, logged_at TIMESTAMP"""

spark.sql(f"CREATE TABLE IF NOT EXISTS {LOG_TABLE} ({LOG_SCHEMA})")


def current_state(source):
    """Newest log row per file, leaving out files whose newest row is 'removed'."""
    rows = spark.sql(f"""
        SELECT * FROM {LOG_TABLE}
        WHERE source = '{source}'
        QUALIFY row_number() OVER (PARTITION BY file_name ORDER BY logged_at DESC) = 1
    """).collect()
    return {r["file_name"]: r.asDict() for r in rows if r["action"] != "removed"}


def log_row(source, file_name, action, modified, size, sha, path):
    return (source, file_name, action, modified, size, sha, path,
            datetime.now(timezone.utc))


def write_log(rows):
    if rows:
        spark.createDataFrame(rows, LOG_SCHEMA).write.mode("append").saveAsTable(LOG_TABLE)

# COMMAND ----------

# MAGIC %md ## HTTP and file helpers

# COMMAND ----------

def make_session():
    session = requests.Session()
    session.headers["User-Agent"] = f"rearc-data-quest ({CONTACT_EMAIL})"
    # Waits between attempts, and respects Retry-After when the server sends it.
    retry = Retry(total=5, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def fetch(session, url):
    response = session.get(url, timeout=60)
    response.raise_for_status()
    return response.content


def land(relative_path, content):
    path = f"{RAW}/{relative_path}"
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(content)
    return path

# COMMAND ----------

# MAGIC %md ## BLS

# COMMAND ----------

LISTING_LINE = re.compile(
    r"(\d{1,2}/\d{1,2}/\d{4})\s+(\d{1,2}:\d{2}\s[AP]M)\s+(\d+|&lt;dir&gt;)\s+"
    r"<a href=\"[^\"]+\">([^<]+)</a>",
    re.IGNORECASE,
)


def parse_listing(html):
    """Return {file_name: (modified, size)} from the BLS folder page."""
    entries = LISTING_LINE.findall(html)
    links = len(re.findall(r"<a href=", html, re.IGNORECASE)) - 1  # minus parent link
    # A half-read listing would look like files were removed, so stop instead.
    if not entries or len(entries) != links:
        raise ValueError(f"BLS listing format changed: {links} links, {len(entries)} parsed")
    files = {}
    for date, clock, size, name in entries:
        if size.isdigit():  # skips sub-folders
            modified = datetime.strptime(f"{date} {clock.upper()}", "%m/%d/%Y %I:%M %p")
            files[name] = (modified.strftime("%Y%m%dT%H%M%S"), int(size))
    return files


def ingest_bls(session):
    listing = parse_listing(fetch(session, BLS_URL).decode("utf-8"))
    known = current_state("bls_pr")
    rows = []

    for name, (modified, size) in sorted(listing.items()):
        old = known.get(name)
        if old and (old["source_modified"], old["size_bytes"]) == (modified, size):
            continue  # same date and size: no download

        content = fetch(session, BLS_URL + name)
        if len(content) != size:
            raise ValueError(f"{name}: listing says {size} bytes, got {len(content)}")
        sha = hashlib.sha256(content).hexdigest()

        if old and old["sha256"] == sha:
            # New date, same bytes: record the date, land nothing.
            rows.append(log_row("bls_pr", name, "touched", modified, size, sha,
                                old["landed_path"]))
        else:
            path = land(f"bls/pr/{name}/{modified}_{sha[:8]}/{name}", content)
            rows.append(log_row("bls_pr", name, "changed" if old else "added",
                                modified, size, sha, path))
        time.sleep(0.5)  # be polite to BLS

    for name in sorted(set(known) - set(listing)):
        old = known[name]
        # The landed copy stays for history; the log marks it as gone.
        rows.append(log_row("bls_pr", name, "removed", old["source_modified"],
                            old["size_bytes"], old["sha256"], old["landed_path"]))
    write_log(rows)
    return rows

# COMMAND ----------

# MAGIC %md ## US population

# COMMAND ----------

def ingest_population(session):
    name = "us_population.json"
    content = fetch(session, POPULATION_URL)
    records = json.loads(content).get("data")
    if not records:
        raise ValueError("Population API returned no records")

    # The API gives no modified date, so compare the records themselves.
    sha = hashlib.sha256(json.dumps(records, sort_keys=True).encode()).hexdigest()
    old = current_state("population").get(name)
    if old and old["sha256"] == sha:
        return []

    fetched = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    path = land(f"population/{fetched}_{sha[:8]}/{name}", content)
    rows = [log_row("population", name, "changed" if old else "added",
                    fetched, len(content), sha, path)]
    write_log(rows)
    return rows

# COMMAND ----------

# MAGIC %md ## Run
# MAGIC One source failing does not stop the other, but the job still fails.

# COMMAND ----------

session = make_session()
errors = []
for label, ingest in [("bls_pr", ingest_bls), ("population", ingest_population)]:
    try:
        done = ingest(session)
        print(f"{label}: {len(done)} change(s)")
        for r in done:
            print(f"   {r[2]:8} {r[1]}")
    except Exception as e:
        errors.append(f"{label}: {e}")
        print(f"{label}: FAILED - {e}")
if errors:
    raise RuntimeError("; ".join(errors))
