# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze Ingestion — Careers@Gov Job Listings
# MAGIC
# MAGIC **Layer**: Bronze (Raw Landing Zone)
# MAGIC **Frequency**: Daily (triggered by Databricks Workflow)
# MAGIC **Source**: `https://raw.githubusercontent.com/opengovsg/careersgovsg-jobs-data/main/data/job-listings.json`
# MAGIC
# MAGIC ## What this notebook does
# MAGIC 1. Fetches the full job listings JSON snapshot from the Careers@Gov open data GitHub repo
# MAGIC 2. Enforces a schema with ingestion metadata columns
# MAGIC 3. Applies DLT-style data quality checks (pre-write assertions)
# MAGIC 4. Guards against double-ingestion via an idempotency check
# MAGIC 5. Appends the snapshot to `bronze.job_listings` (append-only Delta table)
# MAGIC
# MAGIC ## Design note: why append-only?
# MAGIC The Bronze layer is an immutable audit log. We never overwrite or delete rows here.
# MAGIC Each daily snapshot is stamped with `_snapshot_date` so we can reconstruct the
# MAGIC exact state of the source on any given day, replay the pipeline, or debug issues
# MAGIC by comparing snapshots side by side.

# COMMAND ----------

# MAGIC %md ## 0 · Imports & Configuration

# COMMAND ----------

import json
import logging
import re
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional

import requests
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
SOURCE_URL = (
    "https://raw.githubusercontent.com/opengovsg/careersgovsg-jobs-data"
    "/main/data/job-listings.json"
)
CATALOG = "workspace"
BRONZE_DATABASE = "bronze"
BRONZE_TABLE = "job_listings"
BRONZE_FULL_TABLE = f"{CATALOG}.{BRONZE_DATABASE}.{BRONZE_TABLE}"
# No DELTA_PATH needed — Unity Catalog manages storage automatically

# Today's snapshot date (Singapore time — UTC+8)
SNAPSHOT_DATE = date.today().isoformat()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("bronze_ingestion")

# COMMAND ----------

# MAGIC %md ## 1 · Schema Definition
# MAGIC
# MAGIC We define the raw schema loosely (most fields as StringType) to avoid
# MAGIC ingestion failures caused by upstream schema drift. Strict typing happens
# MAGIC in the Silver layer where we have full context on the data.

# COMMAND ----------

# Raw job listing schema — mirrors the actual Careers@Gov JSON field names.
# Fields that are known to be integers or longs are typed explicitly;
# everything else is kept as String to maximise ingestion resilience.
# Note: experienceYearsMin/Max come pre-parsed as integers in the source data.
RAW_JOB_SCHEMA = StructType([
    StructField("postingNo", StringType(), nullable=True),       # UUID primary key
    StructField("jobId", StringType(), nullable=True),           # numeric job ID
    StructField("jobTitle", StringType(), nullable=True),
    StructField("agency", StringType(), nullable=True),
    StructField("agencyId", StringType(), nullable=True),
    StructField("agencyDescription", StringType(), nullable=True),
    StructField("startDate", LongType(), nullable=True),         # epoch ms
    StructField("closingDate", LongType(), nullable=True),       # epoch ms
    StructField("closingDateText", StringType(), nullable=True),
    StructField("remainingDays", StringType(), nullable=True),
    StructField("employmentType", StringType(), nullable=True),
    StructField("employmentTypeCode", StringType(), nullable=True),
    StructField("experienceRequired", StringType(), nullable=True),  # e.g. "00-02 year(s)"
    StructField("experienceYearsMin", IntegerType(), nullable=True), # already parsed
    StructField("experienceYearsMax", IntegerType(), nullable=True), # already parsed
    StructField("field", StringType(), nullable=True),
    StructField("fieldCode", StringType(), nullable=True),
    StructField("functionalArea", StringType(), nullable=True),
    StructField("functionalAreaCode", StringType(), nullable=True),
    StructField("industry", StringType(), nullable=True),
    StructField("educationCode", StringType(), nullable=True),
    StructField("isNew", BooleanType(), nullable=True),
    StructField("location", StringType(), nullable=True),
    StructField("jobDescription", StringType(), nullable=True),
    StructField("jobResponsibilities", StringType(), nullable=True),
    StructField("jobRequirements", StringType(), nullable=True),
    StructField("category", StringType(), nullable=True),
    StructField("workArrangement", StringType(), nullable=True),
])

# COMMAND ----------

# MAGIC %md ## 2 · Idempotency Check
# MAGIC
# MAGIC Before fetching data from the network, we check whether today's snapshot
# MAGIC has already been ingested. This prevents duplicate rows if the workflow
# MAGIC is triggered more than once on the same day (e.g., manual reruns).

# COMMAND ----------

def snapshot_already_exists(spark: SparkSession, table: str, snapshot_date: str) -> bool:
    """
    Check whether a snapshot for the given date already exists in the Bronze table.

    Args:
        spark: Active SparkSession.
        table: Fully-qualified table name (e.g., 'bronze.job_listings').
        snapshot_date: ISO date string (YYYY-MM-DD) to check.

    Returns:
        True if the snapshot exists, False otherwise (including if the table
        does not yet exist).
    """
    try:
        count = (
            spark.table(table)
            .filter(F.col("_snapshot_date") == snapshot_date)
            .limit(1)
            .count()
        )
        return count > 0
    except Exception:
        # Table does not exist yet — this is the first run
        return False


if snapshot_already_exists(spark, BRONZE_FULL_TABLE, SNAPSHOT_DATE):
    logger.info(
        f"Snapshot for {SNAPSHOT_DATE} already exists in {BRONZE_FULL_TABLE}. "
        "Skipping ingestion to maintain idempotency."
    )
    dbutils.notebook.exit(f"SKIPPED: snapshot {SNAPSHOT_DATE} already ingested.")

logger.info(f"No snapshot found for {SNAPSHOT_DATE}. Proceeding with ingestion.")

# COMMAND ----------

# MAGIC %md ## 3 · Fetch Raw Data

# COMMAND ----------

def fetch_job_listings(url: str, timeout_seconds: int = 30) -> List[Dict[str, Any]]:
    """
    Fetch the JSON array of job listings from the Careers@Gov open data repo.

    Args:
        url: URL of the raw JSON file.
        timeout_seconds: HTTP request timeout.

    Returns:
        List of job listing dictionaries.

    Raises:
        RuntimeError: If the HTTP request fails or the response is not valid JSON.
    """
    logger.info(f"Fetching job listings from: {url}")
    try:
        response = requests.get(url, timeout=timeout_seconds)
        response.raise_for_status()
    except requests.exceptions.RequestException as exc:
        raise RuntimeError(f"Failed to fetch job listings: {exc}") from exc

    try:
        data = response.json()
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"Response is not valid JSON: {exc}") from exc

    if not isinstance(data, list):
        # The source sometimes wraps the array in a dict under a 'data' key
        if isinstance(data, dict) and "data" in data:
            data = data["data"]
        else:
            raise RuntimeError(
                f"Unexpected JSON structure: expected list, got {type(data).__name__}"
            )

    logger.info(f"Fetched {len(data):,} job listings.")
    return data


raw_listings: List[Dict[str, Any]] = fetch_job_listings(SOURCE_URL)

# COMMAND ----------

# MAGIC %md ## 4 · Add Ingestion Metadata
# MAGIC
# MAGIC Three metadata columns are stamped onto every row at ingestion time:
# MAGIC - `_ingestion_timestamp`: UTC datetime when this notebook ran
# MAGIC - `_source_url`: the URL we fetched from (for lineage)
# MAGIC - `_snapshot_date`: the logical date of this snapshot (for partitioning & idempotency)

# COMMAND ----------

ingestion_timestamp = datetime.now(tz=timezone.utc).isoformat()

def add_ingestion_metadata(
    records: List[Dict[str, Any]],
    ingestion_ts: str,
    source_url: str,
    snapshot_date: str,
) -> List[Dict[str, Any]]:
    """
    Stamp each record with pipeline metadata columns (prefixed with `_`).

    Args:
        records: List of raw job listing dicts.
        ingestion_ts: ISO 8601 UTC timestamp of this ingestion run.
        source_url: URL from which the data was fetched.
        snapshot_date: Logical snapshot date (YYYY-MM-DD).

    Returns:
        Records with metadata fields added in-place.
    """
    for record in records:
        record["_ingestion_timestamp"] = ingestion_ts
        record["_source_url"] = source_url
        record["_snapshot_date"] = snapshot_date
    return records


enriched_listings = add_ingestion_metadata(
    raw_listings,
    ingestion_ts=ingestion_timestamp,
    source_url=SOURCE_URL,
    snapshot_date=SNAPSHOT_DATE,
)

logger.info(
    f"Stamped {len(enriched_listings):,} records with ingestion metadata. "
    f"snapshot_date={SNAPSHOT_DATE}, ingestion_timestamp={ingestion_timestamp}"
)

# COMMAND ----------

# MAGIC %md ## 5 · Create Spark DataFrame with Schema Enforcement

# COMMAND ----------

# Build extended schema with metadata columns
BRONZE_SCHEMA = StructType(
    RAW_JOB_SCHEMA.fields
    + [
        StructField("_ingestion_timestamp", StringType(), nullable=False),
        StructField("_source_url", StringType(), nullable=False),
        StructField("_snapshot_date", StringType(), nullable=False),
    ]
)

df_bronze: DataFrame = spark.createDataFrame(enriched_listings, schema=BRONZE_SCHEMA)

logger.info(
    f"Created Bronze DataFrame: {df_bronze.count():,} rows, "
    f"{len(df_bronze.columns)} columns."
)

# COMMAND ----------

# MAGIC %md ## 6 · Data Quality Checks (Pre-Write Assertions)
# MAGIC
# MAGIC These checks mirror the DLT Expectations defined in the Silver pipeline.
# MAGIC Running them here gives us an early warning before data lands in the table.
# MAGIC
# MAGIC | Expectation         | Rule                                          | Severity |
# MAGIC |---------------------|-----------------------------------------------|----------|
# MAGIC | `valid_job_id`      | `postingNo IS NOT NULL`                       | FAIL     |
# MAGIC | `valid_title`       | `jobTitle IS NOT NULL AND len(jobTitle) > 0`  | FAIL     |
# MAGIC | `has_closing_date`  | `closingDate IS NOT NULL`                     | WARN     |

# COMMAND ----------

def run_dq_checks(df: DataFrame, snapshot_date: str) -> DataFrame:
    """
    Run pre-write data quality assertions on the Bronze DataFrame.

    Raises:
        ValueError: If any FAIL-severity expectation is violated.

    Args:
        df: Bronze DataFrame to validate.
        snapshot_date: Used for logging context.

    Returns:
        The same DataFrame (unchanged) if all FAIL checks pass.
    """
    total = df.count()

    # --- FAIL: valid_job_id ---
    null_posting_no_count = df.filter(F.col("postingNo").isNull()).count()
    if null_posting_no_count > 0:
        raise ValueError(
            f"DQ FAIL [valid_job_id]: {null_posting_no_count}/{total} rows have NULL postingNo "
            f"in snapshot {snapshot_date}. Aborting ingestion."
        )
    logger.info(f"DQ PASS [valid_job_id]: 0/{total} violations.")

    # --- FAIL: valid_title ---
    invalid_title_count = df.filter(
        F.col("jobTitle").isNull() | (F.length(F.col("jobTitle")) == 0)
    ).count()
    if invalid_title_count > 0:
        raise ValueError(
            f"DQ FAIL [valid_title]: {invalid_title_count}/{total} rows have "
            f"NULL or empty jobTitle in snapshot {snapshot_date}. Aborting ingestion."
        )
    logger.info(f"DQ PASS [valid_title]: 0/{total} violations.")

    # --- WARN: has_closing_date ---
    missing_closing_date_count = df.filter(F.col("closingDate").isNull()).count()
    if missing_closing_date_count > 0:
        logger.warning(
            f"DQ WARN [has_closing_date]: {missing_closing_date_count}/{total} rows "
            f"have NULL closingDate in snapshot {snapshot_date}. "
            "These rows will be ingested but flagged."
        )
    else:
        logger.info(f"DQ PASS [has_closing_date]: 0/{total} violations.")

    # --- Summary ---
    pass_rate = round((total - missing_closing_date_count) / total * 100, 2)
    logger.info(
        f"DQ Summary for snapshot {snapshot_date}: "
        f"{total:,} total rows, "
        f"{missing_closing_date_count} WARN violations, "
        f"estimated pass rate: {pass_rate}%"
    )

    return df


df_bronze = run_dq_checks(df_bronze, SNAPSHOT_DATE)

# COMMAND ----------

# MAGIC %md ## 7 · Write to Bronze Delta Table
# MAGIC
# MAGIC The table is partitioned by `_snapshot_date` for efficient pruning when
# MAGIC querying a specific day's snapshot. We use append mode — never overwrite.

# COMMAND ----------

# Ensure the schema (database) exists under the workspace catalog
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{BRONZE_DATABASE}")

# Write as a Unity Catalog managed table — no DBFS path needed.
# Unity Catalog handles storage automatically.
# First run: creates the table. Subsequent runs: appends new partition.
(
    df_bronze.write
    .format("delta")
    .mode("append")
    .partitionBy("_snapshot_date")
    .option("mergeSchema", "true")   # allow additive schema evolution
    .saveAsTable(BRONZE_FULL_TABLE)
)

logger.info(
    f"Successfully wrote {df_bronze.count():,} rows to "
    f"{BRONZE_FULL_TABLE} (partition: {SNAPSHOT_DATE})."
)

# COMMAND ----------

# MAGIC %md ## 8 · Verification Query

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT
            _snapshot_date,
            COUNT(*)                            AS total_listings,
            COUNT(DISTINCT agency)              AS distinct_agencies,
            SUM(CASE WHEN closingDate IS NULL
                     THEN 1 ELSE 0 END)         AS missing_closing_date,
            MIN(_ingestion_timestamp)           AS ingested_at
        FROM {BRONZE_FULL_TABLE}
        WHERE _snapshot_date = '{SNAPSHOT_DATE}'
        GROUP BY _snapshot_date
    """)
)

# COMMAND ----------

# Return a success summary for the Workflow task
summary = {
    "status": "SUCCESS",
    "snapshot_date": SNAPSHOT_DATE,
    "rows_ingested": df_bronze.count(),
    "source_url": SOURCE_URL,
    "ingestion_timestamp": ingestion_timestamp,
}
logger.info(f"Bronze ingestion complete: {summary}")
dbutils.notebook.exit(json.dumps(summary))
