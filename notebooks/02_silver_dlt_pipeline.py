# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver DLT Pipeline — Cleaned & Change-Tracked Listings
# MAGIC
# MAGIC **Layer**: Silver (Cleaned + Enriched)
# MAGIC **Pipeline type**: Delta Live Tables (DLT)
# MAGIC **Source**: `bronze.job_listings`
# MAGIC **Outputs**:
# MAGIC   - `silver.job_listings_cleaned` — current-state cleaned table
# MAGIC   - `silver.job_listings_changes` — SCD Type 2 change log
# MAGIC
# MAGIC ## What this pipeline does
# MAGIC 1. Reads today's and yesterday's Bronze snapshots
# MAGIC 2. Strips HTML tags from free-text fields (description, responsibilities, requirements)
# MAGIC 3. Standardizes agency names using the AGENCY_MAPPING config
# MAGIC 4. Parses epoch-millisecond dates into proper DATE columns
# MAGIC 5. Parses experience range strings into integer min/max columns
# MAGIC 6. Applies DLT Expectations for Silver-level data quality
# MAGIC 7. Writes the current cleaned state to `silver.job_listings_cleaned`
# MAGIC 8. Computes a change log (new / modified / closed / reopened) via SCD Type 2
# MAGIC    logic and appends to `silver.job_listings_changes`
# MAGIC
# MAGIC ## Design note: SCD Type 2
# MAGIC Rather than overwriting rows, every change produces a new record in
# MAGIC `silver.job_listings_changes` with the `change_type`, `field_changed`,
# MAGIC `old_value`, and `new_value`. This enables historical analysis of listing
# MAGIC churn without any data loss.

# COMMAND ----------

import sys

import dlt
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import DateType, IntegerType

# ---------------------------------------------------------------------------
# Path bootstrap — allow importing from src/ and config/
# Adjust this path to wherever you've stored the helper modules on DBFS.
# ---------------------------------------------------------------------------
sys.path.insert(0, "/dbfs/FileStore/govsg-jobs-data-platform/")

from config.agency_mapping import AGENCY_MAPPING
from src.html_utils import strip_html
from src.change_detection import compute_changes

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
BRONZE_TABLE = "bronze.job_listings"
FIELDS_TO_CHECK_FOR_CHANGES = [
    "title",
    "description_clean",
    "responsibilities_clean",
    "requirements_clean",
    "agency_standardized",
    "closing_date",
    "employmentType",
    "salary",
    "minExperience",
    "maxExperience",
]

# COMMAND ----------

# MAGIC %md ## Helper: Agency Standardization UDF

# COMMAND ----------

# Register the agency mapping as a broadcast-friendly UDF
agency_map_bc = spark.sparkContext.broadcast(AGENCY_MAPPING)


@F.udf(returnType="string")
def standardize_agency(raw_agency: str) -> str:
    """
    Normalize agency name variants to their canonical form.

    Uses the AGENCY_MAPPING dict (config/agency_mapping.py). If no mapping
    is found, the raw agency name is returned as-is (stripped of whitespace).

    Args:
        raw_agency: Raw agency name string from the source data.

    Returns:
        Canonical agency name, or the original if no mapping exists.
    """
    if raw_agency is None:
        return None
    cleaned = raw_agency.strip()
    return agency_map_bc.value.get(cleaned, cleaned)


# COMMAND ----------

# MAGIC %md ## Helper: Experience Parsing UDF

# COMMAND ----------

@F.udf(returnType=IntegerType())
def parse_experience_int(value: str) -> int:
    """
    Parse an experience value string to an integer number of years.

    Handles patterns like: '3', '3 years', '3-5', 'min 3'.
    Returns None if the value cannot be parsed.

    Args:
        value: Raw experience string (e.g. '3', '5 years', 'min 2').

    Returns:
        Integer number of years, or None if unparseable.
    """
    import re
    if value is None:
        return None
    match = re.search(r"\d+", str(value))
    return int(match.group()) if match else None


# COMMAND ----------

# MAGIC %md ## Table 1: `silver.job_listings_cleaned`
# MAGIC
# MAGIC The current-state cleaned table. Each row represents the most recent
# MAGIC known version of a job listing. Rebuilt daily from today's Bronze snapshot.

# COMMAND ----------

@dlt.table(
    name="job_listings_cleaned",
    comment=(
        "Cleaned and standardized job listings. "
        "Each row is the current state of one listing as of the latest snapshot."
    ),
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_or_fail("valid_agency", "agency_standardized IS NOT NULL")
@dlt.expect_or_fail("valid_closing_date", "closing_date >= current_date()")
@dlt.expect("valid_experience", "experience_years_min >= 0")
def job_listings_cleaned() -> DataFrame:
    """
    Read today's Bronze snapshot and apply all Silver-layer transformations.

    Transformations applied:
    - HTML stripping on description, responsibilities, requirements
    - Agency name normalization via AGENCY_MAPPING
    - Epoch-ms → DATE conversion for closingDate and postedDate
    - Experience string → integer min/max parsing
    - Column renaming to snake_case

    Returns:
        Cleaned Silver DataFrame.
    """
    # Read Bronze as an external table (not managed by this pipeline)
    # Use spark.read.table() instead of dlt.read() for external tables
    bronze = spark.read.table("workspace.bronze.job_listings")

    # Get the most recent snapshot date
    latest_snapshot = (
        bronze
        .select(F.max("_snapshot_date").alias("latest"))
        .collect()[0]["latest"]
    )

    df = bronze.filter(F.col("_snapshot_date") == latest_snapshot)

    # --- Strip HTML from free-text fields ---
    # Actual field names in the source: jobDescription, jobResponsibilities, jobRequirements
    strip_html_udf = F.udf(strip_html, "string")
    df = (
        df
        .withColumn("description_clean", strip_html_udf(F.col("jobDescription")))
        .withColumn("responsibilities_clean", strip_html_udf(F.col("jobResponsibilities")))
        .withColumn("requirements_clean", strip_html_udf(F.col("jobRequirements")))
    )

    # --- Standardize agency names ---
    df = df.withColumn("agency_standardized", standardize_agency(F.col("agency")))

    # --- Parse epoch-ms dates to DATE ---
    # closingDate and startDate are stored as epoch milliseconds (Long)
    # experienceYearsMin/Max are already integers — no parsing needed
    df = (
        df
        .withColumn(
            "closing_date",
            F.to_date(
                (F.col("closingDate") / 1000).cast("timestamp")
            ).cast(DateType())
        )
        .withColumn(
            "posted_date",
            F.to_date(
                (F.col("startDate") / 1000).cast("timestamp")
            ).cast(DateType())
        )
    )

    # --- Select and rename final columns ---
    # experienceYearsMin/Max are already integers in the source — no parsing needed
    df = df.select(
        F.col("postingNo").alias("job_id"),
        F.col("jobId").alias("job_id_numeric"),
        F.col("jobTitle").alias("title"),
        F.col("description_clean"),
        F.col("responsibilities_clean"),
        F.col("requirements_clean"),
        F.col("agency"),
        F.col("agency_standardized"),
        F.col("closing_date"),
        F.col("posted_date"),
        F.col("employmentType").alias("employment_type"),
        F.col("workArrangement").alias("work_arrangement"),
        F.col("experienceRequired").alias("experience_required"),
        F.col("experienceYearsMin").alias("experience_years_min"),
        F.col("experienceYearsMax").alias("experience_years_max"),
        F.col("functionalArea").alias("job_family"),
        F.col("field").alias("job_field"),
        F.col("category"),
        F.col("industry"),
        F.col("location"),
        F.col("isNew").alias("is_new"),
        F.col("_snapshot_date"),
        F.col("_ingestion_timestamp"),
        F.col("_source_url"),
    )

    return df


# COMMAND ----------

# MAGIC %md ## Table 2: `silver.job_listings_changes`
# MAGIC
# MAGIC SCD Type 2 change log. Captures every discrete change event between
# MAGIC consecutive daily snapshots. Change types:
# MAGIC - `new_listing`  — appeared in today's snapshot, not in yesterday's
# MAGIC - `modified`     — existed yesterday, exists today, but a tracked field changed
# MAGIC - `closed`       — existed yesterday, not in today's snapshot
# MAGIC - `reopened`     — closing_date was in the past yesterday, now in the future

# COMMAND ----------

@dlt.table(
    name="job_listings_changes",
    comment=(
        "SCD Type 2 change log for job listings. "
        "Records every new_listing, modified, closed, and reopened event "
        "detected between consecutive daily snapshots."
    ),
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_or_fail("valid_change_type", (
    "change_type IN ('new_listing', 'modified', 'closed', 'reopened')"
))
@dlt.expect_or_fail("valid_change_date", "change_detected_date IS NOT NULL")
def job_listings_changes() -> DataFrame:
    """
    Compute the SCD Type 2 change log by comparing today's and yesterday's
    cleaned snapshots.

    Logic delegated to `src/change_detection.py:compute_changes()` which
    takes two DataFrames and returns a unified changes DataFrame.

    Returns:
        Changes DataFrame with columns:
        job_id, change_type, field_changed, old_value, new_value,
        change_detected_date, agency_standardized, title
    """
    from pyspark.sql.functions import max as spark_max

    # job_listings_cleaned is in the SAME pipeline — reference by name only, no schema prefix
    cleaned = dlt.read("job_listings_cleaned")

    # Identify the two most recent distinct snapshot dates
    dates = (
        cleaned
        .select("_snapshot_date")
        .distinct()
        .orderBy(F.col("_snapshot_date").desc())
        .limit(2)
        .collect()
    )

    if len(dates) < 2:
        # First ever run — every listing is a 'new_listing'
        today_snap = dates[0]["_snapshot_date"]
        today_df = cleaned.filter(F.col("_snapshot_date") == today_snap)
        yesterday_df = spark.createDataFrame([], today_df.schema)
    else:
        today_snap = dates[0]["_snapshot_date"]
        yesterday_snap = dates[1]["_snapshot_date"]
        today_df = cleaned.filter(F.col("_snapshot_date") == today_snap)
        yesterday_df = cleaned.filter(F.col("_snapshot_date") == yesterday_snap)

    changes_df = compute_changes(
        today_df=today_df,
        yesterday_df=yesterday_df,
        fields_to_monitor=FIELDS_TO_CHECK_FOR_CHANGES,
        snapshot_date=today_snap,
    )

    return changes_df
