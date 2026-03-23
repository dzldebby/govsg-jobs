# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Daily Pipeline Monitoring Report
# MAGIC
# MAGIC **Layer**: Observability / Monitoring
# MAGIC **Frequency**: Daily (final task in the Databricks Workflow)
# MAGIC **Sources**: `bronze.job_listings`, `silver.job_listings_changes`, DLT event log
# MAGIC **Output**: Appends one row to `monitoring.pipeline_runs`
# MAGIC
# MAGIC ## What this notebook does
# MAGIC 1. Counts today's change events (new / closed / modified listings)
# MAGIC 2. Reads DLT expectation pass rates from the pipeline event log
# MAGIC 3. Computes Bronze → Silver → Gold row counts as a sanity check
# MAGIC 4. Writes a daily summary record to `monitoring.pipeline_runs`
# MAGIC
# MAGIC This table powers the "Data Quality Scorecard" panel in the dashboard
# MAGIC and can be used to set up alerting on expectation failure rate thresholds.

# COMMAND ----------

import json
import logging
from datetime import date, datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("monitoring_report")

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
CATALOG = "workspace"
MONITORING_DATABASE = "monitoring"
MONITORING_TABLE = "pipeline_runs"
MONITORING_FULL_TABLE = f"{CATALOG}.{MONITORING_DATABASE}.{MONITORING_TABLE}"
# No DBFS path needed — Unity Catalog manages storage automatically

# DLT event log paths — find these in your DLT pipeline Settings → Storage location
SILVER_EVENT_LOG_PATH = "dbfs:/pipelines/silver/_dlt_event_log"   # update after pipeline creation
GOLD_EVENT_LOG_PATH   = "dbfs:/pipelines/gold/_dlt_event_log"     # update after pipeline creation

TODAY = date.today().isoformat()
RUN_TIMESTAMP = datetime.now(tz=timezone.utc)

# COMMAND ----------

# MAGIC %md ## Schema for `monitoring.pipeline_runs`

# COMMAND ----------

MONITORING_SCHEMA = StructType([
    StructField("run_date", StringType(), nullable=False),
    StructField("run_timestamp", TimestampType(), nullable=False),
    # Change counts
    StructField("new_listings_today", IntegerType(), nullable=True),
    StructField("closed_listings_today", IntegerType(), nullable=True),
    StructField("modified_listings_today", IntegerType(), nullable=True),
    StructField("reopened_listings_today", IntegerType(), nullable=True),
    # Row counts per layer
    StructField("bronze_row_count", IntegerType(), nullable=True),
    StructField("silver_row_count", IntegerType(), nullable=True),
    StructField("gold_trends_row_count", IntegerType(), nullable=True),
    StructField("gold_skills_row_count", IntegerType(), nullable=True),
    StructField("gold_profiles_row_count", IntegerType(), nullable=True),
    # DLT expectation pass rates
    StructField("bronze_dq_pass_rate", DoubleType(), nullable=True),
    StructField("silver_dq_pass_rate", DoubleType(), nullable=True),
    StructField("gold_dq_pass_rate", DoubleType(), nullable=True),
    # Overall pipeline status
    StructField("pipeline_status", StringType(), nullable=False),
    StructField("notes", StringType(), nullable=True),
])

# COMMAND ----------

# MAGIC %md ## 1 · Change Counts from Silver

# COMMAND ----------

def get_change_counts(today: str) -> dict:
    """
    Count each change type detected in today's Silver change log.

    Args:
        today: ISO date string (YYYY-MM-DD) for today's snapshot.

    Returns:
        Dict with keys: new_listing, closed, modified, reopened (all int).
    """
    try:
        changes = spark.table("silver.job_listings_changes")
        counts = (
            changes
            .filter(F.col("change_detected_date") == today)
            .groupBy("change_type")
            .agg(F.count("job_id").alias("count"))
            .collect()
        )
        result = {row["change_type"]: row["count"] for row in counts}
        return {
            "new_listing": result.get("new_listing", 0),
            "closed": result.get("closed", 0),
            "modified": result.get("modified", 0),
            "reopened": result.get("reopened", 0),
        }
    except Exception as exc:
        logger.warning(f"Could not read change counts: {exc}")
        return {"new_listing": None, "closed": None, "modified": None, "reopened": None}


change_counts = get_change_counts(TODAY)
logger.info(f"Change counts for {TODAY}: {change_counts}")

# COMMAND ----------

# MAGIC %md ## 2 · Layer Row Counts

# COMMAND ----------

def safe_count(table_name: str, snapshot_date: str = None) -> int:
    """
    Safely count rows in a Delta table, optionally filtering to a snapshot date.

    Returns None if the table does not exist or the query fails.

    Args:
        table_name: Fully-qualified table name.
        snapshot_date: If provided, filter to rows where _snapshot_date = this value.

    Returns:
        Row count as int, or None on error.
    """
    try:
        df = spark.table(table_name)
        if snapshot_date:
            df = df.filter(F.col("_snapshot_date") == snapshot_date)
        return df.count()
    except Exception as exc:
        logger.warning(f"Could not count {table_name}: {exc}")
        return None


row_counts = {
    "bronze": safe_count("bronze.job_listings", TODAY),
    "silver": safe_count("silver.job_listings_cleaned", TODAY),
    "gold_trends": safe_count("gold.hiring_trends_monthly"),
    "gold_skills": safe_count("gold.skills_demand"),
    "gold_profiles": safe_count("gold.agency_hiring_profile"),
}
logger.info(f"Row counts: {row_counts}")

# COMMAND ----------

# MAGIC %md ## 3 · DLT Expectation Pass Rates
# MAGIC
# MAGIC DLT writes expectation outcomes to its event log under `details.flow_progress.data_quality`.
# MAGIC We read the event log directly to compute per-layer pass rates.

# COMMAND ----------

def get_dlt_pass_rate(event_log_path: str, run_date: str) -> float:
    """
    Compute the data quality expectation pass rate from a DLT pipeline event log.

    Pass rate = passed_records / (passed_records + failed_records) across all
    expectations that ran today. Returns None if the event log is unreadable.

    Args:
        event_log_path: DBFS path to the DLT pipeline's event log directory.
        run_date: ISO date string to filter events by (YYYY-MM-DD).

    Returns:
        Pass rate as a float in [0.0, 1.0], or None on error.
    """
    try:
        event_log = spark.read.format("delta").load(event_log_path)

        # DLT stores DQ info in the details JSON field
        dq_events = (
            event_log
            .filter(
                F.col("event_type") == "flow_progress"
                & F.to_date(F.col("timestamp")) == F.lit(run_date)
            )
            .select(
                F.get_json_object(
                    F.col("details"), "$.flow_progress.data_quality.passed_records"
                ).cast("long").alias("passed"),
                F.get_json_object(
                    F.col("details"), "$.flow_progress.data_quality.failed_records"
                ).cast("long").alias("failed"),
            )
            .agg(
                F.sum("passed").alias("total_passed"),
                F.sum("failed").alias("total_failed"),
            )
            .collect()[0]
        )

        total_passed = dq_events["total_passed"] or 0
        total_failed = dq_events["total_failed"] or 0
        total = total_passed + total_failed

        if total == 0:
            return None

        return round(total_passed / total, 4)

    except Exception as exc:
        logger.warning(f"Could not read DLT event log at {event_log_path}: {exc}")
        return None


dq_pass_rates = {
    "bronze": None,  # Bronze does pre-write checks, not DLT expectations
    "silver": get_dlt_pass_rate(SILVER_EVENT_LOG_PATH, TODAY),
    "gold": get_dlt_pass_rate(GOLD_EVENT_LOG_PATH, TODAY),
}
logger.info(f"DLT pass rates: {dq_pass_rates}")

# COMMAND ----------

# MAGIC %md ## 4 · Determine Pipeline Status
# MAGIC
# MAGIC Status is `HEALTHY` if:
# MAGIC - At least some rows were ingested to Bronze
# MAGIC - Silver and Gold pass rates are above 0.95 (or None — not yet computable)
# MAGIC Otherwise `DEGRADED` or `FAILED`.

# COMMAND ----------

def determine_status(
    bronze_count: int,
    silver_pass_rate: float,
    gold_pass_rate: float,
) -> tuple[str, str]:
    """
    Determine overall pipeline health status and generate a human-readable note.

    Args:
        bronze_count: Row count in today's Bronze snapshot.
        silver_pass_rate: Silver DLT pass rate (0–1) or None.
        gold_pass_rate: Gold DLT pass rate (0–1) or None.

    Returns:
        Tuple of (status_string, notes_string).
    """
    notes = []
    status = "HEALTHY"

    if bronze_count is None or bronze_count == 0:
        status = "FAILED"
        notes.append("Bronze ingestion produced 0 rows — source may be unavailable.")

    if silver_pass_rate is not None and silver_pass_rate < 0.95:
        status = "DEGRADED" if status == "HEALTHY" else status
        notes.append(
            f"Silver DQ pass rate {silver_pass_rate:.1%} is below 95% threshold."
        )

    if gold_pass_rate is not None and gold_pass_rate < 0.95:
        status = "DEGRADED" if status == "HEALTHY" else status
        notes.append(
            f"Gold DQ pass rate {gold_pass_rate:.1%} is below 95% threshold."
        )

    if not notes:
        notes.append(
            f"All checks passed. "
            f"Bronze: {bronze_count:,} rows ingested."
        )

    return status, " | ".join(notes)


pipeline_status, notes = determine_status(
    bronze_count=row_counts["bronze"],
    silver_pass_rate=dq_pass_rates["silver"],
    gold_pass_rate=dq_pass_rates["gold"],
)
logger.info(f"Pipeline status: {pipeline_status} — {notes}")

# COMMAND ----------

# MAGIC %md ## 5 · Write to `monitoring.pipeline_runs`

# COMMAND ----------

run_record = [{
    "run_date": TODAY,
    "run_timestamp": RUN_TIMESTAMP,
    "new_listings_today": change_counts["new_listing"],
    "closed_listings_today": change_counts["closed"],
    "modified_listings_today": change_counts["modified"],
    "reopened_listings_today": change_counts["reopened"],
    "bronze_row_count": row_counts["bronze"],
    "silver_row_count": row_counts["silver"],
    "gold_trends_row_count": row_counts["gold_trends"],
    "gold_skills_row_count": row_counts["gold_skills"],
    "gold_profiles_row_count": row_counts["gold_profiles"],
    "bronze_dq_pass_rate": dq_pass_rates["bronze"],
    "silver_dq_pass_rate": dq_pass_rates["silver"],
    "gold_dq_pass_rate": dq_pass_rates["gold"],
    "pipeline_status": pipeline_status,
    "notes": notes,
}]

df_run = spark.createDataFrame(run_record, schema=MONITORING_SCHEMA)

# Ensure monitoring schema exists under the workspace catalog
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{MONITORING_DATABASE}")

# Write as Unity Catalog managed table — no DBFS path needed
(
    df_run.write
    .format("delta")
    .mode("append")
    .saveAsTable(MONITORING_FULL_TABLE)
)

logger.info(f"Monitoring record written to {MONITORING_FULL_TABLE}.")

# COMMAND ----------

# MAGIC %md ## 6 · Summary Display

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT
            run_date,
            pipeline_status,
            new_listings_today,
            closed_listings_today,
            modified_listings_today,
            bronze_row_count,
            silver_row_count,
            ROUND(silver_dq_pass_rate * 100, 1) AS silver_dq_pct,
            ROUND(gold_dq_pass_rate * 100, 1)   AS gold_dq_pct,
            notes
        FROM {MONITORING_FULL_TABLE}
        ORDER BY run_date DESC
        LIMIT 14
    """)
)

# COMMAND ----------

summary = {
    "status": pipeline_status,
    "run_date": TODAY,
    "new_listings": change_counts["new_listing"],
    "closed_listings": change_counts["closed"],
    "modified_listings": change_counts["modified"],
    "notes": notes,
}
logger.info(f"Monitoring complete: {json.dumps(summary)}")
dbutils.notebook.exit(json.dumps(summary))
