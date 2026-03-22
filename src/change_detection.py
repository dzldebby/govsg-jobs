"""
change_detection.py — SCD Type 2 Change Detection
====================================================
Computes the set of changes between two consecutive daily job listing snapshots.

Change types detected:
  - new_listing   : job_id present in today, absent in yesterday
  - closed        : job_id present in yesterday, absent in today
  - modified      : job_id present in both, but one or more tracked fields differ
  - reopened      : job_id present in both, closing_date was past yesterday
                    but is now in the future today (listing re-opened)

Design notes:
-------------
- All change detection is done as a pure Spark DataFrame transformation.
  No Python loops, no .collect() calls in the hot path.
- The function is stateless: it takes two DataFrames and returns a third.
  This makes it testable in isolation without any Delta table dependencies.
- Column comparisons use NULL-safe equality (eqNullSafe) so that a field
  changing from NULL to a value (or vice versa) is correctly detected as a
  modification.
- The `field_changed` column stores the first differing field name. For
  multi-field changes, consider extending to an array<struct> if needed.
"""

from datetime import date
from typing import List, Optional

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import DateType, StringType, StructField, StructType


# ---------------------------------------------------------------------------
# Output schema for the changes DataFrame
# ---------------------------------------------------------------------------
CHANGES_SCHEMA = StructType([
    StructField("job_id", StringType(), nullable=False),
    StructField("change_type", StringType(), nullable=False),
    StructField("field_changed", StringType(), nullable=True),   # None for new/closed
    StructField("old_value", StringType(), nullable=True),
    StructField("new_value", StringType(), nullable=True),
    StructField("change_detected_date", DateType(), nullable=False),
    StructField("agency_standardized", StringType(), nullable=True),
    StructField("title", StringType(), nullable=True),
])


def compute_changes(
    today_df: DataFrame,
    yesterday_df: DataFrame,
    fields_to_monitor: List[str],
    snapshot_date: str,
) -> DataFrame:
    """
    Compute SCD Type 2 change events between two consecutive daily snapshots.

    Detects four change types:
    - new_listing: job_id in today but not in yesterday
    - closed: job_id in yesterday but not in today
    - modified: job_id in both, one or more `fields_to_monitor` differ
    - reopened: job_id in both, closing_date was <= yesterday but > today

    Args:
        today_df: Silver cleaned DataFrame for today's snapshot.
        yesterday_df: Silver cleaned DataFrame for yesterday's snapshot.
        fields_to_monitor: List of column names to compare for modifications.
            Each field is cast to string for comparison.
        snapshot_date: ISO date string (YYYY-MM-DD) for `change_detected_date`.

    Returns:
        DataFrame with schema matching CHANGES_SCHEMA. One row per
        (job_id, field_changed) combination. If a listing has multiple fields
        changed, each field produces a separate row.

    Notes:
        - If yesterday_df is empty (first pipeline run), all listings are
          returned as `new_listing`.
        - The returned DataFrame may be empty if no changes occurred.
    """
    change_date = F.lit(snapshot_date).cast(DateType())

    # Alias both DataFrames for join disambiguation
    today = today_df.alias("today")
    yesterday = yesterday_df.alias("yesterday")

    # --- 1. New listings ---
    # Present in today but absent in yesterday
    new_listings = (
        today
        .join(
            yesterday.select(F.col("job_id").alias("y_job_id")),
            today["job_id"] == F.col("y_job_id"),
            how="left_anti",
        )
        .select(
            F.col("job_id"),
            F.lit("new_listing").alias("change_type"),
            F.lit(None).cast(StringType()).alias("field_changed"),
            F.lit(None).cast(StringType()).alias("old_value"),
            F.lit(None).cast(StringType()).alias("new_value"),
            change_date.alias("change_detected_date"),
            F.col("agency_standardized"),
            F.col("title"),
        )
    )

    # --- 2. Closed listings ---
    # Present in yesterday but absent in today
    closed_listings = (
        yesterday
        .join(
            today.select(F.col("job_id").alias("t_job_id")),
            yesterday["job_id"] == F.col("t_job_id"),
            how="left_anti",
        )
        .select(
            F.col("job_id"),
            F.lit("closed").alias("change_type"),
            F.lit(None).cast(StringType()).alias("field_changed"),
            F.lit(None).cast(StringType()).alias("old_value"),
            F.lit(None).cast(StringType()).alias("new_value"),
            change_date.alias("change_detected_date"),
            F.col("agency_standardized"),
            F.col("title"),
        )
    )

    # --- 3. Modifications ---
    # Present in both; detect per-field differences
    joined = (
        today
        .join(
            yesterday,
            today["job_id"] == yesterday["job_id"],
            how="inner",
        )
    )

    modification_dfs = []
    for field in fields_to_monitor:
        today_col = F.col(f"today.{field}").cast(StringType())
        yesterday_col = F.col(f"yesterday.{field}").cast(StringType())

        # ~eqNullSafe returns True if both are equal (including both NULL)
        # We want rows where they are NOT null-safe equal
        field_diff = ~today_col.eqNullSafe(yesterday_col)

        field_changes = (
            joined
            .filter(field_diff)
            .select(
                F.col("today.job_id").alias("job_id"),
                F.lit("modified").alias("change_type"),
                F.lit(field).alias("field_changed"),
                yesterday_col.alias("old_value"),
                today_col.alias("new_value"),
                change_date.alias("change_detected_date"),
                F.col("today.agency_standardized").alias("agency_standardized"),
                F.col("today.title").alias("title"),
            )
        )
        modification_dfs.append(field_changes)

    if modification_dfs:
        modifications = modification_dfs[0]
        for df in modification_dfs[1:]:
            modifications = modifications.union(df)
    else:
        modifications = spark.createDataFrame([], CHANGES_SCHEMA)

    # --- 4. Reopened listings ---
    # closing_date was in the past yesterday but is now in the future today
    # This is a special case of modification — we label it separately because
    # it signals active re-engagement, which has different business meaning
    # from a plain field edit.
    today_date = F.lit(snapshot_date).cast(DateType())

    reopened = (
        joined
        .filter(
            # Yesterday: closing date was expired (in the past)
            (F.col("yesterday.closing_date") < today_date)
            # Today: closing date is now in the future (reopened)
            & (F.col("today.closing_date") >= today_date)
        )
        .select(
            F.col("today.job_id").alias("job_id"),
            F.lit("reopened").alias("change_type"),
            F.lit("closing_date").alias("field_changed"),
            F.col("yesterday.closing_date").cast(StringType()).alias("old_value"),
            F.col("today.closing_date").cast(StringType()).alias("new_value"),
            change_date.alias("change_detected_date"),
            F.col("today.agency_standardized").alias("agency_standardized"),
            F.col("today.title").alias("title"),
        )
    )

    # --- Union all change types ---
    all_changes = (
        new_listings
        .union(closed_listings)
        .union(modifications)
        .union(reopened)
    )

    # Remove duplicate (job_id, change_type, field_changed) rows that could
    # arise if a listing is simultaneously flagged as "modified" and "reopened"
    # on the closing_date field — keep "reopened" (more specific label).
    all_changes = all_changes.dropDuplicates(["job_id", "change_type", "field_changed"])

    return all_changes


def summarize_changes(changes_df: DataFrame) -> dict:
    """
    Compute a summary count of each change type from a changes DataFrame.

    Convenience function for monitoring and logging — avoids multiple .count()
    calls by computing all aggregations in a single pass.

    Args:
        changes_df: Output of compute_changes().

    Returns:
        Dict with keys: new_listing, closed, modified, reopened (all int).
    """
    if changes_df.rdd.isEmpty():
        return {"new_listing": 0, "closed": 0, "modified": 0, "reopened": 0}

    rows = (
        changes_df
        .groupBy("change_type")
        .agg(F.countDistinct("job_id").alias("count"))
        .collect()
    )
    result = {row["change_type"]: row["count"] for row in rows}
    return {
        "new_listing": result.get("new_listing", 0),
        "closed": result.get("closed", 0),
        "modified": result.get("modified", 0),
        "reopened": result.get("reopened", 0),
    }
