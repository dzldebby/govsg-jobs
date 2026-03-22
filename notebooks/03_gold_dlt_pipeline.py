# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold DLT Pipeline — Aggregated Analytics Tables
# MAGIC
# MAGIC **Layer**: Gold (Business-Ready Aggregates)
# MAGIC **Pipeline type**: Delta Live Tables (DLT)
# MAGIC **Sources**: `silver.job_listings_cleaned`, `silver.job_listings_changes`
# MAGIC **Outputs**:
# MAGIC   - `gold.hiring_trends_monthly`  — agency × month hiring metrics
# MAGIC   - `gold.skills_demand`          — skill × month demand signals
# MAGIC   - `gold.agency_hiring_profile`  — per-agency current-state snapshot
# MAGIC
# MAGIC ## Design philosophy
# MAGIC Gold tables are **denormalized, pre-aggregated, and dashboard-ready**.
# MAGIC They are rebuilt on every pipeline run from Silver (no incremental logic
# MAGIC needed at this grain since aggregates must reflect the full history).
# MAGIC All monetary/count metrics are documented with clear grain and business
# MAGIC definitions to avoid ambiguity in downstream dashboards.

# COMMAND ----------

import sys

import dlt
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType

# Path bootstrap — adjust to your DBFS location
sys.path.insert(0, "dbfs:/FileStore/govsg-jobs-data-platform/")
from src.skill_extraction import extract_skills_from_text

# ---------------------------------------------------------------------------
# Skill extraction UDF
# Extracts a list of matched skill names from a free-text field.
# ---------------------------------------------------------------------------
extract_skills_udf = F.udf(extract_skills_from_text, "array<string>")


# COMMAND ----------

# MAGIC %md ## Table 1: `gold.hiring_trends_monthly`
# MAGIC
# MAGIC **Grain**: one row per (agency_standardized, snapshot_month, job_family)
# MAGIC **Use case**: Line charts of hiring velocity over time; seasonal patterns;
# MAGIC agency-level recruiting trends; permanent vs contract ratio over time.

# COMMAND ----------

@dlt.table(
    name="hiring_trends_monthly",
    comment=(
        "Monthly hiring activity by agency and job family. "
        "Grain: agency_standardized × snapshot_month × job_family."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_or_fail("non_null_month", "snapshot_month IS NOT NULL")
@dlt.expect("positive_new_listings", "new_listings >= 0")
def hiring_trends_monthly() -> DataFrame:
    """
    Aggregate Silver cleaned listings into monthly hiring trend metrics.

    Metrics computed:
    - new_listings: count of jobs first seen in this month (from changes log)
    - closed_listings: count of jobs closed in this month (from changes log)
    - active_listings: count of listings open at end-of-month snapshot
    - avg_listing_duration_days: average days from posted_date to closing_date
    - pct_permanent: proportion of listings with is_permanent = true
    - avg_experience_min: average minimum years of experience required

    Returns:
        Gold DataFrame at agency × month × job_family grain.
    """
    cleaned = dlt.read("silver.job_listings_cleaned")
    changes = dlt.read("silver.job_listings_changes")

    # Derive snapshot_month from _snapshot_date
    cleaned = cleaned.withColumn(
        "snapshot_month",
        F.date_format(F.col("_snapshot_date").cast("date"), "yyyy-MM"),
    )

    # --- Active listings per month ---
    active = (
        cleaned
        .groupBy("agency_standardized", "snapshot_month", "job_family")
        .agg(
            F.count("job_id").alias("active_listings"),
            F.avg(
                F.datediff(F.col("closing_date"), F.col("posted_date"))
            ).alias("avg_listing_duration_days"),
            (
                F.sum(F.when(F.col("is_permanent") == True, 1).otherwise(0))
                / F.count("job_id")
                * 100
            ).alias("pct_permanent"),
            F.avg("experience_years_min").alias("avg_experience_min"),
        )
    )

    # --- New listings per month (from changes) ---
    new_by_month = (
        changes
        .filter(F.col("change_type") == "new_listing")
        .withColumn(
            "change_month",
            F.date_format(F.col("change_detected_date"), "yyyy-MM"),
        )
        .groupBy("agency_standardized", "change_month")
        .agg(F.count("job_id").alias("new_listings"))
        .withColumnRenamed("change_month", "snapshot_month")
    )

    # --- Closed listings per month ---
    closed_by_month = (
        changes
        .filter(F.col("change_type") == "closed")
        .withColumn(
            "change_month",
            F.date_format(F.col("change_detected_date"), "yyyy-MM"),
        )
        .groupBy("agency_standardized", "change_month")
        .agg(F.count("job_id").alias("closed_listings"))
        .withColumnRenamed("change_month", "snapshot_month")
    )

    # --- Join all metrics ---
    result = (
        active
        .join(new_by_month, on=["agency_standardized", "snapshot_month"], how="left")
        .join(closed_by_month, on=["agency_standardized", "snapshot_month"], how="left")
        .fillna(0, subset=["new_listings", "closed_listings"])
        .select(
            "agency_standardized",
            "snapshot_month",
            "job_family",
            "new_listings",
            "closed_listings",
            "active_listings",
            F.round("avg_listing_duration_days", 1).alias("avg_listing_duration_days"),
            F.round("pct_permanent", 2).alias("pct_permanent"),
            F.round("avg_experience_min", 1).alias("avg_experience_min"),
        )
    )

    return result


# COMMAND ----------

# MAGIC %md ## Table 2: `gold.skills_demand`
# MAGIC
# MAGIC **Grain**: one row per (skill_name, snapshot_month)
# MAGIC **Use case**: Trending skills line charts; MoM growth analysis;
# MAGIC which agencies are driving demand for a specific skill.

# COMMAND ----------

@dlt.table(
    name="skills_demand",
    comment=(
        "Monthly demand signals for ~50 tracked data/tech skills. "
        "Grain: skill_name × snapshot_month."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_or_fail("non_null_skill", "skill_name IS NOT NULL")
@dlt.expect("positive_mention_count", "mention_count >= 1")
def skills_demand() -> DataFrame:
    """
    Extract skill mentions from cleaned listing text and aggregate monthly.

    Skill extraction uses regex keyword matching (see config/skill_patterns.py).
    The text concatenates description_clean + requirements_clean + responsibilities_clean
    for maximum coverage. Duplicate skill mentions within a single listing are
    deduplicated — a skill is counted once per listing, not once per mention.

    Metrics:
    - mention_count: number of distinct listings mentioning this skill in this month
    - pct_of_all_listings: mention_count / total listings this month * 100
    - top_agencies: array of top-3 agencies by mention count for this skill/month
    - mom_change_pct: month-over-month % change in mention_count

    Returns:
        Gold DataFrame at skill × month grain.
    """
    cleaned = dlt.read("silver.job_listings_cleaned")

    # Combine text fields for skill extraction
    df = cleaned.withColumn(
        "combined_text",
        F.concat_ws(
            " ",
            F.coalesce(F.col("title"), F.lit("")),
            F.coalesce(F.col("description_clean"), F.lit("")),
            F.coalesce(F.col("requirements_clean"), F.lit("")),
            F.coalesce(F.col("responsibilities_clean"), F.lit("")),
        ),
    )

    # Add snapshot month
    df = df.withColumn(
        "snapshot_month",
        F.date_format(F.col("_snapshot_date").cast("date"), "yyyy-MM"),
    )

    # Extract skills per listing
    df = df.withColumn("extracted_skills", extract_skills_udf(F.col("combined_text")))

    # Explode skills so each listing × skill is one row
    df_exploded = df.select(
        "job_id",
        "agency_standardized",
        "snapshot_month",
        F.explode("extracted_skills").alias("skill_name"),
    ).dropDuplicates(["job_id", "skill_name", "snapshot_month"])

    # Total listings per month (denominator for pct_of_all_listings)
    total_per_month = (
        cleaned
        .withColumn(
            "snapshot_month",
            F.date_format(F.col("_snapshot_date").cast("date"), "yyyy-MM"),
        )
        .groupBy("snapshot_month")
        .agg(F.countDistinct("job_id").alias("total_listings"))
    )

    # Top agencies per skill per month
    agency_skill = (
        df_exploded
        .groupBy("skill_name", "snapshot_month", "agency_standardized")
        .agg(F.count("job_id").alias("agency_count"))
    )

    top_agencies = (
        agency_skill
        .withColumn(
            "rank",
            F.row_number().over(
                __import__("pyspark.sql.window", fromlist=["Window"])
                .Window
                .partitionBy("skill_name", "snapshot_month")
                .orderBy(F.col("agency_count").desc())
            ),
        )
        .filter(F.col("rank") <= 3)
        .groupBy("skill_name", "snapshot_month")
        .agg(
            F.collect_list("agency_standardized").alias("top_agencies"),
        )
    )

    # Core aggregation
    skill_month = (
        df_exploded
        .groupBy("skill_name", "snapshot_month")
        .agg(F.countDistinct("job_id").alias("mention_count"))
        .join(total_per_month, on="snapshot_month", how="left")
        .withColumn(
            "pct_of_all_listings",
            F.round(F.col("mention_count") / F.col("total_listings") * 100, 2),
        )
        .join(top_agencies, on=["skill_name", "snapshot_month"], how="left")
    )

    # Month-over-month change using lag window function
    from pyspark.sql.window import Window
    skill_window = Window.partitionBy("skill_name").orderBy("snapshot_month")

    skill_month = (
        skill_month
        .withColumn(
            "prev_month_count",
            F.lag("mention_count", 1).over(skill_window),
        )
        .withColumn(
            "mom_change_pct",
            F.when(
                F.col("prev_month_count").isNotNull() & (F.col("prev_month_count") > 0),
                F.round(
                    (F.col("mention_count") - F.col("prev_month_count"))
                    / F.col("prev_month_count") * 100,
                    2,
                ),
            ).otherwise(F.lit(None).cast(DoubleType())),
        )
        .drop("prev_month_count", "total_listings")
    )

    return skill_month


# COMMAND ----------

# MAGIC %md ## Table 3: `gold.agency_hiring_profile`
# MAGIC
# MAGIC **Grain**: one row per agency_standardized (current snapshot only)
# MAGIC **Use case**: Agency leaderboard; "who is hiring data engineers right now";
# MAGIC agency-level skill fingerprint; posting velocity ranking.

# COMMAND ----------

@dlt.table(
    name="agency_hiring_profile",
    comment=(
        "Current-snapshot hiring profile per agency. "
        "Grain: agency_standardized (one row per agency, latest snapshot)."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect_or_fail("non_null_agency", "agency_standardized IS NOT NULL")
@dlt.expect("positive_active_listings", "active_listing_count >= 0")
def agency_hiring_profile() -> DataFrame:
    """
    Build a current-state hiring profile for each agency.

    Derived from the latest snapshot in silver.job_listings_cleaned.

    Metrics:
    - active_listing_count: total open listings in the latest snapshot
    - top_skills: array of top-5 most-mentioned skills across this agency's listings
    - avg_experience_min: average minimum experience required
    - pct_permanent: proportion of listings flagged as permanent
    - posting_velocity_30d: listings added in the last 30 days
    - job_family_breakdown: map of job_family → count

    Returns:
        Gold DataFrame at agency grain.
    """
    cleaned = dlt.read("silver.job_listings_cleaned")
    changes = dlt.read("silver.job_listings_changes")

    # Latest snapshot
    latest_snap = (
        cleaned
        .select(F.max("_snapshot_date").alias("latest"))
        .collect()[0]["latest"]
    )

    current = cleaned.filter(F.col("_snapshot_date") == latest_snap)

    # Combine text for skill extraction
    current = current.withColumn(
        "combined_text",
        F.concat_ws(
            " ",
            F.coalesce(F.col("title"), F.lit("")),
            F.coalesce(F.col("description_clean"), F.lit("")),
            F.coalesce(F.col("requirements_clean"), F.lit("")),
        ),
    ).withColumn("extracted_skills", extract_skills_udf(F.col("combined_text")))

    # Explode skills per listing
    skills_exploded = (
        current
        .select("agency_standardized", "job_id", F.explode("extracted_skills").alias("skill"))
        .dropDuplicates(["agency_standardized", "job_id", "skill"])
    )

    # Top 5 skills per agency
    from pyspark.sql.window import Window
    skill_rank_window = Window.partitionBy("agency_standardized").orderBy(
        F.col("skill_count").desc()
    )

    top_skills = (
        skills_exploded
        .groupBy("agency_standardized", "skill")
        .agg(F.count("job_id").alias("skill_count"))
        .withColumn("rank", F.row_number().over(skill_rank_window))
        .filter(F.col("rank") <= 5)
        .groupBy("agency_standardized")
        .agg(F.collect_list("skill").alias("top_skills"))
    )

    # Job family breakdown map
    job_family_breakdown = (
        current
        .groupBy("agency_standardized", "job_family")
        .agg(F.count("job_id").alias("family_count"))
        .groupBy("agency_standardized")
        .agg(
            F.map_from_arrays(
                F.collect_list("job_family"),
                F.collect_list("family_count"),
            ).alias("job_family_breakdown")
        )
    )

    # Posting velocity: new listings added in last 30 days
    velocity_30d = (
        changes
        .filter(
            (F.col("change_type") == "new_listing")
            & (
                F.col("change_detected_date")
                >= F.date_sub(F.lit(latest_snap).cast("date"), 30)
            )
        )
        .groupBy("agency_standardized")
        .agg(F.count("job_id").alias("posting_velocity_30d"))
    )

    # Core agency metrics
    profile = (
        current
        .groupBy("agency_standardized")
        .agg(
            F.count("job_id").alias("active_listing_count"),
            F.round(F.avg("experience_years_min"), 1).alias("avg_experience_min"),
            F.round(
                F.sum(F.when(F.col("is_permanent") == True, 1).otherwise(0))
                / F.count("job_id") * 100,
                2,
            ).alias("pct_permanent"),
        )
        .join(top_skills, on="agency_standardized", how="left")
        .join(job_family_breakdown, on="agency_standardized", how="left")
        .join(velocity_30d, on="agency_standardized", how="left")
        .fillna(0, subset=["posting_velocity_30d"])
        .withColumn("as_of_date", F.lit(latest_snap).cast("date"))
    )

    return profile
