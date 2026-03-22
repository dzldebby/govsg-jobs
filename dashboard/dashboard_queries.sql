-- ============================================================================
-- GovSG Jobs Data Platform — Databricks SQL Dashboard Queries
-- ============================================================================
-- Four panels:
--   1. Hiring Velocity Over Time         (line chart)
--   2. Top 10 Skills Demand (6 months)   (line chart)
--   3. Agency Leaderboard                (horizontal bar chart)
--   4. Data Quality Scorecard            (table / KPI cards)
--
-- Usage:
--   In Databricks SQL, create a new Dashboard and add one query per panel.
--   Set each query's visualization as indicated in the panel header comments.
--   Recommended refresh schedule: daily at 07:00 SGT (after pipeline completes).
-- ============================================================================


-- ============================================================================
-- PANEL 1: Hiring Velocity Over Time
-- ============================================================================
-- Visualization : Line chart
-- X-axis        : snapshot_month
-- Y-axes        : new_listings, closed_listings, active_listings (3 lines)
-- Filters       : {{ agency_filter }} (optional dropdown — set to % for all)
-- Description   : Shows the monthly flow of new and closed listings across
--                 all agencies (or a specific agency), and the total active
--                 listing count at end-of-month. Use this to identify seasonal
--                 hiring peaks, the impact of budget cycles, or hiring freezes.
-- ============================================================================

-- Panel 1: Hiring Velocity Over Time
SELECT
    snapshot_month,
    SUM(new_listings)               AS new_listings,
    SUM(closed_listings)            AS closed_listings,
    SUM(active_listings)            AS active_listings,
    ROUND(AVG(avg_listing_duration_days), 1) AS avg_listing_duration_days,
    ROUND(AVG(pct_permanent), 1)    AS avg_pct_permanent
FROM gold.hiring_trends_monthly
WHERE
    -- Agency filter — set to '%' in the dashboard widget to show all agencies.
    -- Replace with a specific canonical agency name to drill down.
    agency_standardized LIKE '{{ agency_filter | default: "%" }}'
    -- Optional: restrict to a specific job family (e.g., 'Information Technology')
    AND (
        '{{ job_family_filter | default: "ALL" }}' = 'ALL'
        OR job_family = '{{ job_family_filter }}'
    )
GROUP BY snapshot_month
ORDER BY snapshot_month ASC;


-- ============================================================================
-- PANEL 2: Top 10 Skills Demand — Last 6 Months
-- ============================================================================
-- Visualization : Line chart (multi-series)
-- X-axis        : snapshot_month
-- Y-axis        : mention_count
-- Series        : skill_name (one line per skill)
-- Description   : Tracks monthly mention counts for the top 10 most-demanded
--                 skills over the last 6 months. Use this to identify rising
--                 skills (LLM, Databricks) vs maturing ones (Hadoop) and to
--                 inform learning roadmaps and hiring strategy.
-- ============================================================================

-- Panel 2: Top 10 Skills Demand Over Last 6 Months
WITH
-- Identify the top 10 skills by total mentions over the full history
top_skills AS (
    SELECT
        skill_name,
        SUM(mention_count) AS total_mentions
    FROM gold.skills_demand
    GROUP BY skill_name
    ORDER BY total_mentions DESC
    LIMIT 10
),
-- Filter skills demand to the last 6 months
recent_demand AS (
    SELECT
        sd.skill_name,
        sd.snapshot_month,
        sd.mention_count,
        sd.pct_of_all_listings,
        sd.mom_change_pct
    FROM gold.skills_demand sd
    INNER JOIN top_skills ts ON sd.skill_name = ts.skill_name
    WHERE sd.snapshot_month >= DATE_FORMAT(
        ADD_MONTHS(CURRENT_DATE(), -6),
        'yyyy-MM'
    )
)
SELECT
    skill_name,
    snapshot_month,
    mention_count,
    ROUND(pct_of_all_listings, 2)   AS pct_of_all_listings,
    ROUND(mom_change_pct, 1)        AS mom_change_pct
FROM recent_demand
ORDER BY skill_name, snapshot_month ASC;


-- ============================================================================
-- PANEL 3: Agency Leaderboard — Top Agencies by Active Data/Tech Listings
-- ============================================================================
-- Visualization : Horizontal bar chart
-- X-axis        : active_listing_count
-- Y-axis        : agency_standardized (sorted descending)
-- Description   : Ranks the top 20 agencies by number of currently active
--                 job listings. The colour band shows the posting velocity
--                 (new listings in the last 30 days) to distinguish
--                 "large agencies with old listings" from "actively hiring now".
-- ============================================================================

-- Panel 3: Agency Leaderboard
SELECT
    agency_standardized,
    active_listing_count,
    posting_velocity_30d,
    ROUND(avg_experience_min, 1)    AS avg_experience_min,
    ROUND(pct_permanent, 1)         AS pct_permanent,
    top_skills,
    as_of_date
FROM gold.agency_hiring_profile
WHERE
    agency_standardized IS NOT NULL
    -- Optional filter: agencies with at least 1 active listing
    AND active_listing_count >= 1
ORDER BY active_listing_count DESC
LIMIT 20;


-- ============================================================================
-- PANEL 4: Data Quality Scorecard
-- ============================================================================
-- Visualization : Table (with conditional formatting on pass_rate columns)
--                 Highlight rows where pass rate < 0.95 in red.
-- Description   : Shows the last 14 days of pipeline run health:
--                 change volumes, DQ pass rates per layer, and overall status.
--                 Use this to detect data quality degradation early and to
--                 demonstrate the reliability of the platform to stakeholders.
-- ============================================================================

-- Panel 4: Data Quality Scorecard — Last 14 Days
SELECT
    run_date,
    pipeline_status,
    -- Change volume
    new_listings_today,
    closed_listings_today,
    modified_listings_today,
    reopened_listings_today,
    -- Row counts
    bronze_row_count,
    silver_row_count,
    gold_trends_row_count,
    -- DQ pass rates (formatted as percentages for readability)
    CASE
        WHEN silver_dq_pass_rate IS NULL THEN 'N/A'
        ELSE CONCAT(ROUND(silver_dq_pass_rate * 100, 1), '%')
    END AS silver_dq_pass_rate,
    CASE
        WHEN gold_dq_pass_rate IS NULL THEN 'N/A'
        ELSE CONCAT(ROUND(gold_dq_pass_rate * 100, 1), '%')
    END AS gold_dq_pass_rate,
    -- Raw numeric pass rates for conditional formatting rules
    silver_dq_pass_rate            AS silver_dq_rate_numeric,
    gold_dq_pass_rate              AS gold_dq_rate_numeric,
    notes
FROM monitoring.pipeline_runs
WHERE run_date >= DATE_FORMAT(DATE_SUB(CURRENT_DATE(), 14), 'yyyy-MM-dd')
ORDER BY run_date DESC;


-- ============================================================================
-- BONUS PANEL: Skills Heatmap — Agency × Skill Co-occurrence
-- ============================================================================
-- Visualization : Table (pivot) or Heatmap
-- Description   : For each of the top 10 agencies, shows the mention count
--                 for each of the top 10 skills in the latest snapshot.
--                 Useful for understanding which agencies are driving demand
--                 for specific skills, and for identifying under-served skill
--                 niches in the public sector.
-- ============================================================================

-- Bonus: Skills × Agency Co-occurrence (latest snapshot)
WITH latest_month AS (
    SELECT MAX(snapshot_month) AS month FROM gold.skills_demand
),
top_agencies AS (
    SELECT agency_standardized
    FROM gold.agency_hiring_profile
    ORDER BY active_listing_count DESC
    LIMIT 10
),
top_skills AS (
    SELECT skill_name
    FROM gold.skills_demand sd
    CROSS JOIN latest_month lm
    WHERE sd.snapshot_month = lm.month
    ORDER BY mention_count DESC
    LIMIT 10
),
agency_skill_counts AS (
    -- Re-derive from silver layer for agency × skill granularity
    SELECT
        s.agency_standardized,
        skill_name,
        COUNT(DISTINCT s.job_id) AS mention_count
    FROM silver.job_listings_cleaned s
    LATERAL VIEW EXPLODE(
        -- NOTE: In production, replace with the skill extraction UDF result
        -- stored in a pre-computed column, or run as a separate materialised view.
        ARRAY('Python', 'SQL', 'PySpark', 'Databricks', 'AWS',
              'Azure', 'Tableau', 'Power BI', 'Machine Learning', 'LLM')
    ) skills_table AS skill_name
    WHERE
        s._snapshot_date = (SELECT MAX(_snapshot_date) FROM silver.job_listings_cleaned)
        AND (
            LOWER(s.description_clean) LIKE CONCAT('%', LOWER(skill_name), '%')
            OR LOWER(s.requirements_clean) LIKE CONCAT('%', LOWER(skill_name), '%')
        )
        AND s.agency_standardized IN (SELECT agency_standardized FROM top_agencies)
    GROUP BY s.agency_standardized, skill_name
)
SELECT
    agency_standardized,
    skill_name,
    mention_count
FROM agency_skill_counts
WHERE skill_name IN (SELECT skill_name FROM top_skills)
ORDER BY agency_standardized, mention_count DESC;
