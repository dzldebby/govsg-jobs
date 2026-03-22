# GovSG Jobs Data Platform

A production-grade **Medallion Architecture** data platform built on **Databricks** that ingests, cleans, enriches, and analyzes Singapore government job listings published via the [Careers@Gov open dataset](https://raw.githubusercontent.com/opengovsg/careersgovsg-jobs-data/main/data/job-listings.json). The platform surfaces hiring trends, skills demand signals, and agency-level workforce insights through a Databricks SQL dashboard — giving data practitioners, policy analysts, and job seekers a structured, queryable view of public sector hiring in Singapore.

---

## Architecture

```mermaid
flowchart LR
    subgraph Source
        GH["🌐 GitHub Raw JSON\ncareersgovsg-jobs-data"]
    end

    subgraph Bronze["Bronze Layer\n(Append-Only Delta Table)"]
        B1["bronze.job_listings\n• Raw JSON preserved\n• Ingestion metadata\n• Idempotency guard"]
        DQB["⚠️ DQ Checks\n✗ valid_job_id (FAIL)\n✗ valid_title (FAIL)\n~ has_closing_date (WARN)"]
    end

    subgraph Silver["Silver Layer\n(DLT Pipeline)"]
        S1["silver.job_listings_cleaned\n• HTML stripped\n• Agency normalized\n• Dates parsed\n• Experience parsed"]
        S2["silver.job_listings_changes\n• SCD Type 2 log\n• new / modified /\n  closed / reopened"]
        DQS["⚠️ DQ Checks\n✗ valid_agency (FAIL)\n✗ valid_closing_date (FAIL)\n~ valid_experience (WARN)"]
    end

    subgraph Gold["Gold Layer\n(DLT Pipeline)"]
        G1["gold.hiring_trends_monthly\nAgency × Month × Field"]
        G2["gold.skills_demand\nSkill × Month"]
        G3["gold.agency_hiring_profile\nAgency (current snapshot)"]
    end

    subgraph Observability
        M["monitoring.pipeline_runs\nDaily health metrics\n& DQ pass rates"]
    end

    subgraph Presentation
        DASH["📊 Databricks SQL Dashboard\n• Hiring velocity\n• Skills demand\n• Agency leaderboard\n• DQ scorecard"]
    end

    GH -->|"Daily schedule\n(Databricks Workflow)"| B1
    B1 --- DQB
    B1 -->|"DLT Streaming"| S1
    B1 -->|"Change detection"| S2
    S1 --- DQS
    S1 --> G1
    S2 --> G1
    S1 --> G2
    S1 --> G3
    Bronze --> M
    Silver --> M
    Gold --> DASH
    M --> DASH
```

---

## Design Decisions

### Why Append-Only Bronze?
The Bronze layer is a **raw, immutable landing zone** — every daily snapshot is preserved as-is alongside ingestion metadata (`_ingestion_timestamp`, `_source_url`, `_snapshot_date`). This means we never lose the original data, we can replay the entire pipeline from scratch, and we can audit exactly what the source looked like on any given day. Overwriting would destroy this audit trail.

### Why SCD Type 2 for Change Tracking?
Government job listings change over time — closing dates shift, descriptions are updated, listings are pulled and reposted. A simple "latest state" table would silently lose this history. **Slowly Changing Dimension Type 2** in `silver.job_listings_changes` captures every discrete change event (`new_listing`, `modified`, `closed`, `reopened`) with before/after values, enabling analysis of listing churn, time-to-fill, and agency posting behaviour over time.

### Why Keyword Matching Over LLMs for Skill Extraction?
LLMs would be more semantically rich but introduce **latency, cost, and non-determinism** into a daily batch pipeline. For a defined, relatively stable taxonomy of ~50 data/tech skills, **regex keyword matching** is reproducible (same input → same output every run), explainable (you can see exactly which pattern matched), fast (<1ms per listing), and free. The skill taxonomy can be extended without reprocessing history — just add a new pattern and backfill.

### Why Delta Live Tables Over Plain Spark Jobs?
**DLT** provides built-in data quality expectations (fail/warn/drop), automatic dependency resolution, incremental processing, observability via the event log, and simplified orchestration. Plain Spark jobs require hand-rolling all of this. DLT expectations also integrate directly with the monitoring layer, giving us pass/fail rates per layer without any extra instrumentation code.

---

## Data Quality Framework

Data quality is enforced as a **visible, first-class layer** at each stage of the pipeline using DLT Expectations.

| Layer  | Expectation            | Rule                                      | On Failure |
|--------|------------------------|-------------------------------------------|------------|
| Bronze | `valid_job_id`         | `uuid IS NOT NULL`                        | **FAIL**   |
| Bronze | `valid_title`          | `title IS NOT NULL AND length(title) > 0` | **FAIL**   |
| Bronze | `has_closing_date`     | `closingDate IS NOT NULL`                 | WARN       |
| Silver | `valid_agency`         | `agency_standardized IS NOT NULL`         | **FAIL**   |
| Silver | `valid_closing_date`   | `closing_date >= current_date()`          | **FAIL**   |
| Silver | `valid_experience`     | `experience_years_min >= 0`               | WARN       |
| Gold   | `non_null_month`       | `snapshot_month IS NOT NULL`              | **FAIL**   |
| Gold   | `positive_counts`      | `new_listings >= 0`                       | WARN       |

Pass rates for all expectations are written daily to `monitoring.pipeline_runs` and surfaced in the DQ Scorecard dashboard panel.

---

## Repository Structure

```
govsg-jobs-data-platform/
├── README.md                          # This file
├── notebooks/
│   ├── 01_bronze_ingestion.py         # Fetch + land raw JSON to Delta
│   ├── 02_silver_dlt_pipeline.py      # DLT: clean, normalize, SCD Type 2
│   ├── 03_gold_dlt_pipeline.py        # DLT: aggregate Gold tables
│   └── 04_monitoring_report.py        # Daily pipeline health report
├── src/
│   ├── html_utils.py                  # HTML stripping utilities
│   ├── skill_extraction.py            # Regex-based skill tagging
│   ├── agency_standardization.py      # Agency name normalization
│   └── change_detection.py            # SCD Type 2 change detection logic
├── config/
│   ├── skill_patterns.py              # SKILL_PATTERNS regex dictionary
│   └── agency_mapping.py              # AGENCY_MAPPING variant dictionary
├── workflows/
│   └── daily_pipeline.json            # Databricks Workflow definition
└── dashboard/
    └── dashboard_queries.sql          # SQL for all 4 dashboard panels
```

---

## How to Run

### Prerequisites
- [Databricks Community Edition](https://community.cloud.databricks.com/) (free) or a Databricks workspace
- Python 3.9+
- Git

### Setup

1. **Clone this repository**
   ```bash
   git clone https://github.com/<your-username>/govsg-jobs-data-platform.git
   ```

2. **Import notebooks into Databricks**
   - In Databricks, go to **Workspace → Import**
   - Import each `.py` file from the `notebooks/` folder
   - Or use the Databricks CLI: `databricks workspace import_dir notebooks /Workspace/govsg-jobs-data-platform`

3. **Upload helper modules**
   - Upload `src/` and `config/` to DBFS or attach as a library
   - Recommended: store at `dbfs:/FileStore/govsg-jobs-data-platform/`

4. **Run Bronze ingestion first**
   - Open `01_bronze_ingestion.py` and run all cells
   - Verify `bronze.job_listings` is created

5. **Create DLT Pipelines**
   - In Databricks, go to **Delta Live Tables → Create Pipeline**
   - Create one pipeline for `02_silver_dlt_pipeline.py`
   - Create one pipeline for `03_gold_dlt_pipeline.py`
   - Set storage location to `dbfs:/delta/govsg_jobs/`

6. **Deploy the Workflow**
   - Go to **Workflows → Create Job**
   - Import `workflows/daily_pipeline.json` or configure manually
   - Set trigger to daily at your preferred time (e.g., 06:00 SGT)

7. **Create the Dashboard**
   - In Databricks SQL, create a new dashboard
   - Add four query panels using the SQL in `dashboard/dashboard_queries.sql`
   - Set refresh schedule to daily

---

## Sample Insights

The Gold layer is designed to answer questions like:

- **Hiring velocity**: Which months see the most government hiring? Are there seasonal patterns?
- **Skills demand**: Is Python demand growing relative to Java? When did "LLM" start appearing in government job postings?
- **Agency profiles**: Which agencies are the most active data/tech hirers? What's GovTech's most-requested skill right now?
- **Listing churn**: How often are listings modified after posting? What's the typical time between posting and closing?
- **Permanent vs contract**: Is the public sector shifting toward contract roles in tech?

> Note: Insights are generated from the open Careers@Gov dataset. Data reflects publicly listed roles only and may not capture all government hiring activity.

---

## Contributing

Pull requests welcome. Please ensure:
- New skill patterns are added to `config/skill_patterns.py` with a test case
- Agency variants are added to `config/agency_mapping.py`
- All notebooks include docstrings and inline comments explaining design decisions

---

## License

MIT License — see [LICENSE](LICENSE) for details.

---

*Built by Debby Ling — Singapore government data, made queryable.*
