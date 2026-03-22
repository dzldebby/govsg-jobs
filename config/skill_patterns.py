"""
skill_patterns.py — Regex Patterns for Skill Extraction
=========================================================
Defines SKILL_PATTERNS: a mapping of canonical skill names to their
compiled-ready regex patterns.

Pattern design guidelines:
  - Use \\b word boundaries to avoid false positives
    (e.g., "R" must not match inside "requirements")
  - Use (?:...) non-capturing groups for alternation
  - Use (?i) or compile with re.IGNORECASE (done in skill_extraction.py)
  - Prefer whole-word matches; allow common abbreviation + expansion pairs
  - Avoid overly broad patterns that would match unrelated text

Adding a new skill:
  1. Add "Canonical Name": r"pattern" to this dict
  2. Test with: python -c "from config.skill_patterns import SKILL_PATTERNS; ..."
  3. Open a PR with example sentences that should/should not match
"""

from typing import Dict

# ---------------------------------------------------------------------------
# SKILL_PATTERNS
# Key   : canonical display name (used in dashboard, Gold tables, reports)
# Value : raw regex string (compiled with re.IGNORECASE in skill_extraction.py)
# ---------------------------------------------------------------------------
SKILL_PATTERNS: Dict[str, str] = {

    # ------------------------------------------------------------------ #
    # Languages
    # ------------------------------------------------------------------ #
    "Python":       r"\bpython\b",
    "SQL":          r"\bsql\b",
    "R":            r"\bR\b(?!\s*(?:and|or|the|a|an|in|to|for|of|with|is|are))",  # standalone R
    "Java":         r"\bjava\b(?!script)",           # Java but not JavaScript
    "Scala":        r"\bscala\b",
    "Go":           r"\b(?:golang|go\s+programming|go\s+language|\bgo\b(?=\s+(?:developer|engineer|backend)))\b",
    "Bash":         r"\b(?:bash|shell\s+scripting|bash\s+scripting)\b",

    # ------------------------------------------------------------------ #
    # Data & Analytics
    # ------------------------------------------------------------------ #
    "PySpark":      r"\bpyspark\b",
    "Spark":        r"\b(?:apache\s+)?spark\b",
    "Delta Lake":   r"\bdelta\s+lake\b",
    "Hadoop":       r"\b(?:apache\s+)?hadoop\b",
    "Hive":         r"\b(?:apache\s+)?hive\b",
    "Presto":       r"\b(?:presto|trino)\b",
    "Kafka":        r"\b(?:apache\s+)?kafka\b",
    "Airflow":      r"\b(?:apache\s+)?airflow\b",
    "dbt":          r"\bdbt\b(?:\s+(?:core|cloud))?\b",

    # ------------------------------------------------------------------ #
    # Cloud Platforms
    # ------------------------------------------------------------------ #
    "AWS":          r"\b(?:aws|amazon\s+web\s+services)\b",
    "Azure":        r"\b(?:microsoft\s+)?azure\b",
    "GCP":          r"\b(?:gcp|google\s+cloud(?:\s+platform)?)\b",

    # ------------------------------------------------------------------ #
    # Databases & Warehouses
    # ------------------------------------------------------------------ #
    "Snowflake":    r"\bsnowflake\b",
    "Redshift":     r"\b(?:amazon\s+)?redshift\b",
    "BigQuery":     r"\b(?:google\s+)?bigquery\b",
    "PostgreSQL":   r"\b(?:postgresql|postgres)\b",
    "MySQL":        r"\b(?:mysql|my\s+sql)\b",
    "MongoDB":      r"\b(?:mongodb|mongo)\b",
    "Redis":        r"\bredis\b",
    "Elasticsearch": r"\b(?:elasticsearch|elastic\s+search|opensearch)\b",
    "Databricks":   r"\bdatabricks\b",

    # ------------------------------------------------------------------ #
    # BI & Visualization
    # ------------------------------------------------------------------ #
    "Tableau":      r"\btableau\b",
    "Power BI":     r"\bpower\s*bi\b",
    "Looker":       r"\blooker\b",
    "Grafana":      r"\bgrafana\b",

    # ------------------------------------------------------------------ #
    # DevOps & Infrastructure
    # ------------------------------------------------------------------ #
    "Docker":       r"\bdocker\b",
    "Kubernetes":   r"\b(?:kubernetes|k8s)\b",
    "Terraform":    r"\bterraform\b",
    "Git":          r"\bgit\b(?:\s+(?:hub|lab|ops))?",
    "CI/CD":        r"\b(?:ci[/\\]?cd|continuous\s+integration|continuous\s+deployment|continuous\s+delivery)\b",
    "Prometheus":   r"\bprometheus\b",

    # ------------------------------------------------------------------ #
    # ML / AI Frameworks
    # ------------------------------------------------------------------ #
    "pandas":       r"\bpandas\b",
    "scikit-learn": r"\b(?:scikit[\s\-]?learn|sklearn)\b",
    "TensorFlow":   r"\btensorflow\b",
    "PyTorch":      r"\bpytorch\b",
    "MLflow":       r"\bmlflow\b",
    "SageMaker":    r"\b(?:amazon\s+)?sagemaker\b",

    # ------------------------------------------------------------------ #
    # ML / AI Concepts
    # ------------------------------------------------------------------ #
    "Machine Learning":  r"\b(?:machine\s+learning|ML(?!\s*(?:flow|ops)))\b",
    "Deep Learning":     r"\bdeep\s+learning\b",
    "NLP":               r"\b(?:nlp|natural\s+language\s+processing)\b",
    "LLM":               r"\b(?:llm|large\s+language\s+model|generative\s+ai|gen[\s\-]?ai)\b",
    "ETL":               r"\b(?:etl|extract[\s,]+transform[\s,]+load)\b",
    "ELT":               r"\belt\b",

    # ------------------------------------------------------------------ #
    # LLM / AI Tooling
    # ------------------------------------------------------------------ #
    "OpenAI":       r"\b(?:openai|gpt[\s\-]?(?:3|4|4o)?|chatgpt)\b",
    "LangChain":    r"\blangchain\b",

    # ------------------------------------------------------------------ #
    # Web Frameworks
    # ------------------------------------------------------------------ #
    "FastAPI":      r"\bfastapi\b",
    "Flask":        r"\bflask\b",
    "React":        r"\b(?:react(?:\.?js)?|react\s+native)\b",

    # ------------------------------------------------------------------ #
    # JavaScript / TypeScript
    # ------------------------------------------------------------------ #
    "JavaScript":   r"\b(?:javascript|js\b|node(?:\.?js)?)\b",
    "TypeScript":   r"\btypescript\b",
}
