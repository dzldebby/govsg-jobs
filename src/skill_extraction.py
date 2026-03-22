"""
skill_extraction.py — Regex-Based Skill Extraction
====================================================
Extracts a deduplicated list of matched skill names from free-text job
listing fields (title, description, requirements, responsibilities).

Design decision: Regex keyword matching vs. LLMs
-------------------------------------------------
We deliberately use pattern matching rather than a language model for
skill extraction. The reasoning:

1. **Reproducibility**: Regex is deterministic — same text always returns
   the same skills. LLM outputs can vary between runs/model versions.

2. **Cost & latency**: Calling an LLM API on every listing every day adds
   per-call cost and seconds of latency. Regex runs in microseconds.

3. **Auditable taxonomy**: The skill list is explicitly defined in
   config/skill_patterns.py. There are no hidden embeddings or probabilistic
   thresholds. Adding or removing a skill requires a deliberate code change.

4. **Sufficient for a closed vocabulary**: We are not trying to discover new
   skills — we are tracking a known set of ~50 data/tech skills. For this
   closed-vocabulary task, regex is the right tool.

5. **Word-boundary safety**: All patterns use \\b word boundaries to avoid
   false positives (e.g., "R" matching inside "requirements", "Go" matching
   inside "goals").

Limitations: This approach misses paraphrased mentions ("proficient in the
Spark framework" would not match if "Spark" isn't in the text verbatim) and
doesn't handle synonyms beyond what's explicitly encoded in the patterns.
These are acceptable trade-offs for a daily batch analytics pipeline.
"""

import re
from typing import List, Optional

from config.skill_patterns import SKILL_PATTERNS

# Pre-compile all regex patterns at import time for efficiency in hot paths.
# Each compiled pattern is stored alongside its skill name.
_COMPILED_PATTERNS = [
    (skill_name, re.compile(pattern, re.IGNORECASE))
    for skill_name, pattern in SKILL_PATTERNS.items()
]


def extract_skills_from_text(text: Optional[str]) -> List[str]:
    """
    Extract a deduplicated list of matched skill names from a text string.

    Matching is case-insensitive. Each skill is returned at most once,
    regardless of how many times it appears in the text. The order of returned
    skills is deterministic (alphabetical by skill name).

    This function is safe to use as a PySpark UDF — it handles None inputs
    and never raises exceptions.

    Args:
        text: Free-text string (e.g., concatenated job description + requirements).

    Returns:
        Alphabetically sorted list of matched skill name strings.
        Returns an empty list for None or empty input.

    Examples:
        >>> extract_skills_from_text("Must know Python, SQL, and PySpark")
        ['PySpark', 'Python', 'SQL']
        >>> extract_skills_from_text("Experience with AWS and Azure is preferred")
        ['AWS', 'Azure']
        >>> extract_skills_from_text(None)
        []
        >>> extract_skills_from_text("")
        []
    """
    if not text:
        return []

    matched_skills = []
    for skill_name, pattern in _COMPILED_PATTERNS:
        if pattern.search(text):
            matched_skills.append(skill_name)

    # Return sorted for determinism — makes unit tests reliable
    return sorted(matched_skills)


def extract_skills_with_context(
    text: Optional[str], context_chars: int = 60
) -> List[dict]:
    """
    Extract matched skills along with surrounding context text.

    Useful for debugging pattern matches and verifying extraction quality
    without needing to re-run the full pipeline.

    Args:
        text: Free-text string to extract from.
        context_chars: Number of characters before/after the match to include.

    Returns:
        List of dicts with keys: skill_name, match_text, context.
        Empty list for None/empty input.

    Examples:
        >>> results = extract_skills_with_context("Strong Python skills required.")
        >>> results[0]['skill_name']
        'Python'
    """
    if not text:
        return []

    results = []
    for skill_name, pattern in _COMPILED_PATTERNS:
        for match in pattern.finditer(text):
            start = max(0, match.start() - context_chars)
            end = min(len(text), match.end() + context_chars)
            context = text[start:end].strip()
            results.append({
                "skill_name": skill_name,
                "match_text": match.group(),
                "context": f"...{context}..." if start > 0 or end < len(text) else context,
            })
            break  # Only capture first match per skill per text (dedup)

    return sorted(results, key=lambda x: x["skill_name"])


def count_skill_mentions(text: Optional[str]) -> dict:
    """
    Count the total number of regex matches per skill in the given text.

    Unlike extract_skills_from_text (which deduplicates), this counts every
    occurrence of each pattern. Useful for weighting skill prominence.

    Args:
        text: Free-text string to count matches in.

    Returns:
        Dict mapping skill_name → mention count for skills with count >= 1.
        Empty dict for None/empty input.
    """
    if not text:
        return {}

    counts = {}
    for skill_name, pattern in _COMPILED_PATTERNS:
        n = len(pattern.findall(text))
        if n > 0:
            counts[skill_name] = n

    return counts
