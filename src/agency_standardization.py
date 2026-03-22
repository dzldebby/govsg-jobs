"""
agency_standardization.py — Agency Name Normalization
======================================================
Provides a function to normalize Singapore government agency name variants
to their canonical, full legal names.

Design decision: A simple dictionary lookup is used rather than fuzzy matching
(e.g., Levenshtein distance). This is intentional — government agencies have
a small, known set of name variants (abbreviations, common names, rebranded
names) and deterministic exact-match lookups are:
  1. Reproducible: same input always produces the same output
  2. Auditable: the full mapping is visible in config/agency_mapping.py
  3. Fast: O(1) per lookup, no ML overhead
  4. Controllable: adding a new variant requires a deliberate PR review

Fuzzy matching would risk silently mapping "MCCY" to "MCC" if thresholds are
misconfigured. For a domain where precision matters more than recall (analytics
on known agencies), deterministic mapping is the right trade-off.

To add a new agency variant:
  1. Add the raw_name → canonical_name pair to config/agency_mapping.py
  2. Open a PR with the source reference (e.g., Careers@Gov listing URL)
"""

from typing import Dict, Optional

from config.agency_mapping import AGENCY_MAPPING

# ---------------------------------------------------------------------------
# Normalisation helpers
# ---------------------------------------------------------------------------

def _normalize_key(raw: str) -> str:
    """
    Produce a normalized lookup key by stripping whitespace and lower-casing.

    This allows the AGENCY_MAPPING to be maintained in its natural casing
    while still matching minor whitespace/casing variations in the source data.

    Args:
        raw: Raw agency name string.

    Returns:
        Normalized string for use as a dict key.
    """
    return raw.strip().lower()


# Build a case-insensitive lookup index at import time.
# Keys: normalized (lowercase, stripped) variants
# Values: canonical agency names
_NORMALIZED_MAPPING: Dict[str, str] = {
    _normalize_key(k): v
    for k, v in AGENCY_MAPPING.items()
}


def standardize_agency_name(raw_agency: Optional[str]) -> Optional[str]:
    """
    Normalize a raw agency name to its canonical form.

    Lookup is case-insensitive and whitespace-tolerant. If no mapping is found,
    the input is returned stripped of leading/trailing whitespace (preserving
    original casing). Returns None for None input.

    Args:
        raw_agency: Raw agency name string from the source data (may be None).

    Returns:
        Canonical agency name, or the stripped original if no mapping exists,
        or None if the input was None.

    Examples:
        >>> standardize_agency_name("GovTech")
        'Government Technology Agency'
        >>> standardize_agency_name("MOF")
        'Ministry of Finance'
        >>> standardize_agency_name("  hsa  ")
        'Health Sciences Authority'
        >>> standardize_agency_name("Unknown Agency XYZ")
        'Unknown Agency XYZ'
        >>> standardize_agency_name(None) is None
        True
    """
    if raw_agency is None:
        return None

    # Look up normalized key first
    normalized_key = _normalize_key(raw_agency)
    canonical = _NORMALIZED_MAPPING.get(normalized_key)

    if canonical:
        return canonical

    # No mapping found — return stripped original
    return raw_agency.strip()


def get_canonical_agencies() -> list:
    """
    Return a sorted list of all canonical agency names in the mapping.

    Useful for validation, dashboards, and documentation.

    Returns:
        Sorted list of unique canonical agency name strings.
    """
    return sorted(set(AGENCY_MAPPING.values()))


def get_known_variants(canonical_name: str) -> list:
    """
    Return all known raw variants that map to a given canonical agency name.

    Args:
        canonical_name: The canonical agency name to look up.

    Returns:
        List of raw variant strings that map to this canonical name.

    Examples:
        >>> get_known_variants("Government Technology Agency")
        ['GovTech', 'Govtech', 'GTA', 'Government Technology Agency (GovTech)']
    """
    return [
        raw for raw, canonical in AGENCY_MAPPING.items()
        if canonical == canonical_name
    ]
