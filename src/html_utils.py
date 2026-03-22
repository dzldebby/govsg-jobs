"""
html_utils.py — HTML Stripping Utilities
=========================================
Provides a lightweight, dependency-free HTML stripper for cleaning free-text
fields in the Careers@Gov job listings dataset.

Design decision: We use regex rather than a full HTML parser (like BeautifulSoup)
to keep the Databricks cluster's dependency footprint minimal. The job listings
contain simple, predictable HTML (paragraphs, lists, bold/italic) rather than
complex DOM structures, so regex is both sufficient and fast for this use case.

Typical transformations applied:
  - Remove all HTML tags (<p>, <ul>, <li>, <br>, <strong>, etc.)
  - Decode common HTML entities (&amp;, &nbsp;, &#39;, &lt;, &gt;)
  - Normalize whitespace (collapse runs of spaces/newlines to single space)
  - Strip leading/trailing whitespace
"""

import re
from typing import Optional

# ---------------------------------------------------------------------------
# HTML Entity Mapping
# ---------------------------------------------------------------------------
HTML_ENTITY_MAP = {
    "&amp;": "&",
    "&nbsp;": " ",
    "&lt;": "<",
    "&gt;": ">",
    "&quot;": '"',
    "&#39;": "'",
    "&apos;": "'",
    "&ndash;": "–",
    "&mdash;": "—",
    "&lsquo;": "\u2018",
    "&rsquo;": "\u2019",
    "&ldquo;": "\u201C",
    "&rdquo;": "\u201D",
    "&bull;": "•",
    "&middot;": "·",
    "&hellip;": "…",
    "&copy;": "©",
    "&reg;": "®",
    "&trade;": "™",
}

# Pre-compiled regex patterns for performance in UDF hot paths
_RE_HTML_TAG = re.compile(r"<[^>]+>")
_RE_NUMERIC_ENTITY = re.compile(r"&#(\d+);")
_RE_HEX_ENTITY = re.compile(r"&#x([0-9a-fA-F]+);")
_RE_WHITESPACE = re.compile(r"\s+")


def decode_html_entities(text: str) -> str:
    """
    Decode both named and numeric HTML character entities.

    Args:
        text: String potentially containing HTML entities.

    Returns:
        String with all recognised HTML entities decoded to Unicode characters.

    Examples:
        >>> decode_html_entities("Caf&eacute; &amp; Bar")
        'Café & Bar'
        >>> decode_html_entities("&#39;Hello&#39;")
        "'Hello'"
        >>> decode_html_entities("&#x41;")
        'A'
    """
    if not text:
        return text

    # Named entities (e.g., &amp; → &)
    for entity, replacement in HTML_ENTITY_MAP.items():
        text = text.replace(entity, replacement)

    # Decimal numeric entities (e.g., &#39; → ')
    text = _RE_NUMERIC_ENTITY.sub(lambda m: chr(int(m.group(1))), text)

    # Hex numeric entities (e.g., &#x27; → ')
    text = _RE_HEX_ENTITY.sub(lambda m: chr(int(m.group(1), 16)), text)

    return text


def strip_html(html_text: Optional[str]) -> Optional[str]:
    """
    Remove all HTML tags from a string and clean up the resulting text.

    This function is safe to use as a PySpark UDF — it handles None inputs
    and returns None rather than raising an exception.

    Processing steps:
    1. Return None/empty inputs as-is
    2. Replace block-level tags (<br>, <p>, <li>, <div>) with spaces to
       preserve word boundaries (otherwise "word</p><p>word" → "wordword")
    3. Strip remaining HTML tags
    4. Decode HTML entities
    5. Normalize whitespace (tabs, newlines, multiple spaces → single space)
    6. Strip leading/trailing whitespace

    Args:
        html_text: Raw string that may contain HTML markup.

    Returns:
        Plain text string with all HTML removed, or None if input was None.

    Examples:
        >>> strip_html("<p>Hello <strong>World</strong></p>")
        'Hello World'
        >>> strip_html("<ul><li>Item 1</li><li>Item 2</li></ul>")
        'Item 1 Item 2'
        >>> strip_html("No HTML here")
        'No HTML here'
        >>> strip_html(None) is None
        True
        >>> strip_html("   ")
        ''
    """
    if html_text is None:
        return None

    if not html_text.strip():
        return ""

    text = html_text

    # Step 1: Replace block/break tags with a space to avoid run-together words.
    # This handles patterns like "word<br>word" → "word word" and
    # "</li><li>" → " "
    block_tags = re.compile(
        r"<(?:br|p|div|li|tr|th|td|h[1-6]|blockquote|pre|hr)[^>]*>",
        re.IGNORECASE,
    )
    text = block_tags.sub(" ", text)

    # Step 2: Strip all remaining HTML tags
    text = _RE_HTML_TAG.sub("", text)

    # Step 3: Decode HTML entities
    text = decode_html_entities(text)

    # Step 4: Normalize whitespace (tabs, newlines, &nbsp; residuals → single space)
    text = _RE_WHITESPACE.sub(" ", text)

    # Step 5: Strip leading/trailing whitespace
    text = text.strip()

    return text


def strip_html_batch(texts: list) -> list:
    """
    Apply strip_html to a list of strings.

    Convenience wrapper for use outside of Spark (e.g., unit testing, local scripts).

    Args:
        texts: List of raw HTML strings (may contain None values).

    Returns:
        List of cleaned plain-text strings.
    """
    return [strip_html(t) for t in texts]
