"""
Title and city normalisation rules, shared by Spark and MapReduce.

The rules are plain data (regex lists and an alias table), so there is one
definition:
  * src/clean_jobs_spark.py builds Spark column expressions from them (D4);
  * the MapReduce mappers (D7) call the pure-Python functions below, which
    apply the same rules to one string at a time.

The Python functions copy Spark's string semantics where they differ from
Python's, so both sides produce the same value for the same input:
  * F.trim removes spaces only, not tabs or newlines   -> str.strip(" ")
  * F.initcap capitalises words separated by spaces    -> initcap()
  * Java regex \\s is ASCII whitespace; Python's is Unicode -> _java_regex()
src/mr_role_city_counts.py checks the two against each other on every posting.
"""

from __future__ import annotations

import re

# Values that mean "nothing here" but are not empty. The dataset has company
# names "NA" (4 rows) and "." (2 rows); left alone they become real companies.
PLACEHOLDERS = ["", "NA", "N/A", "NULL", "NONE", "NIL", "-", "."]

# "SR. SOFTWARE ENGINEER-II" and "Senior Software Engineer II" must land in the
# same bucket or the D7 role counts produce one row per spelling.
#
# The optional dot sits AFTER the word boundary. With `\bsr\.?\b` the regex
# cannot end on "." before a space (no boundary there), so it backtracks, matches
# "sr" alone and leaves "Senior. Software Engineer" (D4 audit found 45 such rows).
TITLE_REPLACEMENTS = [
    (r"\bsr\b\.?", "senior"),
    (r"\bjr\b\.?", "junior"),
    (r"\bassoc\b\.?", "associate"),
    (r"\bmgr\b\.?", "manager"),
    (r"\bdev\b", "developer"),
    (r"\bengg?\b\.?", "engineer"),
    (r"\bi{2,3}\b", ""),       # trailing II / III level markers
    (r"[-_/]+", " "),
    (r"[^a-z0-9+#. ]+", " "),
    # Dots are kept inside tokens (".net", "vue.js", "4.3 lpa", "b.tech") but a
    # dot before a space or the end is sentence punctuation: "Key Accounts Manager."
    (r"\.+(?=\s|$)", ""),
    (r"\s+", " "),
]

# "Hybrid - Pune" and "Work From Home - Pune" are Pune.
REMOTE_PREFIX = r"(?i)^\s*(hybrid|remote|work from home|wfh)\s*-\s*"
# Postings list the primary city first: "Bengaluru, Hyderabad", "Pune(Hinjewadi)".
CITY_SPLIT = r"[,/(]"

# Spellings of one city, after initcap, mapped to the name used everywhere.
CITY_ALIASES = {
    "Bengaluru": ["Bangalore", "Bengaluru", "Bangalore City"],
    "Delhi NCR": ["Delhi", "New Delhi", "Delhi Ncr", "Ncr"],
    "Gurgaon": ["Gurugram", "Gurgaon"],
    "Mumbai": ["Bombay", "Mumbai", "Mumbai Suburban", "Mumbai City"],
    "Chennai": ["Madras", "Chennai"],
    "Kolkata": ["Calcutta", "Kolkata"],
    "Thiruvananthapuram": ["Trivandrum", "Thiruvananthapuram"],
}

# ---------------------------------------------------------------------------
# Pure-Python versions, one string at a time (MapReduce mappers, tests).
# ---------------------------------------------------------------------------


def _java_regex(pattern: str) -> re.Pattern:
    """Compile a pattern written for Spark (Java regex) with Java's ASCII \\s."""
    return re.compile(pattern.replace(r"\s", r"[ \t\n\x0b\f\r]"))


_TITLE_RULES = [(_java_regex(p), r) for p, r in TITLE_REPLACEMENTS]
_REMOTE = _java_regex(REMOTE_PREFIX)
_SPLIT = re.compile(CITY_SPLIT)
_SPACES = _java_regex(r"\s+")
_ALIAS = {spelling: city for city, spellings in CITY_ALIASES.items() for spelling in spellings}


def initcap(s: str) -> str:
    """Spark's initcap: lower-case everything, then upper-case the first letter after each space."""
    return " ".join(w[:1].upper() + w[1:] for w in s.lower().split(" "))


def blank_to_null(s: str | None) -> str | None:
    """Trim spaces; blanks and placeholder text become None."""
    if s is None:
        return None
    t = s.strip(" ")
    return None if t.upper() in PLACEHOLDERS else t


def normalise_title(title: str | None) -> str | None:
    """'SR. Software Engg-II' -> 'Senior Software Engineer'."""
    if title is None:
        return None
    out = title.strip(" ").lower()
    for rx, replacement in _TITLE_RULES:
        out = rx.sub(replacement, out)
    return initcap(out.strip(" "))


def first_city(location: str | None) -> str | None:
    """'Bangalore/Bengaluru, Hyderabad' -> 'Bengaluru'; None when there is no city."""
    if location is None:
        return None
    loc = _REMOTE.sub("", location, count=1)
    city = _SPACES.sub(" ", _SPLIT.split(loc)[0].strip(" "))
    city = initcap(city)
    if city == "":
        return None
    return _ALIAS.get(city, city)
