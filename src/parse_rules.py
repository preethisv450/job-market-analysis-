"""
D4 — Parsing rules: turn messy salary and experience text into numbers.

These are the rules the whole project agrees on, so Pragna's cleaning job and
your Hive/MLlib work produce the same numbers from the same row.

Salary output (all amounts in INR per year):
    salary_min, salary_max, salary_mid, salary_flag

Experience output (years):
    exp_min, exp_max, exp_mid, exp_flag

Design decisions, stated once so the report can quote them:
  1. "Not disclosed by recruiter" and friends become NULL, never 0. A zero
     would drag every average down and the model would learn nonsense.
  2. A single figure ("12 LPA") sets min = max = mid = that figure.
  3. Everything is normalised to annual INR. Monthly pay is multiplied by 12,
     lakh by 100000, crore by 10000000.
  4. Bare numbers below 100 with an annual period are read as lakhs, because
     "5 - 8 P.A." in these datasets always means lakhs, never rupees.
  4b. A scale word applies only to numbers below 1000. "70,000-2 Lacs PA" is
     70,000 rupees to 2 lakh: the two ends of a range need not share a unit.
  5. Anything that survives parsing but lands outside a sane band
     (< 50,000 or > 10 crore a year) is flagged "out_of_range" and treated as
     NULL by downstream code. Keeps scraped garbage out of the model.
  6. "Fresher" / "Entry level" means exp_min = exp_max = 0.
  7. "5+ years" has no upper bound in the text, so max is left NULL and mid
     falls back to min.

Run the tests with:  python3 src/test_parse_rules.py
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, asdict

# ---------------------------------------------------------------------------
# Shared vocabulary
# ---------------------------------------------------------------------------

NOT_DISCLOSED_PATTERNS = [
    "not disclosed",
    "not specified",
    "not mentioned",
    "unspecified",
    "as per industry",
    "as per company",
    "negotiable",
    "best in industry",
    "confidential",
    "doe",  # depends on experience
    "na",
    "n a",
    "none",
    "-",
    "",
]

LAKH_WORDS = r"(?:lakh?s?|lacs?|lpa|l\.p\.a|l(?![a-z]))"
CRORE_WORDS = r"(?:crores?|cr(?![a-z]))"
THOUSAND_WORDS = r"(?:thousand|k(?![a-z]))"

MONTHLY_WORDS = r"(?:per\s*month|p\.?m\.?(?![a-z])|/\s*month|a\s*month|monthly|month)"
ANNUAL_WORDS = r"(?:per\s*annum|p\.?a\.?(?![a-z])|/\s*year|a\s*year|annual(?:ly)?|annum|year|yr|pa)"
WEEKLY_WORDS = r"(?:per\s*week|/\s*week|weekly|week)"
DAILY_WORDS = r"(?:per\s*day|/\s*day|daily|day)"
HOURLY_WORDS = r"(?:per\s*hour|/\s*hour|hourly|hour|hr)"

# Sanity band for annual INR pay.
SALARY_FLOOR = 50_000
SALARY_CEILING = 100_000_000  # 10 crore

# Sanity band for years of experience.
EXP_CEILING = 50


@dataclass
class SalaryParse:
    salary_min: float | None
    salary_max: float | None
    salary_mid: float | None
    salary_flag: str  # parsed | not_disclosed | unparseable | out_of_range

    def as_dict(self) -> dict:
        return asdict(self)


@dataclass
class ExperienceParse:
    exp_min: float | None
    exp_max: float | None
    exp_mid: float | None
    exp_flag: str  # parsed | fresher | open_ended | not_disclosed | unparseable

    def as_dict(self) -> dict:
        return asdict(self)


def _clean(text) -> str:
    """Lower-case, collapse whitespace, drop currency symbols and noise words."""
    if text is None:
        return ""
    if isinstance(text, float) and math.isnan(text):
        return ""
    s = str(text).lower().strip()
    s = s.replace("₹", " rs ")  # ₹
    s = re.sub(r"\b(?:inr|rs\.?|rupees)\b", " ", s)
    s = re.sub(r"[‒–—―]", "-", s)  # en/em dashes -> hyphen
    s = re.sub(r"\s+", " ", s)
    return s.strip()


def _is_not_disclosed(s: str) -> bool:
    if s in NOT_DISCLOSED_PATTERNS:
        return True
    return any(p in s for p in NOT_DISCLOSED_PATTERNS if len(p) > 3)


def _numbers(s: str) -> list[float]:
    """
    Pull numbers out of text, handling Indian digit grouping.

    '2,00,000 - 4,00,000' -> [200000.0, 400000.0]
    '3.5 - 6.5'           -> [3.5, 6.5]
    """
    out: list[float] = []
    for token in re.findall(r"\d[\d,]*(?:\.\d+)?", s):
        try:
            out.append(float(token.replace(",", "")))
        except ValueError:
            continue
    return out


def _numbers_with_units(s: str, fallback_scale: float) -> list[float]:
    """
    Pull numbers out, attaching the scale word that follows each one.

    "60 Lacs-1 Cr PA" -> [6000000, 10000000]. The two ends of a range need not
    share a unit, so applying one scale to the whole string turns 60 lakh into
    60 crore. Each number takes the unit written after it; a number with no
    unit of its own falls back to the scale implied by the rest of the string.
    """
    matches = list(re.finditer(r"\d[\d,]*(?:\.\d+)?", s))
    out: list[float] = []
    for i, m in enumerate(matches):
        try:
            value = float(m.group(0).replace(",", ""))
        except ValueError:
            continue
        nxt = matches[i + 1].start() if i + 1 < len(matches) else len(s)
        span = s[m.end():nxt]
        if re.search(CRORE_WORDS, span):
            scale = 10_000_000.0
        elif re.search(LAKH_WORDS, span):
            scale = 100_000.0
        elif re.search(THOUSAND_WORDS, span):
            scale = 1_000.0
        else:
            scale = fallback_scale
        # A scale word applies only to a number small enough to be written in
        # that unit. At or above 1000 the number is already in rupees.
        out.append(value * scale if (scale > 1.0 and value < 1000) else value)
    return out


# ---------------------------------------------------------------------------
# Salary
# ---------------------------------------------------------------------------

def parse_salary(raw) -> SalaryParse:
    """Rule 1-5 above. Returns annual INR figures."""
    s = _clean(raw)

    if not s or _is_not_disclosed(s):
        return SalaryParse(None, None, None, "not_disclosed")

    values = _numbers(s)
    if not values:
        return SalaryParse(None, None, None, "unparseable")

    # Fallback scale for numbers that carry no unit of their own. Check crore
    # before lakh; check both before thousand so that "15 lakh" is not read as
    # "15 thousand" via a stray 'k'.
    if re.search(CRORE_WORDS, s):
        scale = 10_000_000.0
    elif re.search(LAKH_WORDS, s):
        scale = 100_000.0
    elif re.search(THOUSAND_WORDS, s):
        scale = 1_000.0
    else:
        scale = 1.0

    # Period multiplier to reach "per year".
    if re.search(MONTHLY_WORDS, s):
        period = 12.0
    elif re.search(WEEKLY_WORDS, s):
        period = 52.0
    elif re.search(DAILY_WORDS, s):
        period = 250.0  # working days
    elif re.search(HOURLY_WORDS, s):
        period = 2000.0  # working hours
    else:
        period = 1.0  # annual is the default in these datasets

    # Each number takes the unit written next to it, falling back to the
    # string-level scale. This is what makes "70,000-2 Lacs PA" (70 thousand to
    # 2 lakh) and "60 Lacs-1 Cr PA" parse correctly.
    scaled = [v * period for v in _numbers_with_units(s, scale)]

    # Rule 4: bare small numbers on an annual basis mean lakhs.
    if scale == 1.0 and period == 1.0 and all(v < 100 for v in scaled):
        scaled = [v * 100_000 for v in scaled]

    # A range is the first two numbers; anything beyond that is noise
    # (e.g. a trailing "2024" or a stray bonus figure).
    lo = min(scaled[:2])
    hi = max(scaled[:2])

    if hi < SALARY_FLOOR or lo > SALARY_CEILING:
        return SalaryParse(None, None, None, "out_of_range")

    mid = (lo + hi) / 2.0
    return SalaryParse(round(lo, 2), round(hi, 2), round(mid, 2), "parsed")


# ---------------------------------------------------------------------------
# Experience
# ---------------------------------------------------------------------------

FRESHER_WORDS = ["fresher", "fresh graduate", "entry level", "no experience", "0 year"]


def parse_experience(raw) -> ExperienceParse:
    """Rule 6-7 above. Returns years."""
    s = _clean(raw)

    if not s or _is_not_disclosed(s):
        return ExperienceParse(None, None, None, "not_disclosed")

    if any(w in s for w in FRESHER_WORDS):
        return ExperienceParse(0.0, 0.0, 0.0, "fresher")

    # Months stated on their own: "6 months" -> 0.5 years.
    if re.search(r"month", s) and not re.search(r"year|yr", s):
        months = _numbers(s)
        if months:
            years = [m / 12.0 for m in months[:2]]
            lo, hi = min(years), max(years)
            return ExperienceParse(round(lo, 2), round(hi, 2), round((lo + hi) / 2, 2), "parsed")

    values = [v for v in _numbers(s) if v <= EXP_CEILING]
    if not values:
        return ExperienceParse(None, None, None, "unparseable")

    open_ended = bool(re.search(r"\+|above|more than|minimum|min\.?|at least", s))

    if len(values) == 1:
        lo = values[0]
        if open_ended:
            return ExperienceParse(lo, None, lo, "open_ended")
        return ExperienceParse(lo, lo, lo, "parsed")

    lo, hi = min(values[:2]), max(values[:2])
    return ExperienceParse(lo, hi, round((lo + hi) / 2, 2), "parsed")


def experience_band(exp_mid: float | None) -> str:
    """
    The experience bands used by the D8 Hive query and the report. Defined here
    so the SQL and the Python never disagree about where a boundary sits.
    """
    if exp_mid is None:
        return "Unknown"
    if exp_mid < 1:
        return "0-1 (Fresher)"
    if exp_mid < 3:
        return "1-3 (Junior)"
    if exp_mid < 6:
        return "3-6 (Mid)"
    if exp_mid < 10:
        return "6-10 (Senior)"
    return "10+ (Lead/Principal)"


if __name__ == "__main__":
    samples = [
        "2,00,000 - 4,00,000 PA.",
        "Not Disclosed by Recruiter",
        "12 LPA",
        "10 - 15 LPA",
        "50,000 /month",
        "Rs 3.5 - 6 Lakhs P.A.",
        "₹ 8,00,000 - 12,00,000 per annum",
        "1.2 crore",
        "5 - 8 P.A.",
    ]
    print("SALARY")
    for s in samples:
        print(f"  {s:<36} -> {parse_salary(s).as_dict()}")

    print("\nEXPERIENCE")
    for e in ["5 - 10 yrs", "Fresher", "2+ years", "6 months", "Not specified", "3 yrs"]:
        p = parse_experience(e)
        print(f"  {e:<36} -> {p.as_dict()}  band={experience_band(p.exp_mid)}")
