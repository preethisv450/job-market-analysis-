"""
Predict Salary: the form's inputs, their checks, and the features they map to.

D11  options(), validate(), features(): what the form offers, what it accepts,
     and how a valid input maps onto the model's features.
D13  estimate(): the salary estimate, from the model's stored predictions.

The choices come from the model's own feature manifest
(data/docs/results/ml_feature_manifest.json, written by Pragna's D11 job), so
the form can only offer values the model was trained on: its 132 skills, its
city and job-title levels, and its title-level rules. Experience bands come
from parse_rules.experience_band, the same function the SQL uses.
"""

from __future__ import annotations

import json
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))          # src/, for parse_rules
from parse_rules import experience_band  # noqa: E402

MANIFEST = HERE.parents[1] / "data" / "docs" / "results" / "ml_feature_manifest.json"
OTHER = "Other"
MAX_SKILLS = 10
MAX_YEARS = 40.0


def manifest() -> dict:
    return json.loads(MANIFEST.read_text(encoding="utf-8"))


def options() -> dict[str, list[str]]:
    """What the form offers: only values the model knows."""
    m = manifest()
    cats = m["categorical"]
    titles = sorted(t for t in cats["title_cat"] if t != OTHER)
    cities = [c for c in cats["city_cat"] if c != OTHER]          # most postings first
    return {
        "roles": titles + [OTHER],
        "cities": cities + [OTHER],
        "skills": sorted(m["skills_vocab"]),
    }


@dataclass(frozen=True)
class Inputs:
    role: str
    skills: tuple[str, ...]
    years: float
    city: str


@dataclass
class Checked:
    inputs: Inputs | None
    errors: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)


def validate(role: str | None, skills: list[str] | None, years, city: str | None) -> Checked:
    """
    Check a form submission. Returns Inputs when valid, else the errors to show.
    Notes are things that are allowed but worth saying (an Other role or city).
    """
    opts = options()
    errors, notes = [], []
    skills = list(dict.fromkeys(skills or []))                    # drop repeats, keep order

    if not role:
        errors.append("Pick a role.")
    elif role not in opts["roles"]:
        errors.append(f"'{role}' is not a role the model knows.")
    if not city:
        errors.append("Pick a city.")
    elif city not in opts["cities"]:
        errors.append(f"'{city}' is not a city the model knows.")
    if not skills:
        errors.append("Pick at least one skill.")
    elif len(skills) > MAX_SKILLS:
        errors.append(f"Pick at most {MAX_SKILLS} skills; postings list 2 on average.")
    unknown = [s for s in skills if s not in set(opts["skills"])]
    if unknown:
        errors.append("Not in the model's skill list: " + ", ".join(unknown) + ".")
    try:
        years = float(years)
    except (TypeError, ValueError):
        errors.append("Experience must be a number of years.")
        years = None
    if years is not None and not 0 <= years <= MAX_YEARS:
        errors.append(f"Experience must be between 0 and {MAX_YEARS:.0f} years.")

    if role == OTHER:
        notes.append("Role 'Other' is treated like the many job titles too rare "
                     "to get their own level in the model.")
    if city == OTHER:
        notes.append("City 'Other' groups the places with too few postings to get "
                     "their own level in the model.")
    if errors:
        return Checked(None, errors, notes)
    return Checked(Inputs(role, tuple(skills), float(years), city), [], notes)


def title_level(title: str) -> str:
    """The model's title level, by the manifest's rules in priority order."""
    for level, pattern in manifest()["title_level_rules"].items():
        if re.search(pattern, title.lower()):
            return level
    return "other"


def features(x: Inputs) -> dict:
    """The model's features for this input, as the training job builds them."""
    return {
        "title_cat": x.role,
        "title_level": title_level(x.role),
        "city_cat": x.city,
        "exp_mid": x.years,
        "exp_missing": 0.0,
        "exp_band": experience_band(x.years),
        "skill_count": float(len(x.skills)),
        "skills": list(x.skills),
    }
