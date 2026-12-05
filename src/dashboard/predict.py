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
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import pandas as pd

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


# ---------------------------------------------------------------------------
# D12: the model's stored predictions
# ---------------------------------------------------------------------------

SAMPLE_CSV = HERE.parents[1] / "data" / "samples" / "salary_predictions_sample.csv"


def predictions(load) -> tuple[pd.DataFrame, str]:
    """
    The model's stored predictions, and where they came from.

    1. `salary_predictions` (MongoDB, written by Pragna's D13 job: one document
       per posting, with predicted_salary, predicted_low/high and used_in);
    2. data/samples/salary_predictions_sample.csv, a CSV export of it;
    3. nothing: an empty frame, and the caller shows the D5 sample instead.
    Skills come back as a list whichever source answered.
    """
    import pandas as pd

    df, source = load("salary_predictions"), "salary_predictions"
    if df.empty and SAMPLE_CSV.exists():
        df, source = pd.read_csv(SAMPLE_CSV, dtype={"job_id": str}), SAMPLE_CSV.name
    if df.empty:
        return df, ""
    if "skills" in df:
        df["skills"] = df["skills"].map(
            lambda v: list(v) if isinstance(v, (list, tuple))
            else [s for s in str(v).split("|") if s] if isinstance(v, str) else [])
    return df, source


def held_out(df: pd.DataFrame) -> pd.DataFrame:
    """Postings the model never trained on that state their pay: the honest test."""
    data = df.dropna(subset=["advertised_salary", "predicted_salary"])
    if "used_in" in data:
        data = data[data["used_in"] == "test"]
    return data


def accuracy(test: pd.DataFrame) -> dict:
    """How close the predictions came on held-out postings."""
    err = (test["predicted_salary"] - test["advertised_salary"]).abs()
    ratio = test["predicted_salary"] / test["advertised_salary"]
    out = {"n": len(test),
           "median_abs_error": float(err.median()),
           "within_25pct": float(((ratio >= 0.75) & (ratio <= 1.25)).mean())}
    if {"predicted_low", "predicted_high"} <= set(test.columns):
        inside = ((test["advertised_salary"] >= test["predicted_low"])
                  & (test["advertised_salary"] <= test["predicted_high"]))
        out["in_range"] = float(inside.mean())
    return out


# ---------------------------------------------------------------------------
# D13: an estimate for the form's input, from the stored predictions
# ---------------------------------------------------------------------------

NEIGHBOURS = 30


@dataclass
class Estimate:
    salary: float
    low: float | None
    high: float | None
    used: pd.DataFrame          # the postings the estimate is the median of
    same_role: int
    same_city: int
    widened: bool               # True when the band had too few postings


def estimate(x: Inputs, preds: pd.DataFrame, k: int = NEIGHBOURS) -> Estimate | None:
    """
    The model's predictions for the k stored postings most like this input.

    Every posting in salary_predictions already carries the D13 model's
    prediction and 80% range, so answering from them needs no Spark at page
    load and always agrees with the batch run. Postings in the same experience
    band are ranked by: same role (3 points), same city (2 points), and the
    share of skills in common (up to 2 points); ties go to the closer number
    of years. The estimate is the median of the top k predictions, and the
    range the median of their 80% ranges. If the band has fewer than k
    postings, all postings are ranked instead (widened = True).
    """
    import pandas as pd

    if preds.empty:
        return None
    band = experience_band(x.years)
    pool = preds[preds["exp_band"] == band]
    widened = len(pool) < k
    if widened:
        pool = preds
    want = set(x.skills)
    role = x.role.lower()
    title = pool.get("job_title", pd.Series("", index=pool.index)).fillna("").str.lower()
    same_role = (title == role) if x.role != OTHER else pd.Series(False, index=pool.index)
    same_city = pool["city"] == x.city
    overlap = pool["skills"].map(
        lambda s: len(want & set(s)) / len(want | set(s)) if (want or s) else 0.0)
    years = pool["exp_years"] if "exp_years" in pool else pd.Series(x.years, index=pool.index)
    ranked = pool.assign(_score=3 * same_role + 2 * same_city + 2 * overlap,
                         _gap=(years - x.years).abs(),
                         _same_role=same_role, _same_city=same_city, _overlap=overlap)
    top = ranked.sort_values(["_score", "_gap", "job_id"],
                             ascending=[False, True, True]).head(k)
    has_range = {"predicted_low", "predicted_high"} <= set(top.columns)
    return Estimate(
        salary=float(top["predicted_salary"].median()),
        low=float(top["predicted_low"].median()) if has_range else None,
        high=float(top["predicted_high"].median()) if has_range else None,
        used=top, same_role=int(top["_same_role"].sum()),
        same_city=int(top["_same_city"].sum()), widened=widened)
