"""
Career fit: match score, skill-gap roadmap, free courses.

No new dataset and no API key. Everything comes from what the pipeline
already produced:

    skills dictionary (src/skills.py)      139 canonical skills + spellings, to
                                           read skills out of a resume or a posting
    role_skill_counts  (optional)          skill shares per job title, full data
    salary_predictions (D13 / sample CSV)  job_title + skills of every posting,
                                           to build role profiles when the
                                           table above is not loaded
    top_skills, skill_premium              demand and pay per skill
    skill_edges (D14-D15)                  lift between skills, for "you know X,
                                           which goes with Y"
    data/career/free_courses.csv           hand-checked free courses; every
                                           other skill gets search links

Nothing here imports Streamlit, so it can be tested on its own.
"""

from __future__ import annotations

import csv
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import quote_plus

import pandas as pd

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))            # src/, for skills.py
import skills as skill_dict  # noqa: E402

COURSES_CSV = HERE.parents[1] / "data" / "career" / "free_courses.csv"
MIN_ROLE_POSTINGS = 20      # a role profile needs this many postings
CORE_SHARE = 0.10           # a skill is "core" for a role if >= 10% of its postings ask
MAX_CORE = 15


# ---------------------------------------------------------------------------
# Reading skills
# ---------------------------------------------------------------------------

def all_skills() -> list[str]:
    return sorted(skill_dict.SKILL_DICTIONARY)


def read_skills(text: str) -> list[str]:
    """Canonical skills in free text (a resume, a posting), via the pipeline's dictionary."""
    return skill_dict.extract_skills(text or "", max_skills=60)


def norm_title(title) -> str:
    """'Data Engineer - II (Remote)' -> 'data engineer ii remote'."""
    t = re.sub(r"[^a-z0-9+#. ]+", " ", str(title or "").lower())
    return re.sub(r"\s+", " ", t).strip()


# ---------------------------------------------------------------------------
# Target profiles: which skills a job asks for, and how strongly
# ---------------------------------------------------------------------------

@dataclass
class Profile:
    name: str
    source: str
    postings: int                 # postings behind the profile (0 for a pasted posting)
    skills: pd.DataFrame          # skill, share (0-1), postings


ROLE_TABLE_COLUMNS = ["role", "skill", "postings", "role_postings"]


def role_table(load) -> tuple[pd.DataFrame, str]:
    """
    One row per (role, skill): how many of the role's postings ask for the
    skill, and how many postings the role has. Only roles with at least
    MIN_ROLE_POSTINGS postings. From `role_skill_counts` when it is loaded
    (MongoDB or data/docs/results/role_skill_counts.csv), else built from the
    job titles and skills in salary_predictions.
    """
    table = load("role_skill_counts")
    if not table.empty and set(ROLE_TABLE_COLUMNS) <= set(table.columns):
        table = table[table["role_postings"] >= MIN_ROLE_POSTINGS]
        return table[ROLE_TABLE_COLUMNS].reset_index(drop=True), "role_skill_counts"
    preds, source = _postings(load)
    if preds.empty:
        return pd.DataFrame(columns=ROLE_TABLE_COLUMNS), ""
    size = preds["role_key"].value_counts()
    preds = preds[preds["role_key"].isin(size[size >= MIN_ROLE_POSTINGS].index)]
    if preds.empty:
        return pd.DataFrame(columns=ROLE_TABLE_COLUMNS), source
    # a role is named by its most common spelling of the title
    names = preds.groupby("role_key")["job_title"].agg(lambda t: t.value_counts().index[0])
    long = preds.assign(skill=preds["skills"].map(lambda x: sorted(set(x)))).explode("skill")
    long = long.dropna(subset=["skill"])
    out = (long.groupby(["role_key", "skill"]).size().rename("postings").reset_index())
    out["role_postings"] = out["role_key"].map(size).astype(int)
    out["role"] = out["role_key"].map(names)
    return out[ROLE_TABLE_COLUMNS], source


def role_options(load) -> tuple[list[str], str]:
    """Job titles with enough postings for a profile, most posted first."""
    table, source = role_table(load)
    if table.empty:
        return [], source
    roles = table.groupby("role")["role_postings"].max().sort_values(ascending=False)
    return list(roles.index), source


def _postings(load) -> tuple[pd.DataFrame, str]:
    """Every posting's title and skills, from salary_predictions (or its sample)."""
    import predict
    preds, source = predict.predictions(load)
    if preds.empty or "job_title" not in preds:
        return pd.DataFrame(), ""
    preds = preds[["job_title", "skills"]].copy()
    preds["role_key"] = preds["job_title"].map(norm_title)
    return preds, source


def _profile(role: str, rows: pd.DataFrame, source: str) -> Profile:
    n = int(rows["role_postings"].max())
    out = rows.assign(share=rows["postings"] / n)[["skill", "share", "postings"]]
    return Profile(role, source, n,
                   out.sort_values("share", ascending=False).reset_index(drop=True))


def role_profile(role: str, load) -> Profile | None:
    """Share of a role's postings that ask for each skill."""
    table, source = role_table(load)
    rows = table[table["role"] == role]
    return None if rows.empty else _profile(role, rows, source)


def rank_roles(mine: list[str], load, top: int = 10) -> pd.DataFrame:
    """
    Every role scored against your skills, best fit first: the "jobs that
    fit you" list. Roles where you have none of the core skills are left out.
    """
    table, source = role_table(load)
    if table.empty or not mine:
        return pd.DataFrame()
    rows = []
    for role, grp in table.groupby("role"):
        p = _profile(role, grp, source)
        m = match(mine, p)
        if m.matched.empty:
            continue
        rows.append({"role": role, "score": m.score,
                     "have": f"{len(m.matched)} of {len(m.matched) + len(m.missing)}",
                     "learn_next": ", ".join(m.missing["skill"].head(3)),
                     "postings": p.postings})
    if not rows:
        return pd.DataFrame()
    out = pd.DataFrame(rows).sort_values(["score", "postings"], ascending=[False, False])
    return out.head(top).reset_index(drop=True)


def posting_profile(text: str) -> Profile:
    """A pasted job posting: every skill it names counts equally."""
    found = read_skills(text)
    return Profile("the pasted posting", "pasted text", 0,
                   pd.DataFrame({"skill": found, "share": [1.0] * len(found),
                                 "postings": [0] * len(found)}))


def core_skills(p: Profile) -> pd.DataFrame:
    """The skills a match is scored on: asked for by >= 10% of the role's postings
    (at most 15; at least the top 5), or every skill a pasted posting names."""
    s = p.skills.sort_values("share", ascending=False)
    if p.postings == 0:
        return s.reset_index(drop=True)
    core = s[s["share"] >= CORE_SHARE].head(MAX_CORE)
    return (core if len(core) >= 5 else s.head(5)).reset_index(drop=True)


# ---------------------------------------------------------------------------
# Match score
# ---------------------------------------------------------------------------

@dataclass
class Match:
    score: float                                  # 0-100
    matched: pd.DataFrame                         # skill, share, weight_pct
    missing: pd.DataFrame                         # skill, share, gain (points)
    extra: list[str] = field(default_factory=list)  # your skills the target doesn't need
    reasons: list[str] = field(default_factory=list)


def match(mine: list[str], p: Profile) -> Match:
    """
    Weighted coverage of the target's core skills.

    Each core skill weighs its share of the role's postings, so covering
    "SQL" (asked by 60%) counts for more than "Airflow" (12%). For a pasted
    posting all its skills weigh the same. Score = covered weight / total.
    A missing skill's "gain" is the points the score would rise by adding it.
    """
    core = core_skills(p)
    have = set(mine)
    total = float(core["share"].sum()) or 1.0
    core = core.assign(gain=100 * core["share"] / total)
    got = core[core["skill"].isin(have)]
    miss = core[~core["skill"].isin(have)].sort_values("gain", ascending=False)
    score = 100 * float(got["share"].sum()) / total if len(core) else 0.0

    reasons = []
    if len(core) == 0:
        reasons.append("The target names no skill from the dictionary, so there is "
                       "nothing to score against.")
    else:
        what = ("weighted by how often its postings ask for each"
                if p.postings else "each counted equally")
        reasons.append(f"You have {len(got)} of the {len(core)} core skills for "
                       f"{p.name}, {what}.")
        if len(got):
            top = got.iloc[0]
            reasons.append(f"Strongest match: {top['skill']}"
                           + (f", asked for in {top['share']:.0%} of its postings."
                              if p.postings else "."))
        if len(miss):
            top = miss.iloc[0]
            reasons.append(f"Biggest gap: {top['skill']}, worth +{top['gain']:.0f} points"
                           + (f" ({top['share']:.0%} of postings ask for it)."
                              if p.postings else "."))
    extra = sorted(have - set(p.skills["skill"]))
    return Match(score, got.rename(columns={"gain": "weight_pct"}).reset_index(drop=True),
                 miss.reset_index(drop=True), extra, reasons)


# ---------------------------------------------------------------------------
# Skill gap roadmap
# ---------------------------------------------------------------------------

def courses() -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = {}
    if COURSES_CSV.exists():
        with COURSES_CSV.open(encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                out.setdefault(row["skill"], []).append(row)
    return out


def course_links(skill: str, curated: dict[str, list[dict]] | None = None) -> list[dict]:
    """Hand-checked courses first, then free search links that always work."""
    curated = courses() if curated is None else curated
    q = quote_plus(f"{skill} tutorial for beginners")
    return curated.get(skill, []) + [
        {"provider": "YouTube", "title": f"{skill}: free video tutorials",
         "url": f"https://www.youtube.com/results?search_query={q}", "checked": "search"},
        {"provider": "freeCodeCamp", "title": f"{skill}: free articles and courses",
         "url": f"https://www.freecodecamp.org/news/search/?query={quote_plus(skill)}",
         "checked": "search"},
    ]


def roadmap(m: Match, mine: list[str], load, steps: int = 6,
            band: str | None = None) -> pd.DataFrame:
    """
    The missing skills in the order that raises the score most, each with:
    points gained, demand across all postings, pay premium, a skill you
    already have that goes with it (highest lift), and where to learn it.
    With band (the user's experience level), also how many postings at that
    level ask for the skill, from skill_city_exp_counts.
    """
    if m.missing.empty:
        return pd.DataFrame()
    demand = load("top_skills").set_index("skill") if not load("top_skills").empty else None
    premium = load("skill_premium").set_index("skill") if not load("skill_premium").empty else None
    edges = load("skill_edges")
    at_level = None
    if band:
        sce = load("skill_city_exp_counts")
        if not sce.empty and {"skill", "exp_band", "posting_count"} <= set(sce.columns):
            at_level = sce[sce["exp_band"] == band].groupby("skill")["posting_count"].sum()
    curated = courses()
    have = set(mine)
    rows, score = [], m.score
    for r in m.missing.head(steps).itertuples():
        score += r.gain
        bridge = ""
        if not edges.empty and have:
            e = edges[((edges["skill_a"] == r.skill) & edges["skill_b"].isin(have))
                      | ((edges["skill_b"] == r.skill) & edges["skill_a"].isin(have))]
            e = e[(e["lift"] > 1) & (e["cooccurrence"] >= 10)]
            if not e.empty:
                b = e.nlargest(1, "lift").iloc[0]
                other = b["skill_b"] if b["skill_a"] == r.skill else b["skill_a"]
                bridge = f"goes with your {other} ({b['lift']:.1f}× more often than chance)"
        rows.append({
            "skill": r.skill,
            "gain": round(r.gain, 1),
            "score_after": round(min(score, 100.0), 1),
            "postings": int(demand.loc[r.skill, "posting_count"])
            if demand is not None and r.skill in demand.index else None,
            "postings_at_level": int(at_level.get(r.skill, 0))
            if at_level is not None else None,
            "pay_premium_pct": float(premium.loc[r.skill, "premium_pct"])
            if premium is not None and r.skill in premium.index else None,
            "bridge": bridge,
            "courses": course_links(r.skill, curated),
        })
    return pd.DataFrame(rows)
