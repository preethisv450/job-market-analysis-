"""
Dummy data for the D4 chart previews.

Each function returns a small DataFrame with exactly the column names of the
MongoDB collection that chart will read from D6 onwards, so the chart code is
tested against the real shape before the real data is wired in. Names are
obviously fake ("Skill A", "City B") so a screenshot can never be mistaken
for a finding. Seeded, so the previews look the same on every run.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

RNG_SEED = 4
LETTERS = [chr(c) for c in range(ord("A"), ord("Z") + 1)]


def _rng() -> np.random.Generator:
    return np.random.default_rng(RNG_SEED)


def top_skills(n: int = 25) -> pd.DataFrame:
    """Shape of `top_skills`: skill, posting_count, pct_of_postings, avg_salary, salary_sample_size."""
    rng = _rng()
    counts = np.sort(rng.integers(300, 15000, n))[::-1]
    return pd.DataFrame({
        "skill": [f"Skill {LETTERS[i % 26]}{'' if i < 26 else i // 26}" for i in range(n)],
        "posting_count": counts,
        "pct_of_postings": np.round(100 * counts / 88000, 2),
        "avg_salary": rng.normal(700000, 250000, n).clip(250000).round(-3),
        "salary_sample_size": (counts * rng.uniform(0.2, 0.5, n)).astype(int),
    })


def cities(n: int = 12) -> pd.DataFrame:
    """Shape of `city_demand` joined with `location_salary.reliable`."""
    rng = _rng()
    counts = np.sort(rng.integers(200, 16000, n))[::-1]
    sample = (counts * rng.uniform(0.2, 0.4, n)).astype(int)
    sample[-3:] = [180, 120, 60]          # three small-sample cities, drawn grey
    return pd.DataFrame({
        "city": [f"City {LETTERS[i]}" for i in range(n)],
        "posting_count": counts,
        "pct_of_postings": np.round(100 * counts / 88000, 2),
        "median_salary": rng.normal(450000, 80000, n).round(-3),
        "salary_sample_size": sample,
        "reliable": sample >= 200,
    })


def exp_bands() -> pd.DataFrame:
    """Shape of `exp_vs_salary`."""
    median = np.array([2.2, 3.0, 4.2, 9.5, 16.0]) * 1e5
    return pd.DataFrame({
        "exp_band": ["0-1 (Fresher)", "1-3 (Junior)", "3-6 (Mid)",
                     "6-10 (Senior)", "10+ (Lead/Principal)"],
        "median_salary": median,
        "p25_salary": median * 0.7,
        "p75_salary": median * np.array([1.3, 1.3, 1.4, 1.6, 1.5]),
    })


def predictions(n: int = 300) -> pd.DataFrame:
    """Shape of `salary_predictions` (the columns the actual-vs-predicted chart uses)."""
    rng = _rng()
    actual = np.exp(rng.normal(np.log(5e5), 0.6, n))
    predicted = actual * np.exp(rng.normal(0, 0.35, n))
    return pd.DataFrame({"advertised_salary": actual.round(-3),
                         "predicted_salary": predicted.round(-3)})


def graph(n_per_cluster: int = 8) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Shapes of `skill_nodes` and `skill_edges`: three clusters, denser inside each."""
    rng = _rng()
    names = ["Cluster 1", "Cluster 2", "Cluster 3"]
    nodes = []
    for cid, cname in enumerate(names):
        for j in range(n_per_cluster):
            nodes.append({"skill": f"Skill {LETTERS[cid * n_per_cluster + j]}",
                          "cluster_id": cid, "cluster_name": cname,
                          "pagerank": float(rng.uniform(0.005, 0.04)),
                          "postings": int(rng.integers(200, 9000))})
    nodes = pd.DataFrame(nodes)

    edges = []
    skills = nodes.to_dict("records")
    for i, a in enumerate(skills):
        for b in skills[i + 1:]:
            same = a["cluster_id"] == b["cluster_id"]
            if rng.random() < (0.55 if same else 0.04):
                edges.append({"skill_a": a["skill"], "skill_b": b["skill"],
                              "cooccurrence": int(rng.integers(10, 600)),
                              "lift": float(rng.uniform(1.5, 4.0) if same
                                            else rng.uniform(0.8, 1.6))})
    return nodes, pd.DataFrame(edges)


def samples() -> dict[str, pd.DataFrame]:
    """
    Every dummy frame under the name of the real collection it imitates.

    D5 loads these into the MongoDB database `jobmarket_sample` with
    load_samples.py, so the previews read from MongoDB the same way the real
    charts will from D6, without touching the real `jobmarket` data.
    """
    nodes, edges = graph()
    return {
        "top_skills": top_skills(),
        "city_demand": cities(),
        "exp_vs_salary": exp_bands(),
        "salary_predictions": predictions(),
        "skill_nodes": nodes,
        "skill_edges": edges,
    }
