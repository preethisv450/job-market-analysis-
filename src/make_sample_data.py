"""
Helper — generate a realistic sample CSV shaped like the Naukri / Indian job
market datasets, so the pipeline can be tested before the real file is in
HDFS (and so the demo has a fallback if the cluster misbehaves).

    python3 src/make_sample_data.py --rows 5000

Writes data/raw/jobs.csv unless --out is given. The messiness is deliberate:
undisclosed salaries, monthly pay, lakh notation, spelling variants of the
same skill, duplicate re-posts and blank cells, in roughly the proportions the
real datasets show.
"""

from __future__ import annotations

import argparse
import csv
import random

from config import RAW_DIR

TITLES = [
    ("Data Analyst", ["Python", "SQL", "Excel", "Power BI", "Tableau"], 4, 9),
    ("Data Scientist", ["Python", "Machine Learning", "SQL", "Pandas", "scikit-learn"], 8, 22),
    ("Data Engineer", ["Spark", "Hadoop", "Hive", "SQL", "Python", "Kafka"], 9, 24),
    ("Big Data Engineer", ["Hadoop", "Spark", "Hive", "Scala", "HDFS"], 10, 26),
    ("Software Engineer", ["Java", "Spring Boot", "SQL", "Git", "REST API"], 5, 18),
    ("Full Stack Developer", ["JavaScript", "React", "Node.js", "MongoDB", "HTML", "CSS"], 5, 16),
    ("Frontend Developer", ["JavaScript", "React", "HTML", "CSS", "TypeScript"], 4, 14),
    ("Backend Developer", ["Java", "Python", "SQL", "REST API", "Docker"], 5, 17),
    ("ML Engineer", ["Python", "Machine Learning", "TensorFlow", "Deep Learning", "AWS"], 10, 28),
    ("DevOps Engineer", ["Docker", "Kubernetes", "AWS", "Jenkins", "Linux", "CI/CD"], 8, 24),
    ("Business Analyst", ["SQL", "Excel", "Power BI", "Communication", "Agile"], 4, 12),
    ("QA Engineer", ["Selenium", "Manual Testing", "Automation Testing", "JIRA"], 3, 10),
    ("Android Developer", ["Android", "Kotlin", "Java", "REST API"], 4, 14),
    ("Cloud Architect", ["AWS", "Azure", "Kubernetes", "Terraform", "System Design"], 18, 40),
    ("Database Administrator", ["SQL", "Oracle", "PostgreSQL", "Linux"], 5, 15),
]

# Spelling variants injected on purpose so D5 canonicalisation has work to do.
VARIANTS = {
    "JavaScript": ["Javascript", "Java Script", "JS", "javascript"],
    "Machine Learning": ["ML", "Machine learning", "machine-learning"],
    "Node.js": ["NodeJS", "Node JS", "node.js"],
    "React": ["ReactJS", "React.js", "react js"],
    "Kubernetes": ["K8s", "kubernetes"],
    "scikit-learn": ["Scikit learn", "sklearn", "Scikit-Learn"],
    "PostgreSQL": ["Postgres", "postgresql"],
    "Power BI": ["PowerBI", "power bi"],
    "Spark": ["Apache Spark", "PySpark", "spark"],
    "Hive": ["Apache Hive", "HiveQL"],
}

CITIES = [
    ("Bengaluru", 1.00, 0.22), ("Hyderabad", 0.92, 0.14), ("Pune", 0.88, 0.12),
    ("Mumbai", 0.95, 0.11), ("Chennai", 0.85, 0.10), ("Delhi NCR", 0.90, 0.09),
    ("Gurgaon", 0.93, 0.07), ("Noida", 0.86, 0.06), ("Kolkata", 0.78, 0.04),
    ("Ahmedabad", 0.75, 0.03), ("Kochi", 0.72, 0.02),
]

COMPANIES = [
    "Infosys", "TCS", "Wipro", "HCL Technologies", "Tech Mahindra", "Accenture",
    "Cognizant", "Capgemini", "LTIMindtree", "Mphasis", "Zoho", "Freshworks",
    "Flipkart", "Swiggy", "Zomato", "Razorpay", "Paytm", "PhonePe", "CRED",
    "Amazon", "Microsoft", "Google", "Oracle", "SAP Labs", "Confidential",
]

INDUSTRIES = ["IT Services & Consulting", "Internet/E-commerce", "BFSI", "Analytics / KPO",
              "Telecom", "Healthcare", "Education", "Manufacturing"]

FUNCTIONAL = ["IT Software - Application Programming", "Analytics & Business Intelligence",
              "IT Software - QA & Testing", "IT Software - DBA / Datawarehousing",
              "Site Engineering / Project Management"]


def salary_text(lo_lpa: float, hi_lpa: float, rng: random.Random) -> str:
    """Write a salary the way a real posting would, in one of several formats."""
    style = rng.random()
    if style < 0.38:
        return rng.choice([
            "Not Disclosed by Recruiter", "Not Disclosed", "As per industry standards",
            "Negotiable", "Best in Industry",
        ])
    lo = round(lo_lpa * rng.uniform(0.85, 1.05), 1)
    hi = round(max(lo + 0.5, hi_lpa * rng.uniform(0.95, 1.15)), 1)
    if style < 0.60:
        return f"{int(lo * 100000):,} - {int(hi * 100000):,} PA."
    if style < 0.74:
        return f"{lo} - {hi} LPA"
    if style < 0.82:
        return f"Rs {lo} - {hi} Lakhs P.A."
    if style < 0.88:
        return f"₹ {int(lo * 100000):,} - {int(hi * 100000):,} per annum"
    if style < 0.94:
        monthly_lo, monthly_hi = int(lo * 100000 / 12), int(hi * 100000 / 12)
        return f"{monthly_lo:,} - {monthly_hi:,} per month"
    return f"{round((lo + hi) / 2, 1)} LPA"


def experience_text(rng: random.Random) -> tuple[str, float]:
    """Return the raw text and the true midpoint, for sanity-checking parsing."""
    style = rng.random()
    if style < 0.08:
        return rng.choice(["Fresher", "0 - 1 yrs", "Entry level"]), 0.5
    if style < 0.14:
        return rng.choice(["Not specified", "Not Disclosed"]), 3.0
    lo = rng.choice([0, 1, 1, 2, 2, 3, 3, 4, 5, 5, 6, 7, 8, 10, 12])
    span = rng.choice([1, 2, 2, 3, 3, 5])
    hi = lo + span
    if style < 0.80:
        return f"{lo} - {hi} yrs", (lo + hi) / 2
    if style < 0.90:
        return f"{lo}+ years", float(lo)
    return f"{hi} yrs", float(hi)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=5000)
    ap.add_argument("--out", default=None)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    rng = random.Random(args.seed)
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    out_path = args.out or (RAW_DIR / "jobs.csv")

    city_names = [c[0] for c in CITIES]
    city_weights = [c[2] for c in CITIES]
    city_factor = {c[0]: c[1] for c in CITIES}

    header = [
        "Uniq Id", "Crawl Timestamp", "Job Title", "Job Salary",
        "Job Experience Required", "Key Skills", "Role Category", "Location",
        "Functional Area", "Industry", "Company Name", "Role",
    ]

    rows = []
    for i in range(args.rows):
        title, base_skills, lo_lpa, hi_lpa = rng.choice(TITLES)
        city = rng.choices(city_names, weights=city_weights, k=1)[0]
        factor = city_factor[city]

        exp_raw, exp_mid = experience_text(rng)
        # Pay scales with experience and city, which gives the model a real signal.
        exp_factor = 1.0 + 0.11 * exp_mid
        lo = lo_lpa * factor * exp_factor / 1.6
        hi = hi_lpa * factor * exp_factor / 1.6

        # Build the skills cell, injecting spelling variants and a few extras.
        chosen = rng.sample(base_skills, k=rng.randint(max(2, len(base_skills) - 3), len(base_skills)))
        if rng.random() < 0.35:
            chosen.append(rng.choice(["Communication", "Teamwork", "Agile", "Git", "Problem Solving"]))
        written = []
        for s in chosen:
            if s in VARIANTS and rng.random() < 0.45:
                written.append(rng.choice(VARIANTS[s]))
            else:
                written.append(s)
        skills_cell = "| ".join(written)
        if rng.random() < 0.02:
            skills_cell = ""

        month = rng.randint(1, 12)
        day = rng.randint(1, 28)
        rows.append([
            f"job_{i:07d}",
            f"2026-{month:02d}-{day:02d} {rng.randint(0,23):02d}:{rng.randint(0,59):02d}:00",
            title if rng.random() > 0.15 else title.upper(),
            salary_text(lo, hi, rng),
            exp_raw,
            skills_cell,
            rng.choice(["Programming & Design", "Analytics & BI", "QA/Testing", "DBA/Datawarehousing"]),
            city if rng.random() > 0.08 else f"{city}, {rng.choice(city_names)}",
            rng.choice(FUNCTIONAL),
            rng.choice(INDUSTRIES),
            rng.choice(COMPANIES),
            title,
        ])

    # Inject duplicate re-posts: about 3% of the file, as the real data has.
    for _ in range(int(args.rows * 0.03)):
        src = rng.choice(rows)
        clone = list(src)
        clone[0] = f"job_dup_{rng.randint(100000, 999999)}"
        rows.append(clone)

    # And a handful of byte-identical rows.
    for _ in range(int(args.rows * 0.005)):
        rows.append(list(rng.choice(rows)))

    rng.shuffle(rows)

    with open(out_path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(header)
        writer.writerows(rows)

    print(f"Wrote {out_path} with {len(rows):,} rows ({len(header)} columns)")
    print("This is synthetic test data. Replace it with the real dataset before the demo.")


if __name__ == "__main__":
    main()
