"""
D4 deliverable — "parsing rules tested on sample rows".

Plain asserts, no pytest needed, so it runs on the lab machines as-is:

    python3 src/test_parse_rules.py

Every case here is a real string shape from the Indian job-market datasets.
If you change a rule in parse_rules.py, run this before you push. When a
reviewer asks "how do you know the parsing is right", this file is the answer.
"""

from parse_rules import parse_salary, parse_experience, experience_band

PASS, FAIL = 0, 0


def check(label, got, want):
    global PASS, FAIL
    if got == want:
        PASS += 1
        print(f"  ok    {label}")
    else:
        FAIL += 1
        print(f"  FAIL  {label}\n          got  {got}\n          want {want}")


# ---------------------------------------------------------------------------
# Salary: ranges in Indian digit grouping
# ---------------------------------------------------------------------------
print("Salary - plain ranges")
s = parse_salary("2,00,000 - 4,00,000 PA.")
check("2L-4L range min", s.salary_min, 200000.0)
check("2L-4L range max", s.salary_max, 400000.0)
check("2L-4L midpoint", s.salary_mid, 300000.0)
check("2L-4L flag", s.salary_flag, "parsed")

s = parse_salary("₹ 8,00,000 - 12,00,000 per annum")
check("rupee symbol stripped", (s.salary_min, s.salary_max), (800000.0, 1200000.0))

# ---------------------------------------------------------------------------
# Salary: lakh and crore words
# ---------------------------------------------------------------------------
print("\nSalary - scale words")
check("12 LPA single figure", parse_salary("12 LPA").salary_mid, 1200000.0)
check("10-15 LPA", (parse_salary("10 - 15 LPA").salary_min, parse_salary("10 - 15 LPA").salary_max), (1000000.0, 1500000.0))
check("3.5-6 Lakhs", parse_salary("Rs 3.5 - 6 Lakhs P.A.").salary_mid, 475000.0)
check("crore", parse_salary("1.2 crore").salary_mid, 12000000.0)
check("bare small numbers read as lakhs", parse_salary("5 - 8 P.A.").salary_min, 500000.0)

# ---------------------------------------------------------------------------
# Salary: mixed units within one range.
# Regression tests from the real indian-job-market-2025 dataset, checked
# against its own minimumSalary / maximumSalary columns.
# ---------------------------------------------------------------------------
print("\nSalary - mixed units in a range")
s = parse_salary("70,000-2 Lacs PA")
check("70k to 2 lakh, not 70k lakh", (s.salary_min, s.salary_max), (70000.0, 200000.0))
s = parse_salary("50,000-1.75 Lacs PA")
check("50k to 1.75 lakh", (s.salary_min, s.salary_max), (50000.0, 175000.0))
s = parse_salary("60 Lacs-1 Cr PA")
check("lakh and crore in one range", (s.salary_min, s.salary_max), (6000000.0, 10000000.0))
s = parse_salary("75 Lacs-1.5 Cr PA")
check("75 lakh to 1.5 crore", (s.salary_min, s.salary_max), (7500000.0, 15000000.0))
check("implausible annual pay rejected", parse_salary("1,000-2,000 PA").salary_flag, "out_of_range")

# ---------------------------------------------------------------------------
# Salary: period conversion
# ---------------------------------------------------------------------------
print("\nSalary - period conversion")
check("monthly x12", parse_salary("50,000 /month").salary_mid, 600000.0)
check("per month words", parse_salary("40000 per month").salary_mid, 480000.0)
check("monthly range", (parse_salary("30,000 - 45,000 per month").salary_min,
                        parse_salary("30,000 - 45,000 per month").salary_max),
      (360000.0, 540000.0))

# ---------------------------------------------------------------------------
# Salary: the not-disclosed family must be NULL, never zero
# ---------------------------------------------------------------------------
print("\nSalary - not disclosed")
for text in [
    "Not Disclosed by Recruiter",
    "Not disclosed",
    "As per industry standards",
    "Negotiable",
    "Best in industry",
    "",
    None,
]:
    p = parse_salary(text)
    check(f"null for {text!r}", (p.salary_mid, p.salary_flag), (None, "not_disclosed"))

# ---------------------------------------------------------------------------
# Salary: garbage is flagged, not silently kept
# ---------------------------------------------------------------------------
print("\nSalary - guard rails")
check("too small is out_of_range", parse_salary("500 per year").salary_flag, "out_of_range")
check("no digits is unparseable", parse_salary("competitive package").salary_flag, "unparseable")
check("min never above max", parse_salary("15 - 10 LPA").salary_min, 1000000.0)

# ---------------------------------------------------------------------------
# Experience
# ---------------------------------------------------------------------------
print("\nExperience")
e = parse_experience("5 - 10 yrs")
check("5-10 yrs", (e.exp_min, e.exp_max, e.exp_mid), (5.0, 10.0, 7.5))
check("fresher is zero not null", parse_experience("Fresher").exp_mid, 0.0)
check("entry level is zero", parse_experience("Entry level").exp_flag, "fresher")
e = parse_experience("2+ years")
check("open ended has no max", (e.exp_min, e.exp_max, e.exp_flag), (2.0, None, "open_ended"))
check("months to years", parse_experience("6 months").exp_mid, 0.5)
check("single figure", parse_experience("3 yrs").exp_mid, 3.0)
check("not specified", parse_experience("Not specified").exp_flag, "not_disclosed")
check("absurd years dropped", parse_experience("500 yrs").exp_flag, "unparseable")

# ---------------------------------------------------------------------------
# Bands: boundaries must land in exactly one bucket
# ---------------------------------------------------------------------------
print("\nExperience bands")
check("0.5 -> fresher band", experience_band(0.5), "0-1 (Fresher)")
check("1.0 -> junior band", experience_band(1.0), "1-3 (Junior)")
check("3.0 -> mid band", experience_band(3.0), "3-6 (Mid)")
check("7.5 -> senior band", experience_band(7.5), "6-10 (Senior)")
check("12 -> lead band", experience_band(12.0), "10+ (Lead/Principal)")
check("null -> Unknown", experience_band(None), "Unknown")

print(f"\n{PASS} passed, {FAIL} failed")
raise SystemExit(1 if FAIL else 0)
