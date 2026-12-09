"""
View 5: Career fit. How well does my resume fit a job, what should I learn
next, and how do I fix the resume itself?

Three parts, all offline: a match score with reasons, a skill-gap roadmap
with free courses, and a resume improver with an ATS check. The only part
that can go online is the optional Claude rewrite, and only when
ANTHROPIC_API_KEY is set and the user ticks the box. See career.py and
resume.py for the logic; this file only draws it.
"""

from __future__ import annotations

import hashlib

import pandas as pd
import streamlit as st

import career
import charts
import resume
from filters import Filters
from store import load

TITLE = "Career fit"
QUESTION = "How well does my resume fit a job, and what should I learn or fix next?"

ROLE_MODE = "A role from the data"
PASTE_MODE = "A job posting I paste"

# Made-up example for the "Try it with a sample resume" button: a fresher with
# strong and weak bullets mixed, so every part of the view has something to show.
SAMPLE_RESUME = """Asha Rao
asha.rao@example.com | +91 98765 43210 | Bengaluru | github.com/asharao

Summary
Final-year computer science student interested in data analytics and building dashboards that help teams make decisions.

Education
B.E. Computer Science and Engineering, 2023 - 2027
CGPA 8.4

Skills
Python, SQL, Pandas, NumPy, Excel, Power BI, Git, MySQL

Experience
Data Analyst Intern, RetailMart, Bengaluru (May 2026 - July 2026)
- Responsible for cleaning the store transactions data
- Worked on a Power BI dashboard for the regional team
- Built a Python script that merged 12 monthly Excel reports into one file and cut reporting time from 3 hours to 20 minutes
- Helped the team with SQL queries

Projects
Job Market Analytics Dashboard
- Analysed 88,000 job postings with Pandas and SQL to find the most demanded skills by city
- I made charts in Python showing salary by experience level
- Built a skill co-occurrence network of 139 skills and presented findings to a review panel

Movie Recommendation System
- Worked on a recommendation system using Python
- Developed a content-based recommender with NumPy and Pandas on 5,000 movies, reaching 82% precision on a held-out set

Achievements
- Participated in a college hackathon
- Won 2nd place out of 60 teams at a college data hackathon in 2026
"""
SAMPLE_POSTING = """Junior Data Analyst - Bengaluru
Requirements: strong SQL and Python, experience with Pandas, dashboards in Tableau or Power BI, good knowledge of Statistics, familiarity with Excel. Exposure to AWS, Spark and Machine Learning is a plus. 0-2 years of experience."""

EXPERIENCED_RESUME = """Vikram Shetty
vikram.shetty@example.com | +91 99887 76655 | Pune | linkedin.com/in/vikramshetty

Summary
Data engineer with 9 years of experience building batch and streaming pipelines for e-commerce and banking.

Experience
Senior Data Engineer, ShopKart, Pune (Apr 2021 - Present)
- Led a team of 4 engineers that moved 40 nightly batch jobs to Spark on AWS, cutting run time from 6 hours to 50 minutes
- Responsible for the Kafka streaming platform
- Built a data quality framework in Python used by 12 teams, catching 300+ bad loads a year before they reached reports

Data Engineer, FinServe Technologies, Bengaluru (Jun 2017 - Mar 2021)
- Worked on ETL pipelines in SQL and Hadoop
- Designed a Hive data warehouse serving 2 TB a day to 150 analysts
- Helped with migration to Azure

Education
B.Tech Information Technology, 2013 - 2017

Skills
Python, SQL, Spark, Hadoop, Hive, Kafka, AWS, Azure, Airflow, Git
"""
EXPERIENCED_POSTING = """Lead Data Engineer - Bengaluru
8+ years of experience. Strong Python, SQL and Spark; streaming with Kafka; cloud (AWS or Azure); orchestration with Airflow; Docker and Kubernetes; data modelling; Snowflake or Databricks a plus. Experience leading a team."""

GREEN, ORANGE = charts.SERIES[2], "#f59e0b"   # have / missing (amber), always with ✓ / + too


def hero() -> None:
    """The banner under the title (app.py draws it in place of QUESTION)."""
    import theme
    head = load("headline")
    n = f"{int(head.iloc[0]['total_postings']):,} real" if not head.empty else "real"
    theme.hero(f"See how your resume stacks up against {n} job postings",
               "Upload or paste your resume to get your best-fit roles, the skills to "
               "learn next and fixes for the resume itself. Your resume isn't saved "
               "anywhere.")


def _fill_sample() -> None:
    st.session_state["career_resume_text"] = SAMPLE_RESUME
    st.session_state["career_posting"] = SAMPLE_POSTING


def _fill_experienced() -> None:
    st.session_state["career_resume_text"] = EXPERIENCED_RESUME
    st.session_state["career_posting"] = EXPERIENCED_POSTING


def _resume_input() -> resume.ResumeText | None:
    st.subheader("Your resume")
    b1, b2, _ = st.columns([1, 1, 2])
    b1.button("✨ Try it with a sample resume", on_click=_fill_sample,
              key="career_sample", use_container_width=True,
              help="Fills in a made-up fresher's resume and a Data Analyst posting.")
    b2.button("✨ Try an experienced resume", on_click=_fill_experienced,
              key="career_sample_exp", use_container_width=True,
              help="Fills in a made-up resume with 9 years of experience and a Lead "
                   "Data Engineer posting.")
    up = st.file_uploader("Upload a resume (PDF, DOCX or TXT)",
                          type=["pdf", "docx", "txt"], key="career_file")
    pasted = st.text_area("…or paste its text", key="career_resume_text", height=160,
                          placeholder="Paste your resume here. It isn't saved anywhere.")
    if up is not None:
        r = resume.read_file(up.name, up.getvalue())
        for p in r.problems:
            st.warning(p, icon="⚠️")
        return r if r.text.strip() else None
    if pasted.strip():
        return resume.ResumeText(pasted, "pasted")
    return None


def _my_level(r: resume.ResumeText | None) -> str | None:
    """Fresher or experienced: read from the resume's dates, and changeable."""
    if r is None:
        return None
    years, how = resume.experience_years(r.text)
    guess = resume.band_of(years)
    key = "career_level_" + hashlib.md5(r.text.encode()).hexdigest()[:8]
    c1, c2 = st.columns([1, 2])
    band = c1.selectbox("Your experience level", resume.BANDS,
                        index=resume.BANDS.index(guess), key=key,
                        help="Used for the length and page checks and for demand "
                             "at your level. Change it if the guess is wrong.")
    c2.caption("Read from your resume: "
               + (f"about {years:.1f} years, from {how}." if years is not None
                  else "no work dates found, so it starts at Fresher.")
               + " Advice on length, pages and demand follows this level.")
    return band


def _my_skills(r: resume.ResumeText | None) -> list[str]:
    found = career.read_skills(r.text) if r else []
    # a new resume gets a fresh widget, so its skills replace the old ones
    key = "career_skills_" + hashlib.md5((r.text if r else "").encode()).hexdigest()[:8]
    picked = st.multiselect(
        "Skills found in your resume (add or remove any)", career.all_skills(),
        default=found, key=key)
    if r and not found:
        st.caption("No skills from the 139-skill dictionary were found: add yours above.")
    return picked


def _fit_list(mine: list[str]) -> pd.DataFrame:
    """Jobs that fit you: every role in the data, ranked by your match."""
    ranked = career.rank_roles(mine, load)
    st.subheader("Jobs that fit you")
    if ranked.empty:
        st.caption("None of the roles in the data ask for your skills yet: add more "
                   "skills above, or paste a posting below.")
        return ranked
    st.dataframe(ranked.rename(columns={
        "score": "match", "have": "core skills you have",
        "learn_next": "learn next", "postings": "postings"}).style.format(
        {"match": "{:.0f}%", "postings": "{:,}"}), hide_index=True)
    st.caption("Every job title with at least "
               f"{career.MIN_ROLE_POSTINGS} postings, scored against your skills; "
               "the best fits are listed first and preselected below. Pick a role to "
               "see its full match, roadmap and resume check.")
    return ranked


def _target(mine: list[str]) -> career.Profile | None:
    titles, source = career.role_options(load)
    ranked = _fit_list(mine) if titles and mine else pd.DataFrame()
    st.subheader("Target job")
    modes = [ROLE_MODE, PASTE_MODE] if titles else [PASTE_MODE]
    mode = st.radio("Compare against", modes, horizontal=True, key="career_mode")
    if not titles:
        st.caption(
            f"“Jobs that fit you” and role profiles need job titles with at least "
            f"{career.MIN_ROLE_POSTINGS} postings each; the data loaded here "
            f"({source or 'no postings'}) has too few, so paste a posting for now. "
            "They appear once role_skill_counts is loaded (see career-tools.md).")
    if mode == ROLE_MODE:
        best = list(ranked["role"]) if not ranked.empty else []
        options = best + [t for t in titles if t not in set(best)]
        scores = dict(zip(ranked["role"], ranked["score"])) if best else {}
        # keyed by your skills: a new resume reopens on its best-fitting role
        key = "career_role_" + hashlib.md5(",".join(mine).encode()).hexdigest()[:8]
        role = st.selectbox(
            "Role", options, key=key,
            format_func=lambda r: f"{r} · {scores[r]:.0f}% match" if r in scores else r)
        p = career.role_profile(role, load)
        if p:
            st.caption(f"Built from {p.postings:,} postings titled “{role}” ({p.source}).")
        return p
    text = st.text_area("Paste the job posting", key="career_posting", height=140)
    if not text.strip():
        return None
    p = career.posting_profile(text)
    if p.skills.empty:
        st.warning("No known skills found in that posting.", icon="⚠️")
        return None
    return p


def _table(df: pd.DataFrame, col: str, label: str, fmt: str, pasted: bool):
    """Matched or missing skills with their points. 'Asked in' (share of the
    role's postings) only means something for a role, so a pasted posting
    leaves it out."""
    cols, names, fmts = ["skill", col], {col: label}, {label: fmt}
    if not pasted:
        cols.insert(1, "share")
        names["share"] = "asked in"
        fmts["asked in"] = "{:.0%}"
    return df[cols].rename(columns=names).style.format(fmts)


def verdict(score: float) -> str:
    if score >= 75:
        return "Strong fit"
    if score >= 50:
        return "Good fit, with a few gaps"
    if score >= 25:
        return "Partial fit: worth building up first"
    return "Long way off for now"


def _chips(skills, have: bool, points=None) -> str:
    """Skill chips: green with ✓ for skills you have, orange with + for missing."""
    color, mark = (GREEN, "✓") if have else (ORANGE, "+")
    out = []
    for i, sk in enumerate(skills):
        pts = f" · {points[i]:.0f}" if points is not None else ""
        out.append(
            f'<span style="display:inline-block;margin:0 6px 8px 0;padding:4px 12px;'
            f'border:1.5px solid {color};border-radius:999px;color:{charts.TEXT_1};'
            f'background:{color}22;font-size:0.92rem">{mark} {sk}{pts}</span>')
    return "".join(out)


def _match_tab(m: career.Match, p: career.Profile) -> None:
    st.subheader("Match score")
    n_core = len(m.matched) + len(m.missing)
    left, right = st.columns([1, 3])
    left.metric("Match", f"{m.score:.0f}%")
    right.markdown(f"### {verdict(m.score)}")
    right.caption(f"Target: {p.name}. You have {len(m.matched)} of the {n_core} core skills"
                  + (f", from {p.postings:,} real postings." if p.postings
                     else " named in the posting."))
    st.progress(min(int(round(m.score)), 100))
    st.markdown("\n".join(f"- {r}" for r in m.reasons))

    st.subheader("Why")
    pasted = p.postings == 0      # one pasted posting: "asked in" would always be 100%
    st.markdown("**You have** (points each skill is worth)")
    st.markdown(_chips(m.matched["skill"], True, list(m.matched["weight_pct"]))
                if not m.matched.empty else "None of the core skills yet.",
                unsafe_allow_html=True)
    st.markdown("**Missing** (points each would add)")
    st.markdown(_chips(m.missing["skill"], False, list(m.missing["gain"]))
                if not m.missing.empty else "Nothing: you have every core skill.",
                unsafe_allow_html=True)
    with st.expander("Details as a table"):
        if not m.matched.empty:
            st.dataframe(_table(m.matched, "weight_pct", "points", "{:.1f}", pasted),
                         hide_index=True)
        if not m.missing.empty:
            st.dataframe(_table(m.missing, "gain", "points if added", "+{:.1f}", pasted),
                         hide_index=True)
    if m.extra:
        st.caption("Your other skills, not core for this target: " + ", ".join(m.extra)
                   + ". Skills are read from the resume's words, so a phrase like "
                   "“sales data” counts as Sales: remove any that aren't really yours "
                   "in the skills box above.")
    if pasted:
        st.caption(f"How it is scored: the posting names {n_core} known skills, each "
                   "worth an equal share of 100 points; the score is the points you cover.")
    else:
        st.caption("How it is scored: each core skill is worth points in proportion to "
                   "how often the role's postings ask for it (all adding up to 100); the "
                   "score is the points you cover.")


def _map_tab(m: career.Match, mine: list[str]) -> None:
    """Your skills and the job's skills on one map, joined by real co-occurrence."""
    st.subheader("How your skills connect to this job")
    edges = load("skill_edges")
    if edges.empty:
        st.caption("The skill map needs skill_edges (the D14-D15 skill graph export).")
        return
    target = pd.concat([
        m.matched[["skill", "weight_pct"]].rename(columns={"weight_pct": "points"}),
        m.missing[["skill", "gain"]].rename(columns={"gain": "points"})])
    html, stats = charts.career_network(mine, target, edges)
    dot = ('<span style="display:inline-block;width:12px;height:12px;border-radius:50%;'
           'background:{c};{b}margin:0 6px 0 14px;vertical-align:middle"></span>')
    st.markdown(
        '<div style="background:#121a2e;border:1px solid rgba(148,163,184,.16);'
        'border-radius:14px;padding:14px 18px;margin:6px 0 10px;line-height:1.7">'
        "<b>How to read this map</b><br>"
        + dot.format(c=charts.HAVE, b="border:2px solid #fff;") + "job skill you have"
        + dot.format(c=charts.NEED, b="") + "job skill you're missing"
        + dot.format(c=charts.EXTRA, b="") + "your other skills<br>"
        "Bigger circle = worth more points in your match. A line means employers ask "
        "for the two skills together much more often than chance. "
        '<span style="color:#22d3ee"><b>Cyan lines</b></span> run from a skill you '
        "have to one you don't: the shortest bridges to learn next.</div>",
        unsafe_allow_html=True)
    import views.graph as graph_view
    graph_view._embed(html, height=540)
    if stats["bridges"]:
        st.markdown("**Your bridges into the missing skills**")
        st.markdown("\n".join(
            f"- **{gap}**: often asked together with your **{known}** "
            f"({lift:.1f}× more than chance)"
            for gap, (known, lift) in stats["bridges"].items()))
    lonely = [s for s in stats["need"] if s not in stats["bridges"]]
    if lonely:
        st.caption("No strong link from your current skills to: " + ", ".join(lonely)
                   + ". These are new ground: start them from a beginner course.")


def steps_chart(score: float, plan: pd.DataFrame):
    """The score after each roadmap step: one line that climbs, labelled with the gain."""
    import plotly.graph_objects as go
    x = ["Now"] + [f"+ {s}" for s in plan["skill"]]
    y = [score] + list(plan["score_after"])
    labels = [f"{score:.0f}%"] + [f"{a:.0f}%" for a in plan["score_after"]]
    hover = ["Your match today"] + [f"Add {s}: +{g:.0f} points" for s, g in
                                    zip(plan["skill"], plan["gain"])]
    fig = go.Figure(go.Scatter(
        x=x, y=y, mode="lines+markers+text", line=dict(shape="hv", width=2,
                                                       color=charts.SERIES[0]),
        marker=dict(size=10, color=charts.SERIES[0], line=dict(width=2, color=charts.BG)),
        text=labels, textposition="top center", textfont=dict(color=charts.TEXT_1),
        customdata=hover, hovertemplate="<b>%{customdata}</b><br>Match: %{y:.0f}%<extra></extra>"))
    fig = charts._style(fig, height=320, y_title="match %")
    fig.update_yaxes(range=[0, 110], ticksuffix="%")
    return fig


def _roadmap_tab(m: career.Match, mine: list[str], plan: pd.DataFrame,
                 band: str | None = None) -> None:
    st.subheader("Skill gap roadmap")
    if plan.empty:
        st.success("No gaps: every core skill for this target is on your resume.")
        return
    st.plotly_chart(steps_chart(m.score, plan), key="career_steps",
                    config={"displayModeBar": False})
    st.caption(f"Your match climbing from {m.score:.0f}% as you add each skill, in the "
               "order that raises it most.")
    for i, row in enumerate(plan.itertuples(), 1):
        why = [f"+{row.gain:.0f} points, to {row.score_after:.0f}%"]
        if pd.notna(row.postings) and row.postings:
            why.append(f"asked in {int(row.postings):,} postings overall")
        lvl = getattr(row, "postings_at_level", None)
        if lvl is not None and pd.notna(lvl) and band:
            why.append(f"{int(lvl):,} at your level ({band.split(' (')[1].rstrip(')')})")
        if pd.notna(row.pay_premium_pct):
            why.append(f"pay premium {row.pay_premium_pct:+.0f}%")
        if row.bridge:
            why.append(row.bridge)
        st.markdown(f"**{i}. {row.skill}**: " + "; ".join(why))
        st.markdown("  ".join(f"[{c['provider']}: {c['title']}]({c['url']})"
                              for c in row.courses))
    st.caption("Kaggle Learn and Microsoft Learn links are checked free courses; "
               "YouTube and freeCodeCamp links are searches. Pay premium: how much more "
               "postings asking for the skill pay than the median (Skills view).")


FIX_ORDER = ["Text can be read", "Keywords from the target", "Contact details",
             "Standard section headings", "Pages", "No tables", "Length", "No pictures",
             "Plain characters"]


def _resume_tab(r: resume.ResumeText | None, a: resume.AtsCheck | None,
                weak: list[resume.Bullet], n_bullets: int) -> None:
    st.subheader("ATS check")
    if r is None or a is None:
        st.info("Upload or paste your resume above to check it.", icon="📄")
        return
    c1, c2 = st.columns([1, 3])
    c1.metric("ATS score", f"{a.score}/100")
    failed = sorted([(n, d) for n, ok, d in a.checks if not ok],
                    key=lambda x: FIX_ORDER.index(x[0]) if x[0] in FIX_ORDER else 99)
    with c2:
        if failed:
            st.markdown("**Fix these first**")
            st.markdown("\n".join(f"{i}. **{n}**: {d}" for i, (n, d) in
                                   enumerate(failed[:3], 1)))
        else:
            st.markdown("**Every check passes.** An ATS should read this resume cleanly.")
    with st.expander(f"All {len(a.checks)} checks"):
        st.dataframe(pd.DataFrame(
            [("✅" if ok else "❌", name, detail) for name, ok, detail in a.checks],
            columns=["", "check", "detail"]), hide_index=True)
    if a.keywords_missing:
        st.caption("Keywords the target asks for that your resume doesn't have: "
                   + ", ".join(a.keywords_missing)
                   + ". Add a keyword only where it is true, in a bullet that shows it.")

    st.subheader("Bullet points")
    if not n_bullets:
        st.caption("No bullet points found. Start each line of Experience or Projects "
                   "with • or - so the improver (and an ATS) can see them.")
        return
    st.caption(f"{len(weak)} of {n_bullets} bullets could be stronger.")
    for x in weak:
        with st.expander(x.text[:90]):
            st.markdown("\n".join(f"- {i}" for i in x.issues))
            st.markdown(f"**Try:** {x.suggestion}")

    if weak:
        if resume.llm_available():
            ok = st.checkbox("Send these weak bullets to Claude for a rewrite "
                             "(leaves this computer)", key="career_llm_ok")
            if ok and st.button("Rewrite with Claude", key="career_llm_go"):
                with st.spinner("Rewriting…"):
                    try:
                        out = resume.llm_rewrite([x.text for x in weak],
                                                 a.keywords_missing[:8])
                    except Exception as e:  # network, key, quota
                        out, err = [], str(e)
                    else:
                        err = "" if out else "the reply didn't match the bullets"
                if out:
                    st.dataframe(pd.DataFrame({"before": [x.text for x in weak],
                                               "after": out}), hide_index=True)
                    st.caption("Fill in every [placeholder] with your real number, "
                               "or delete it.")
                else:
                    st.warning(f"Rewrite failed: {err}. The rule-based suggestions "
                               "above still apply.", icon="⚠️")
        else:
            st.caption("Optional: set ANTHROPIC_API_KEY and pip install anthropic to "
                       "get natural-language rewrites as well.")


def report_html(p: career.Profile, m: career.Match, plan: pd.DataFrame,
                a: resume.AtsCheck | None, weak: list[resume.Bullet]) -> str:
    """A one-page, printable career report (open it and print to PDF)."""
    from html import escape as e

    def links(courses):
        return " · ".join('<a href="%s">%s</a>' % (e(c["url"]), e(c["provider"]))
                          for c in courses)

    rows = "".join(
        "<tr><td>%d. %s</td><td>+%.0f</td><td>%.0f%%</td><td>%s</td></tr>"
        % (i, e(r.skill), r.gain, r.score_after, links(r.courses))
        for i, r in enumerate(plan.itertuples(), 1)) if not plan.empty else ""
    roadmap = ("<table><tr><th>Learn</th><th>Points</th><th>Match after</th>"
               "<th>Free courses</th></tr>" + rows + "</table>") if rows else "<p>No gaps.</p>"
    fixes = "".join("<li><b>%s</b>: %s</li>" % (e(n), e(d))
                    for n, ok, d in (a.checks if a else []) if not ok)
    bullets = "".join("<li><s>%s</s><br>&rarr; %s</li>" % (e(b.text), e(b.suggestion))
                      for b in weak)
    resume_part = ("<p>ATS score: <b>%d/100</b></p>" % a.score) if a else ""
    if fixes:
        resume_part += "<p>To fix:</p><ul>" + fixes + "</ul>"
    if bullets:
        resume_part += "<p>Bullets to strengthen:</p><ul>" + bullets + "</ul>"
    have = ", ".join(e(x) for x in m.matched["skill"]) or "none yet"
    miss = ", ".join(e(x) for x in m.missing["skill"]) or "none"
    style = ("body{font-family:-apple-system,Segoe UI,Roboto,sans-serif;max-width:760px;"
             "margin:32px auto;color:#1d2127;line-height:1.5;padding:0 16px}"
             "h1{margin-bottom:0}.score{font-size:56px;font-weight:700;color:#257de0;"
             "margin:8px 0 0}table{border-collapse:collapse;width:100%}"
             "td,th{border-bottom:1px solid #e3e6ea;padding:6px 8px;text-align:left}"
             ".muted{color:#5f6670}")
    return "".join([
        '<!DOCTYPE html><html><head><meta charset="utf-8">',
        "<title>Career report: %s</title><style>%s</style></head><body>" % (e(p.name), style),
        "<h1>Career report</h1><p class=\"muted\">Target: %s &middot; Job Market &amp; "
        "Skill Demand Analytics</p>" % e(p.name),
        '<p class="score">%.0f%% match</p>' % m.score,
        "<p><b>%s.</b> %s</p>" % (verdict(m.score), " ".join(e(x) for x in m.reasons)),
        "<p><b>You have:</b> %s<br><b>Missing:</b> %s</p>" % (have, miss),
        "<h2>Skill gap roadmap</h2>", roadmap,
        "<h2>Resume</h2>", resume_part,
        '<p class="muted">Made with the Career fit view. Suggestions are rule-based: '
        "add a skill or a number only where it is true.</p></body></html>",
    ])


def render(f: Filters) -> None:   # the sidebar filters don't apply here
    r = _resume_input()
    band = _my_level(r)
    mine = _my_skills(r)
    st.session_state["career_mine"] = mine      # the Skill graph highlights these
    p = _target(mine)

    def resume_checks(target: list[str]):
        if r is None:
            return None, [], 0
        a = resume.ats_check(r, target, mine, band)
        items = resume.bullets(r.text)
        weak = [x for x in (resume.review_bullet(b, a.keywords_missing) for b in items)
                if x.issues]
        return a, weak, len(items)

    if p is None or not mine:
        if r is None:
            st.info("Upload or paste a resume above, or press a “Try it” button to see "
                    "an example.", icon="📄")
            return
        # A resume but no target yet: still check the resume itself.
        st.info("Add a target job above (pick a role or paste a posting) to see your "
                "match, skill map and roadmap. Your resume check is below.", icon="🎯")
        a, weak, n_bullets = resume_checks([])
        _resume_tab(r, a, weak, n_bullets)
        return

    m = career.match(mine, p)
    plan = career.roadmap(m, mine, load, band=band)
    a, weak, n_bullets = resume_checks(list(career.core_skills(p)["skill"]))

    t1, t2, t3, t4 = st.tabs(["Match", "Skill map", "Roadmap", "Resume"])
    with t1:
        _match_tab(m, p)
    with t2:
        _map_tab(m, mine)
    with t3:
        _roadmap_tab(m, mine, plan, band)
    with t4:
        _resume_tab(r, a, weak, n_bullets)

    st.download_button(
        "⬇️ Download my report", report_html(p, m, plan, a, weak),
        file_name="career-report.html", mime="text/html", key="career_report",
        help="A one-page report: open it in a browser and print to PDF to save it.")
