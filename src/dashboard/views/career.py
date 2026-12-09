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


def _resume_input() -> resume.ResumeText | None:
    st.subheader("Your resume")
    up = st.file_uploader("Upload a resume (PDF, DOCX or TXT)",
                          type=["pdf", "docx", "txt"], key="career_file")
    pasted = st.text_area("…or paste its text", key="career_resume_text", height=160,
                          placeholder="Paste your resume here. Nothing leaves this computer.")
    if up is not None:
        r = resume.read_file(up.name, up.getvalue())
        for p in r.problems:
            st.warning(p, icon="⚠️")
        return r if r.text.strip() else None
    if pasted.strip():
        return resume.ResumeText(pasted, "pasted")
    return None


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


def _match_tab(m: career.Match, p: career.Profile) -> None:
    st.subheader("Match score")
    c1, c2, c3 = st.columns(3)
    c1.metric("Match", f"{m.score:.0f}%")
    c2.metric("Core skills you have", f"{len(m.matched)} of {len(m.matched) + len(m.missing)}")
    c3.metric("Postings behind it", f"{p.postings:,}" if p.postings else "1 (pasted)")
    st.progress(min(int(round(m.score)), 100))
    st.markdown("\n".join(f"- {r}" for r in m.reasons))

    st.subheader("Why")
    pasted = p.postings == 0      # one pasted posting: "asked in" would always be 100%
    left, right = st.columns(2)
    with left:
        st.markdown("**Matched**")
        if m.matched.empty:
            st.caption("None yet.")
        else:
            st.dataframe(_table(m.matched, "weight_pct", "points", "{:.1f}", pasted),
                         hide_index=True)
    with right:
        st.markdown("**Missing**")
        if m.missing.empty:
            st.caption("Nothing: you have every core skill.")
        else:
            st.dataframe(_table(m.missing, "gain", "points if added", "+{:.1f}", pasted),
                         hide_index=True)
    if m.extra:
        st.caption("Your other skills, not core for this target: " + ", ".join(m.extra)
                   + ". Skills are read from the resume's words, so a phrase like "
                   "“sales data” counts as Sales: remove any that aren't really yours "
                   "in the skills box above.")
    if pasted:
        st.caption(f"How it is scored: the posting names {len(m.matched) + len(m.missing)} "
                   "known skills, each worth an equal share of 100 points; the score is "
                   "the points you cover.")
    else:
        st.caption("How it is scored: each core skill is worth points in proportion to "
                   "how often the role's postings ask for it (all adding up to 100); the "
                   "score is the points you cover.")


def _roadmap_tab(m: career.Match, mine: list[str]) -> None:
    st.subheader("Skill gap roadmap")
    plan = career.roadmap(m, mine, load)
    if plan.empty:
        st.success("No gaps: every core skill for this target is on your resume.")
        return
    st.plotly_chart(
        charts.hbar(plan, "skill", "gain", top=len(plan), value_title="points added",
                    hover={"score_after": "score after"}),
        key="career_gain", config={"displayModeBar": False})
    st.caption("Learn them in this order: each bar is how many points that skill adds "
               f"to your {m.score:.0f}% match.")
    for i, row in enumerate(plan.itertuples(), 1):
        why = [f"+{row.gain:.0f} points, to {row.score_after:.0f}%"]
        if pd.notna(row.postings) and row.postings:
            why.append(f"asked in {int(row.postings):,} postings overall")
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


def _resume_tab(r: resume.ResumeText | None, p: career.Profile,
                m: career.Match, mine: list[str]) -> None:
    st.subheader("ATS check")
    if r is None:
        st.info("Upload or paste your resume above to check it.", icon="📄")
        return
    target = list(career.core_skills(p)["skill"])
    a = resume.ats_check(r, target, mine)
    c1, c2 = st.columns(2)
    c1.metric("ATS score", f"{a.score}/100")
    c2.metric("Target keywords", f"{len(a.keywords_found)} of {len(target)}")
    st.dataframe(pd.DataFrame(
        [("✅" if ok else "❌", name, detail) for name, ok, detail in a.checks],
        columns=["", "check", "detail"]), hide_index=True)
    if a.keywords_missing:
        st.caption("Keywords the target asks for that your resume doesn't have: "
                   + ", ".join(a.keywords_missing)
                   + ". Add a keyword only where it is true, in a bullet that shows it.")

    st.subheader("Bullet points")
    items = resume.bullets(r.text)
    if not items:
        st.caption("No bullet points found. Start each line of Experience or Projects "
                   "with • or - so the improver (and an ATS) can see them.")
        return
    reviews = [resume.review_bullet(b, a.keywords_missing) for b in items]
    weak = [x for x in reviews if x.issues]
    st.caption(f"{len(weak)} of {len(items)} bullets could be stronger.")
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


def render(f: Filters) -> None:   # the sidebar filters don't apply here
    r = _resume_input()
    mine = _my_skills(r)
    p = _target(mine)
    if p is None:
        st.info("Choose a target job above: a role, or paste a posting.", icon="🎯")
        return
    if not mine:
        st.info("Add your resume or pick your skills above to see the match.", icon="📄")
        return
    m = career.match(mine, p)
    t1, t2, t3 = st.tabs(["Match", "Roadmap", "Resume"])
    with t1:
        _match_tab(m, p)
    with t2:
        _roadmap_tab(m, mine)
    with t3:
        _resume_tab(r, p, m, mine)
