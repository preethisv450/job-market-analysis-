"""
Resume improver: read a resume, find weak bullet points, suggest rewrites
with the target's keywords, and check how an ATS (applicant tracking
system) will read it.

Works fully offline with rules. If ANTHROPIC_API_KEY is set, and the user
ticks the box that allows it, weak bullets can also be rewritten by Claude.
The rules still decide which bullets are weak, and the rewrite is told
never to invent numbers. Nothing is sent anywhere without that tick.
"""

from __future__ import annotations

import io
import os
import re
from dataclasses import dataclass, field

WEAK_OPENERS = [
    "responsible for", "worked on", "working on", "helped", "helping", "assisted",
    "involved in", "participated in", "duties included", "tasked with", "was part of",
    "part of", "handled", "did", "made", "in charge of", "contributed to",
]
STRONG_VERBS = {
    "built", "designed", "developed", "led", "launched", "created", "automated",
    "reduced", "increased", "improved", "optimised", "optimized", "implemented",
    "migrated", "deployed", "analysed", "analyzed", "delivered", "engineered",
    "architected", "streamlined", "scaled", "trained", "mentored", "won", "shipped",
    "wrote", "integrated", "refactored", "cut", "grew", "drove", "managed",
    "established", "modelled", "modeled", "tested", "resolved", "debugged",
    "configured", "orchestrated", "visualised", "visualized", "researched", "presented",
}
# what to start a weak bullet with instead, by its opener
REPLACE = {
    "responsible for": "Owned", "worked on": "Built", "working on": "Building",
    "helped": "Contributed to", "helping": "Supporting", "assisted": "Supported",
    "involved in": "Delivered", "participated in": "Delivered", "duties included": "Ran",
    "tasked with": "Delivered", "was part of": "Co-built", "part of": "Co-built",
    "handled": "Managed", "did": "Delivered", "made": "Built", "in charge of": "Led",
    "contributed to": "Built",
}
SECTIONS = {
    "Experience": r"\b(experience|employment|work history|internships?)\b",
    "Education": r"\b(education|academics?|qualifications?)\b",
    "Skills": r"\b(skills|technical skills|technologies|tech stack)\b",
    "Projects": r"\b(projects?)\b",
}
BULLET = re.compile(r"^\s*(?:[•\-\*▪●◦‣–]|\d+[.)])\s+(.*\S)\s*$")
NUMBER = re.compile(r"\d|%|\bper\b|\bx\b", re.I)


# ---------------------------------------------------------------------------
# Reading the file
# ---------------------------------------------------------------------------

@dataclass
class ResumeText:
    text: str
    kind: str                     # pdf / docx / txt / pasted
    tables: int = 0               # DOCX tables: many ATS read them badly
    images: int = 0               # DOCX pictures: invisible to an ATS
    problems: list[str] = field(default_factory=list)


def read_file(name: str, data: bytes) -> ResumeText:
    """Text from a PDF, DOCX or TXT upload, as an ATS would see it."""
    low = name.lower()
    if low.endswith(".pdf"):
        try:
            from pypdf import PdfReader
        except ImportError:
            return ResumeText("", "pdf", problems=["pypdf is not installed: "
                                                   "pip install pypdf"])
        reader = PdfReader(io.BytesIO(data))
        text = "\n".join((p.extract_text() or "") for p in reader.pages)
        out = ResumeText(text, "pdf")
        if len(text.strip()) < 100:
            out.problems.append("Almost no text could be read from this PDF. It is "
                                "probably a scan or an image, which an ATS cannot read.")
        if len(reader.pages) > 2:
            out.problems.append(f"{len(reader.pages)} pages: 1 page is usual for a "
                                "fresher, 2 at most.")
        return out
    if low.endswith(".docx"):
        try:
            import docx
        except ImportError:
            return ResumeText("", "docx", problems=["python-docx is not installed: "
                                                    "pip install python-docx"])
        d = docx.Document(io.BytesIO(data))
        lines = [p.text for p in d.paragraphs]
        bullets_style = [("• " + p.text) if "list" in (p.style.name or "").lower()
                         else p.text for p in d.paragraphs]
        for t in d.tables:
            for row in t.rows:
                lines.append(" ".join(c.text for c in row.cells))
                bullets_style.append(" ".join(c.text for c in row.cells))
        images = len(d.inline_shapes)
        return ResumeText("\n".join(bullets_style), "docx", tables=len(d.tables),
                          images=images)
    return ResumeText(data.decode("utf-8", errors="replace"), "txt")


# ---------------------------------------------------------------------------
# Bullets
# ---------------------------------------------------------------------------

@dataclass
class Bullet:
    text: str
    issues: list[str]
    suggestion: str = ""


def bullets(text: str) -> list[str]:
    """Bullet points: lines starting with •, -, *, 1. and similar."""
    out = []
    for line in text.splitlines():
        m = BULLET.match(line)
        if m and len(m.group(1).split()) >= 3:
            out.append(m.group(1))
    return out


def review_bullet(b: str, keywords: list[str] | None = None) -> Bullet:
    """What makes a bullet weak, and a rule-based rewrite that fixes the wording."""
    low = b.lower().strip()
    words = low.split()
    issues = []
    opener = next((w for w in WEAK_OPENERS if low.startswith(w)), None)
    if opener:
        issues.append(f"starts with “{opener}”, which says what you were near, "
                      "not what you did")
    elif words and words[0].strip(",.") not in STRONG_VERBS:
        issues.append("doesn't start with an action verb")
    if not NUMBER.search(b):
        issues.append("no number: add a scale, a result or a time saved")
    if re.search(r"\b(i|my|we|our)\b", low):
        issues.append("uses I / my / we: resumes drop the pronoun")
    if len(words) > 30:
        issues.append(f"{len(words)} words: aim for under 25")
    if len(words) < 6:
        issues.append("too short to show what you did")

    if not issues:
        return Bullet(b, [])
    s = b.strip().rstrip(".")
    if opener:
        s = REPLACE[opener] + s[len(opener):]
    s = re.sub(r"\b(I|my|we|our)\b\s*", "", s).strip()
    s = s[0].upper() + s[1:] if s else s
    missing_kw = [k for k in (keywords or []) if k.lower() not in b.lower()]
    tail = []
    if not NUMBER.search(b):
        tail.append("[add a result: by X% / for N users / in N days]")
    if missing_kw:
        tail.append(f"[if true, name the tool: {', '.join(missing_kw[:2])}]")
    return Bullet(b, issues, (s + (" " + " ".join(tail) if tail else "") + "."))


# ---------------------------------------------------------------------------
# ATS check
# ---------------------------------------------------------------------------

@dataclass
class AtsCheck:
    score: int                                    # 0-100
    checks: list[tuple[str, bool, str]]           # (what, passed, detail)
    keywords_found: list[str]
    keywords_missing: list[str]


def ats_check(r: ResumeText, target_skills: list[str], found_skills: list[str]) -> AtsCheck:
    """
    Text-level checks an ATS cares about. Each passed check earns its weight;
    keyword coverage weighs most, because that is what the ATS ranks on.
    """
    t = r.text
    low = t.lower()
    checks: list[tuple[str, bool, str, int]] = []

    def add(name, ok, detail, weight):
        checks.append((name, bool(ok), detail, weight))

    readable = len(t.strip()) >= 100
    add("Text can be read", readable,
        "the file's text was extracted" if readable
        else "almost no text: a scanned or image resume is invisible to an ATS", 15)
    email = re.search(r"[\w.+-]+@[\w-]+\.[\w.]+", t)
    phone = re.search(r"(\+91[\s-]?)?[6-9]\d{4}[\s-]?\d{5}\b|\+?\d[\d\s-]{9,}\d", t)
    add("Contact details", email and phone,
        "email and phone found" if email and phone else
        "missing " + " and ".join(x for x, ok in (("an email", email), ("a phone number", phone))
                                   if not ok), 10)
    found = [n for n, pat in SECTIONS.items() if re.search(pat, low)]
    need = ["Experience" if "Experience" in found else "Projects", "Education", "Skills"]
    have_need = [n for n in need if n in found]
    add("Standard section headings", len(have_need) == len(need),
        "found: " + (", ".join(found) or "none") + ". ATSs look for these exact words", 10)
    n_words = len(re.findall(r"\w+", t))
    add("Length", 300 <= n_words <= 900,
        f"{n_words} words (300-900 suits 1-2 pages)", 10)
    add("No tables", r.tables == 0,
        "none" if r.tables == 0 else f"{r.tables} table(s): many ATSs scramble table text", 10)
    add("No pictures", r.images == 0,
        "none" if r.images == 0 else f"{r.images} picture(s): text in images is not read", 5)
    odd = re.findall(r"[^\x00-\x7F₹–—•’‘“”…]", t)
    add("Plain characters", len(odd) <= 5,
        "ok" if len(odd) <= 5 else f"{len(odd)} unusual symbols or icons: an ATS may "
        "drop or garble them", 5)

    target = list(dict.fromkeys(target_skills))
    have = set(found_skills)
    kw_found = [k for k in target if k in have]
    kw_missing = [k for k in target if k not in have]
    cover = len(kw_found) / len(target) if target else 1.0
    add("Keywords from the target", cover >= 0.6,
        f"{len(kw_found)} of {len(target)} target skills appear ({cover:.0%}); "
        "60%+ is a good aim" if target else "no target chosen", 35)

    score = round(sum(w * (1 if ok else 0) for _, ok, _, w in checks
                      if not (_ == "Keywords from the target"))
                  + 35 * cover)
    return AtsCheck(min(score, 100), [(n, ok, d) for n, ok, d, _ in checks],
                    kw_found, kw_missing)


# ---------------------------------------------------------------------------
# Optional: rewrite with Claude
# ---------------------------------------------------------------------------

LLM_MODEL = os.environ.get("CAREER_LLM_MODEL", "claude-haiku-5-5")


def llm_available() -> bool:
    if not os.environ.get("ANTHROPIC_API_KEY"):
        return False
    try:
        import anthropic  # noqa: F401
        return True
    except ImportError:
        return False


def llm_rewrite(items: list[str], keywords: list[str]) -> list[str]:
    """
    Rewrite bullets with Claude. Facts are kept; numbers are never invented
    (a placeholder like [X%] is used instead); a keyword is only used if the
    bullet already implies it. Returns one rewrite per input bullet.
    """
    import anthropic

    client = anthropic.Anthropic()
    numbered = "\n".join(f"{i + 1}. {b}" for i, b in enumerate(items))
    prompt = (
        "Rewrite each resume bullet below for a fresher's resume.\n"
        "Rules: start with a strong past-tense action verb; keep every fact as "
        "given; never invent a number, tool, employer or result: where a number "
        "would help, write a placeholder like [X%] or [N users]; under 25 words; "
        "no I/my/we. Use one of these target keywords only if the bullet already "
        f"implies it: {', '.join(keywords) or 'none'}.\n"
        "Reply with exactly the numbered list, one line per bullet, nothing else.\n\n"
        + numbered)
    msg = client.messages.create(model=LLM_MODEL, max_tokens=1200,
                                 messages=[{"role": "user", "content": prompt}])
    reply = "".join(getattr(block, "text", "") for block in msg.content)
    lines = [re.sub(r"^\s*\d+[.)]\s*", "", l).strip()
             for l in reply.splitlines() if re.match(r"^\s*\d+[.)]", l)]
    return lines if len(lines) == len(items) else []
