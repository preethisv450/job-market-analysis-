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
    pages: int | None = None      # PDF page count (Word files don't store one reliably)
    spaced: int = 0               # lines whose letters came out spaced apart ("P y t h o n")


def despace(text: str) -> tuple[str, int]:
    """
    Undo letter-spaced text. PDFs made with design tools (Canva and many
    templates) often come out as "R A J E S H  B S", one space between
    letters and two between words. Such a line is put back together
    ("RAJESH BS"); normal lines are left alone. Returns the text and how many
    lines were fixed.
    """
    out, fixed = [], 0
    for line in text.splitlines():
        tokens = line.split()
        singles = sum(len(t) == 1 for t in tokens)
        if len(tokens) >= 6 and singles / len(tokens) >= 0.7:
            words = [w.replace(" ", "") for w in re.split(r" {2,}", line.strip())]
            out.append(" ".join(w for w in words if w))
            fixed += 1
        else:
            out.append(line)
    return "\n".join(out), fixed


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
        text, spaced = despace(text)
        out = ResumeText(text, "pdf", pages=len(reader.pages), spaced=spaced)
        if spaced:
            out.problems.append(
                f"This PDF's text comes out with spaces between the letters "
                f"(\"P y t h o n\") on {spaced} line(s), common with Canva and "
                "design templates. It was joined back together here, but many ATSs "
                "won't do that and will miss your keywords. Export the resume from "
                "Word or Google Docs as a PDF to fix it.")
        if len(text.strip()) < 100:
            out.problems.append("Almost no text could be read from this PDF. It is "
                                "probably a scan or an image, which an ATS cannot read.")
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
# Experience level: fresher or experienced, read from the resume's dates
# ---------------------------------------------------------------------------

BANDS = ["0-1 (Fresher)", "1-3 (Junior)", "3-6 (Mid)", "6-10 (Senior)",
         "10+ (Lead/Principal)"]          # the pipeline's experience bands
MONTHS = {m: i for i, m in enumerate(
    ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"], 1)}
_DATE = r"(?:(?P<{p}m>[a-z]{{3}})[a-z]*\.?\s*|(?P<{p}n>\d{{1,2}})/)?(?P<{p}y>(?:19|20)\d{{2}})"
RANGE = re.compile(_DATE.format(p="a") + r"\s*(?:-|–|—|to|till)\s*(?:"
                   + _DATE.format(p="b") + r"|(?P<now>present|current|now|date|today))",
                   re.I)
STATED = re.compile(r"(\d{1,2}(?:\.\d)?)\s*\+?\s*(?:years|yrs)\b(?:\s+of)?"
                    r"(?:\s+\w+){0,3}?\s+experience", re.I)


def _month(m, name, num, year, end=False) -> int | None:
    y = int(m.group(year))
    mon = MONTHS.get((m.group(name) or "")[:3].lower()) or (
        int(m.group(num)) if m.group(num) else (12 if end else 1))
    return y * 12 + min(max(mon, 1), 12) - 1


def experience_years(text: str, today=None) -> tuple[float | None, str]:
    """
    Years of work experience, and how it was found. Date ranges are added up
    (overlaps counted once) outside the Education and Projects sections, so
    "B.E. 2023 - 2027" doesn't count; "5+ years of experience" in a summary wins if it is higher.
    None when the resume has neither.
    """
    import datetime
    today = today or datetime.date.today()
    now = today.year * 12 + today.month - 1
    spans, section = [], ""
    for line in text.splitlines():
        head = line.strip().lower().rstrip(":")
        if 0 < len(head) <= 40:
            for name, pat in SECTIONS.items():
                if re.fullmatch(r"[\w &/]*" + pat[2:-2] + r"[\w &/]*", head):
                    section = name
        if section in ("Education", "Projects"):     # degrees and projects aren't jobs
            continue
        for m in RANGE.finditer(line):
            start = _month(m, "am", "an", "ay")
            end = now if m.group("now") else _month(m, "bm", "bn", "by", end=True)
            if start is not None and end is not None and start <= end <= now + 1:
                spans.append((start, min(end, now) + 1))
    months = 0
    for a, b in sorted(spans):                 # merge overlapping jobs
        if months and a < last_end:
            if b > last_end:
                months += b - last_end
                last_end = b
            continue
        months += b - a
        last_end = b
    dated = months / 12 if spans else None
    stated = max((float(x) for x in STATED.findall(text)), default=None)
    if stated is not None and (dated is None or stated > dated):
        return stated, f"“{stated:g} years of experience” in the text"
    if dated is not None:
        return dated, f"the dates of {len(spans)} role(s) in your experience"
    return None, "no work dates found"


def band_of(years: float | None) -> str:
    if years is None or years < 1:
        return BANDS[0]
    for b, top in zip(BANDS, (1, 3, 6, 10)):
        if years < top:
            return b
    return BANDS[-1]


# what a good length is at each level: (words low, words high, pages at most)
LENGTH = {BANDS[0]: (250, 700, 1), BANDS[1]: (300, 800, 2), BANDS[2]: (350, 1000, 2),
          BANDS[3]: (400, 1200, 2), BANDS[4]: (400, 1400, 3)}


# ---------------------------------------------------------------------------
# Bullets
# ---------------------------------------------------------------------------

@dataclass
class Bullet:
    text: str
    issues: list[str]
    suggestion: str = ""


def bullets(text: str) -> list[str]:
    """
    Bullet points: lines starting with •, -, *, 1. and similar. PDFs often lose
    the bullet symbol, so if there are none, sentence-like lines (6+ words, not
    a date line) under Experience or Projects are taken instead.
    """
    out = []
    for line in text.splitlines():
        m = BULLET.match(line)
        if m and len(m.group(1).split()) >= 3:
            out.append(m.group(1))
    if out:
        return out
    section = ""
    for line in text.splitlines():
        head = line.strip().lower().rstrip(":")
        if 0 < len(head) <= 40 and any(
                re.fullmatch(r"[\w &/]*" + pat[2:-2] + r"[\w &/]*", head)
                for pat in SECTIONS.values()):
            section = next(n for n, pat in SECTIONS.items()
                           if re.fullmatch(r"[\w &/]*" + pat[2:-2] + r"[\w &/]*", head))
            continue
        words = line.split()
        if section in ("Experience", "Projects") and len(words) >= 6 \
                and not RANGE.search(line) and line.strip()[:1].isalpha():
            out.append(line.strip().rstrip("."))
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


def ats_check(r: ResumeText, target_skills: list[str], found_skills: list[str],
              band: str | None = None) -> AtsCheck:
    """
    Text-level checks an ATS cares about. Each passed check earns its weight;
    keyword coverage weighs most (35 of 100), because that is what the ATS
    ranks on. Length and page limits follow the experience band: a fresher's
    resume should fit on one page, a senior's can run to two or three. With no
    target job the keyword check is skipped and the rest is scaled to 100.
    """
    t = r.text
    low = t.lower()
    checks: list[tuple[str, bool, str, int]] = []

    def add(name, ok, detail, weight):
        checks.append((name, bool(ok), detail, weight))

    readable = len(t.strip()) >= 100 and not r.spaced
    add("Text can be read", readable,
        "the file's text was extracted cleanly" if readable
        else (f"letters come out spaced apart on {r.spaced} line(s) (\"P y t h o n\"): "
              "many ATSs won't match your keywords. Re-export from Word or Google Docs"
              if r.spaced else
              "almost no text: a scanned or image resume is invisible to an ATS"), 15)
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
    lo, hi, max_pages = LENGTH.get(band, (300, 900, 2))
    who = f"for {band.split(' (')[1].rstrip(')').lower()} level" if band else "usual"
    add("Length", lo <= n_words <= hi,
        f"{n_words} words ({lo}-{hi} is {who})", 5)
    if r.pages is not None:
        add("Pages", r.pages <= max_pages,
            f"{r.pages} page(s); up to {max_pages} is {who}"
            + ("" if r.pages <= max_pages else ": recruiters skim only the first one or two"),
            5)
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
    base = sum(w for _, ok, _d, w in checks if ok)
    total = sum(w for _, _ok, _d, w in checks)
    if target:
        cover = len(kw_found) / len(target)
        add("Keywords from the target", cover >= 0.6,
            f"{len(kw_found)} of {len(target)} target skills appear ({cover:.0%}); "
            "60%+ is a good aim", 35)
        score = base * 65 / total + 35 * cover       # keywords: 35 of 100
    else:
        score = 100 * base / total
    return AtsCheck(min(round(score), 100), [(n, ok, d) for n, ok, d, _ in checks],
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
