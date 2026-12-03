"""
D5 — Skills dictionary and extraction logic.

Two jobs:
  1. SKILL_DICTIONARY: canonical skill name -> every spelling variant seen in
     postings, plus a category. "js", "java script" and "javascript" all
     collapse to "JavaScript", so the D6 Hive count and the D14 GraphX graph
     treat them as one node instead of three.
  2. extract_skills(text): pull a clean, de-duplicated, sorted list of
     canonical skills out of a raw skills cell or a job description.

The hard case this file exists to solve: "Java" is a substring of
"JavaScript", and "R" is a letter. Both are handled by matching the longest
alias first and by requiring word boundaries around single-character skills.

Deliverables produced from here:
    python3 src/skills.py --export-dictionary    -> data/docs/skills-dictionary.csv
    python3 src/skills.py --demo                 -> prints extraction examples
"""

from __future__ import annotations

import argparse
import csv
import re
from pathlib import Path

try:
    from config import DOCS_DIR
except ImportError:  # allows `python3 src/skills.py` from the repo root
    DOCS_DIR = Path(__file__).resolve().parents[1] / "data" / "docs"


# ---------------------------------------------------------------------------
# The dictionary. canonical name -> (category, [variants])
# Add to this as D2 profiling turns up new spellings; that is the whole point
# of keeping it in one place.
# ---------------------------------------------------------------------------

SKILL_DICTIONARY: dict[str, tuple[str, list[str]]] = {
    # ---- Programming languages ----
    "Python": ("Programming Language", ["python", "python3", "py", "python 3"]),
    "Java": ("Programming Language", ["java", "core java", "java 8", "j2se"]),
    "JavaScript": ("Programming Language", ["javascript", "java script", "js", "es6", "ecmascript", "vanilla js"]),
    "TypeScript": ("Programming Language", ["typescript", "type script", "ts"]),
    "C": ("Programming Language", ["c programming", "c language", "ansi c"]),
    "C++": ("Programming Language", ["c++", "cpp", "c plus plus"]),
    "C#": ("Programming Language", ["c#", "c sharp", "csharp", "dotnet c#"]),
    "Scala": ("Programming Language", ["scala"]),
    "R": ("Programming Language", ["r programming", "r language", "r studio", "rstudio"]),
    "Go": ("Programming Language", ["golang", "go lang"]),
    "Ruby": ("Programming Language", ["ruby"]),
    "PHP": ("Programming Language", ["php"]),
    "Swift": ("Programming Language", ["swift", "swift ui", "swiftui"]),
    "Kotlin": ("Programming Language", ["kotlin"]),
    "Shell Scripting": ("Programming Language", ["shell scripting", "bash", "shell script", "unix shell", "shell"]),

    # ---- Data and query ----
    "SQL": ("Data & Query", ["sql", "structured query language", "ansi sql", "sql queries"]),
    "PL/SQL": ("Data & Query", ["pl/sql", "plsql", "pl sql"]),
    "MySQL": ("Database", ["mysql", "my sql"]),
    "PostgreSQL": ("Database", ["postgresql", "postgres", "psql", "post gres"]),
    "Oracle": ("Database", ["oracle", "oracle db", "oracle database", "oracle 11g", "oracle 12c"]),
    "SQL Server": ("Database", ["sql server", "mssql", "ms sql", "microsoft sql server", "t-sql", "tsql"]),
    "MongoDB": ("Database", ["mongodb", "mongo db", "mongo"]),
    "Cassandra": ("Database", ["cassandra", "apache cassandra"]),
    "Redis": ("Database", ["redis"]),
    "HBase": ("Big Data", ["hbase", "apache hbase"]),
    "Elasticsearch": ("Database", ["elasticsearch", "elastic search", "elk", "elk stack"]),
    "Snowflake": ("Data Warehouse", ["snowflake"]),
    "Redshift": ("Data Warehouse", ["redshift", "amazon redshift", "aws redshift"]),
    "BigQuery": ("Data Warehouse", ["bigquery", "big query", "google bigquery"]),

    # ---- Big data ----
    "Hadoop": ("Big Data", ["hadoop", "apache hadoop", "hadoop ecosystem"]),
    "HDFS": ("Big Data", ["hdfs", "hadoop distributed file system"]),
    "MapReduce": ("Big Data", ["mapreduce", "map reduce", "map-reduce"]),
    "Hive": ("Big Data", ["hive", "apache hive", "hiveql", "hive ql"]),
    "Spark": ("Big Data", ["spark", "apache spark", "pyspark", "spark sql", "spark streaming", "py spark"]),
    "Kafka": ("Big Data", ["kafka", "apache kafka", "kafka streams"]),
    "Airflow": ("Big Data", ["airflow", "apache airflow"]),
    "Sqoop": ("Big Data", ["sqoop", "apache sqoop"]),
    "Flink": ("Big Data", ["flink", "apache flink"]),
    "Pig": ("Big Data", ["apache pig", "pig latin"]),
    "Databricks": ("Big Data", ["databricks", "data bricks"]),
    "ETL": ("Big Data", ["etl", "etl pipeline", "extract transform load", "elt"]),
    "Data Warehousing": ("Big Data", ["data warehousing", "data warehouse", "dwh", "dimensional modelling", "dimensional modeling"]),
    "Data Modelling": ("Big Data", ["data modelling", "data modeling", "star schema", "snowflake schema"]),

    # ---- Machine learning and analytics ----
    "Machine Learning": ("Machine Learning", ["machine learning", "ml", "supervised learning", "unsupervised learning"]),
    "Deep Learning": ("Machine Learning", ["deep learning", "dl", "neural networks", "neural network"]),
    "MLlib": ("Machine Learning", ["mllib", "spark mllib", "spark ml"]),
    "TensorFlow": ("Machine Learning", ["tensorflow", "tensor flow", "tf", "keras"]),
    "PyTorch": ("Machine Learning", ["pytorch", "py torch", "torch"]),
    "scikit-learn": ("Machine Learning", ["scikit-learn", "scikit learn", "sklearn", "sci-kit learn"]),
    "NLP": ("Machine Learning", ["nlp", "natural language processing", "text mining", "text analytics"]),
    "Computer Vision": ("Machine Learning", ["computer vision", "cv", "opencv", "image processing"]),
    "Generative AI": ("Machine Learning", ["generative ai", "gen ai", "genai", "llm", "llms", "large language models", "prompt engineering"]),
    "Pandas": ("Analytics", ["pandas", "pandas library"]),
    "NumPy": ("Analytics", ["numpy", "num py"]),
    "Statistics": ("Analytics", ["statistics", "statistical analysis", "statistical modelling", "statistical modeling", "hypothesis testing"]),
    "Data Analysis": ("Analytics", ["data analysis", "data analytics", "exploratory data analysis", "eda"]),
    "Data Visualisation": ("Analytics", ["data visualisation", "data visualization", "dataviz", "matplotlib", "seaborn", "plotly"]),
    "Power BI": ("BI Tool", ["power bi", "powerbi", "microsoft power bi"]),
    "Tableau": ("BI Tool", ["tableau", "tableau desktop"]),
    "Excel": ("BI Tool", ["excel", "ms excel", "microsoft excel", "advanced excel", "vlookup", "pivot tables"]),
    "Looker": ("BI Tool", ["looker", "looker studio", "google data studio"]),

    # ---- Web and app ----
    "HTML": ("Web", ["html", "html5", "html 5"]),
    "CSS": ("Web", ["css", "css3", "css 3", "scss", "sass", "tailwind", "tailwind css", "bootstrap"]),
    "React": ("Web", ["react", "reactjs", "react js", "react.js"]),
    "Angular": ("Web", ["angular", "angularjs", "angular js", "angular 2"]),
    "Vue.js": ("Web", ["vue", "vuejs", "vue js", "vue.js"]),
    "Node.js": ("Web", ["node", "nodejs", "node js", "node.js"]),
    "Express.js": ("Web", ["express", "expressjs", "express js", "express.js"]),
    "Next.js": ("Web", ["next", "nextjs", "next js", "next.js"]),
    "Django": ("Web", ["django"]),
    "Flask": ("Web", ["flask"]),
    "FastAPI": ("Web", ["fastapi", "fast api"]),
    "Spring Boot": ("Web", ["spring boot", "springboot", "spring", "spring mvc"]),
    ".NET": ("Web", [".net", "dotnet", "dot net", "asp.net", "asp net"]),
    "REST API": ("Web", ["rest api", "restful api", "rest apis", "rest", "restful", "api development"]),
    "GraphQL": ("Web", ["graphql", "graph ql"]),
    "Android": ("Mobile", ["android", "android development", "android studio"]),
    "iOS": ("Mobile", ["ios", "ios development"]),
    "Flutter": ("Mobile", ["flutter", "dart"]),
    "React Native": ("Mobile", ["react native", "reactnative"]),

    # ---- Cloud and DevOps ----
    "AWS": ("Cloud", ["aws", "amazon web services", "ec2", "s3", "lambda"]),
    "Azure": ("Cloud", ["azure", "microsoft azure", "azure devops"]),
    "GCP": ("Cloud", ["gcp", "google cloud", "google cloud platform"]),
    "Docker": ("DevOps", ["docker", "containerisation", "containerization", "containers"]),
    "Kubernetes": ("DevOps", ["kubernetes", "k8s", "kubernets"]),
    "Jenkins": ("DevOps", ["jenkins"]),
    "CI/CD": ("DevOps", ["ci/cd", "cicd", "ci cd", "continuous integration", "continuous deployment"]),
    "Terraform": ("DevOps", ["terraform", "infrastructure as code", "iac"]),
    "Linux": ("DevOps", ["linux", "unix", "ubuntu", "rhel", "centos"]),
    "Git": ("DevOps", ["git", "github", "gitlab", "bitbucket", "version control"]),
    "Microservices": ("Architecture", ["microservices", "micro services", "microservice architecture"]),
    "System Design": ("Architecture", ["system design", "software architecture", "solution architecture", "hld", "lld"]),

    # ---- Testing ----
    "Selenium": ("Testing", ["selenium", "selenium webdriver"]),
    "Manual Testing": ("Testing", ["manual testing", "test cases", "functional testing"]),
    "Automation Testing": ("Testing", ["automation testing", "test automation", "automated testing"]),
    "JUnit": ("Testing", ["junit", "testng", "pytest", "unit testing"]),
    "API Testing": ("Testing", ["api testing", "postman", "soapui"]),

    # ---- Process and soft skills ----
    "Agile": ("Process", ["agile", "agile methodology", "scrum", "kanban", "sprint planning"]),
    "JIRA": ("Process", ["jira", "atlassian jira"]),
    "Communication": ("Soft Skill", ["communication", "communication skills", "verbal communication", "written communication", "excellent communication"]),
    "Teamwork": ("Soft Skill", ["teamwork", "team work", "team player", "collaboration", "team management"]),
    "Problem Solving": ("Soft Skill", ["problem solving", "problem-solving", "analytical skills", "analytical thinking", "critical thinking"]),
    "Leadership": ("Soft Skill", ["leadership", "people management", "team leading", "stakeholder management"]),
    "Project Management": ("Process", ["project management", "project planning", "pmp", "delivery management"]),

    # ---- Enterprise systems ----
    # The dataset is a whole-economy scrape, so these matter as much as the
    # tech stack above. SAP alone appears in thousands of postings.
    "SAP": ("Enterprise", ["sap", "s/4hana", "s4hana", "4hana", "sap fico", "sap fi",
                           "sap mm", "sap sd", "sap abap", "sap hana", "sap apo",
                           "sap ppds", "sap ps", "sap basis", "erp"]),
    "Tally": ("Enterprise", ["tally", "tally erp", "tally prime"]),
    "Salesforce": ("Enterprise", ["salesforce", "sfdc", "salesforce crm"]),
    "CRM": ("Enterprise", ["crm", "customer relationship management", "zoho crm"]),
    "Mainframe": ("Programming Language", ["mainframe", "mainframes", "cobol", "jcl", "as400"]),

    # ---- Sales, marketing and business ----
    "Sales": ("Business", ["sales", "field sales", "b2b sales", "b2c sales", "inside sales",
                           "direct sales", "retail sales", "channel sales", "sales management"]),
    "Business Development": ("Business", ["business development", "lead generation",
                                          "client acquisition", "client servicing",
                                          "client relationship"]),
    "Marketing": ("Business", ["marketing", "digital marketing", "performance marketing",
                               "brand management", "media planning", "market research"]),
    "SEO": ("Business", ["seo", "search engine optimization", "sem", "google ads"]),
    "Social Media": ("Business", ["social media", "social media marketing", "content marketing"]),
    "Content Writing": ("Business", ["content writing", "copywriting", "content creation",
                                     "technical writing"]),

    # ---- Finance and accounting ----
    "Accounting": ("Finance", ["accounting", "accounts", "accounts payable",
                               "accounts receivable", "bookkeeping", "book keeping",
                               "finalization of accounts"]),
    "Taxation": ("Finance", ["taxation", "gst", "income tax", "tds", "direct tax", "indirect tax"]),
    "Auditing": ("Finance", ["auditing", "audit", "internal audit", "statutory audit"]),
    "Banking": ("Finance", ["banking", "branch banking", "retail banking", "loans",
                            "credit analysis", "underwriting", "insurance"]),
    "Financial Analysis": ("Finance", ["financial analysis", "financial modelling",
                                       "financial modeling", "budgeting", "forecasting",
                                       "financial reporting"]),

    # ---- HR and people ----
    "Recruitment": ("HR", ["recruitment", "hiring", "talent acquisition", "staffing",
                           "sourcing", "onboarding", "screening", "headhunting"]),
    "Payroll": ("HR", ["payroll", "payroll processing", "compensation and benefits"]),
    "HR Operations": ("HR", ["hr operations", "human resources", "hrms", "employee relations",
                             "performance management"]),

    # ---- Operations and service ----
    "Customer Service": ("Operations", ["customer service", "customer support",
                                        "customer handling", "customer care", "telecalling",
                                        "bpo", "voice process", "call center", "call centre"]),
    "Operations Management": ("Operations", ["operations", "operations management",
                                             "process improvement", "sop"]),
    "Supply Chain": ("Operations", ["supply chain", "logistics", "warehouse",
                                    "warehousing", "procurement", "inventory management",
                                    "vendor management", "purchase"]),
    "Quality Control": ("Operations", ["quality control", "quality assurance", "qa qc", "qc",
                                       "quality management", "iso", "six sigma"]),
    "Data Entry": ("Operations", ["data entry", "typing", "back office"]),

    # ---- Healthcare ----
    "Nursing": ("Healthcare", ["nursing", "patient care", "icu", "clinical", "bedside care"]),
    "Medical Coding": ("Healthcare", ["medical coding", "medical billing", "icd", "cpt"]),
    "Pharmacy": ("Healthcare", ["pharmacy", "pharmacist", "pharmacovigilance",
                                "clinical research", "regulatory affairs"]),

    # ---- Core engineering ----
    "Civil Engineering": ("Engineering", ["civil", "civil engineering", "site engineering",
                                          "construction", "surveyor", "quantity surveying",
                                          "structural design"]),
    "Mechanical Engineering": ("Engineering", ["mechanical", "mechanical engineering",
                                               "production planning", "cnc", "tool design"]),
    "Electrical Engineering": ("Engineering", ["electrical", "electricals", "instrumentation",
                                               "plc", "scada", "electrical maintenance"]),
    "Safety Management": ("Engineering", ["safety", "fire safety", "hse", "safety officer",
                                          "hazard analysis", "safety management",
                                          "fire protection"]),
    "AutoCAD": ("Engineering", ["autocad", "auto cad", "cad", "solidworks", "catia"]),

    # ---- Design and education ----
    "UI/UX Design": ("Design", ["ui ux", "ux ui", "ui/ux", "user experience", "figma",
                                "wireframing", "ui design", "ux design"]),
    "Graphic Design": ("Design", ["graphic design", "photoshop", "illustrator", "coreldraw",
                                  "adobe creative suite"]),
    "Teaching": ("Education", ["teaching", "tutoring", "faculty", "academics", "lecturer",
                               "curriculum development"]),
}

# Single-character or punctuation-heavy canonical names that need strict word
# boundaries so "R" does not match the r in "React".
STRICT_BOUNDARY = {"R", "C", "C++", "C#", "Go", "Java", ".NET"}

# Separators used inside a skills cell: "Python| SQL, Spark; Hive / Hadoop"
CELL_SPLIT = re.compile(r"[|,;/\n\t•]+|\s{2,}")


def _norm(text) -> str:
    """Lower-case and squeeze whitespace, keeping + # . characters that matter."""
    if text is None:
        return ""
    s = str(text).lower()
    s = s.replace("&", " and ")
    # Keep the list delimiters: CELL_SPLIT needs them to break a cell into
    # tokens. Stripping commas here made every comma-separated skills cell
    # collapse into one long token, so the exact-match pass never fired.
    s = re.sub(r"[^a-z0-9+#./,;|\s-]+", " ", s)
    s = re.sub(r"\s+", " ", s)
    return s.strip(" -")


def _build_alias_index() -> list[tuple[str, str]]:
    """
    Flatten the dictionary into (alias, canonical) pairs sorted longest-first.

    Longest-first is what stops "java" from eating "java script": by the time
    the scanner reaches the short alias, the longer one has already matched
    and been blanked out.
    """
    pairs: list[tuple[str, str]] = []
    for canonical, (_category, variants) in SKILL_DICTIONARY.items():
        seen = set()
        for alias in [canonical, *variants]:
            a = _norm(alias)
            if a and a not in seen:
                seen.add(a)
                pairs.append((a, canonical))
    pairs.sort(key=lambda p: len(p[0]), reverse=True)
    return pairs


ALIAS_INDEX = _build_alias_index()
ALIAS_TO_CANONICAL = {alias: canon for alias, canon in ALIAS_INDEX}

CATEGORY_OF = {name: cat for name, (cat, _v) in SKILL_DICTIONARY.items()}


def _alias_pattern(alias: str, canonical: str) -> re.Pattern:
    """Word-boundary regex for one alias, escaped for +, #, . and so on."""
    escaped = re.escape(alias)
    if canonical in STRICT_BOUNDARY or len(alias) <= 2:
        return re.compile(rf"(?<![a-z0-9]){escaped}(?![a-z0-9])")
    return re.compile(rf"(?<![a-z0-9]){escaped}(?![a-z0-9+#])")


COMPILED = [(_alias_pattern(a, c), c) for a, c in ALIAS_INDEX]


def canonicalise(token: str) -> str | None:
    """
    Map one already-split token to a canonical skill, or None.

    'Java Script ' -> 'JavaScript'
    'PYTHON3'      -> 'Python'
    'cooking'      -> None
    """
    t = _norm(token)
    if not t:
        return None
    if t in ALIAS_TO_CANONICAL:
        return ALIAS_TO_CANONICAL[t]
    # Token may be a phrase holding one skill: "strong knowledge of python".
    for pattern, canonical in COMPILED:
        if pattern.search(t):
            return canonical
    return None


def extract_skills(text, max_skills: int = 40) -> list[str]:
    """
    Extract canonical skills from a raw skills cell or free text.

    Returns a sorted, de-duplicated list. Sorted so that the same posting
    always yields the same ordering, which matters for the D14 co-occurrence
    pairs and makes the Parquet output reproducible.
    """
    s = _norm(text)
    if not s:
        return []

    found: set[str] = set()

    # Pass 1: treat the cell as a delimited list, which is the common case and
    # the most precise. "Media Planning| Digital Media| SQL"
    for token in CELL_SPLIT.split(s):
        canonical = None
        t = token.strip()
        if t in ALIAS_TO_CANONICAL:
            canonical = ALIAS_TO_CANONICAL[t]
        if canonical:
            found.add(canonical)

    # Pass 2: scan the whole string for aliases, longest first, blanking each
    # match so a shorter alias cannot match inside it.
    working = s
    for pattern, canonical in COMPILED:
        if canonical in found:
            # Still blank it so "java" cannot match inside an already-found
            # "javascript".
            working = pattern.sub(" ", working)
            continue
        if pattern.search(working):
            found.add(canonical)
            working = pattern.sub(" ", working)

    return sorted(found)[:max_skills]


def skill_pairs(skills: list[str]) -> list[tuple[str, str]]:
    """
    Unordered co-occurrence pairs for the D14 GraphX edge list.

    Sorted within the pair so (Python, SQL) and (SQL, Python) are the same
    edge, which halves the edge count and makes degree/PageRank correct.
    """
    uniq = sorted(set(skills))
    return [(uniq[i], uniq[j]) for i in range(len(uniq)) for j in range(i + 1, len(uniq))]


def export_dictionary(path: Path | None = None) -> Path:
    """Write the dictionary to CSV. This is the D5 committed deliverable."""
    path = path or (Path(DOCS_DIR) / "skills-dictionary.csv")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["canonical_skill", "category", "variant_count", "variants"])
        for canonical, (category, variants) in sorted(SKILL_DICTIONARY.items()):
            writer.writerow([canonical, category, len(variants), " | ".join(variants)])
    return path


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Skills dictionary utilities")
    ap.add_argument("--export-dictionary", action="store_true", help="write skills-dictionary.csv")
    ap.add_argument("--demo", action="store_true", help="show extraction on sample cells")
    args = ap.parse_args()

    if args.export_dictionary:
        out = export_dictionary()
        total_variants = sum(len(v) for _c, v in SKILL_DICTIONARY.values())
        print(f"Wrote {out}")
        print(f"{len(SKILL_DICTIONARY)} canonical skills, {total_variants} variants mapped")

    if args.demo or not args.export_dictionary:
        samples = [
            "Python| SQL| Spark| Hive",
            "Java Script, java, Node JS, React.js",
            "Strong knowledge of Machine Learning and Deep Learning; TensorFlow preferred",
            "ML| NLP| Pandas| Numpy| Scikit learn",
            "Excellent communication skills, team player, problem-solving",
            "C++, C#, C programming, R programming",
            "AWS| Docker| K8s| CI/CD| Jenkins",
            "Media Planning| Digital Media| Client Servicing",
        ]
        print("\nExtraction demo")
        for s in samples:
            print(f"  {s}\n    -> {extract_skills(s)}")
        print("\nPair demo")
        print(f"  {skill_pairs(['Python', 'SQL', 'Spark'])}")
