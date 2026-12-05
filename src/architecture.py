"""
D18 — The architecture diagram and the pipeline documentation, from one description.

    source cluster/env.sh
    python3 src/architecture.py            # diagram + doc, checked against the running cluster
    python3 src/architecture.py --no-live  # diagram + doc without touching the cluster

The architecture is written down once, below, as data: the boxes, what they hold, and the
arrows between them. From it this script draws

  data/docs/architecture/architecture.drawio   the diagram, editable in draw.io (diagrams.net)
  data/docs/architecture/architecture.svg      the same diagram as an image (renders on GitHub)
  data/docs/architecture/architecture.png      a PNG of it for the report (macOS Quick Look)

and writes data/docs/d18-architecture.md. Before writing, it checks the description against
the system: every HDFS path exists, every MongoDB collection exists and is filled, every
script exists, every step of src/run_pipeline.py appears in the diagram, and every collection
the dashboard reads is in MongoDB. Editing the diagram by hand in draw.io is fine for the
report figure, but the checked source of truth is this file.
"""

from __future__ import annotations

import argparse
import html
import json
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime
from pathlib import Path

from config import DOCS_DIR, OUT_DIR, REPO_ROOT

ARCH_DIR = DOCS_DIR / "architecture"

# ---------------------------------------------------------------------------
# Colours per technology (fill, stroke), the same in draw.io and the SVG.
# ---------------------------------------------------------------------------
KIND = {
    "source": ("#f5f5f5", "#666666"),
    "hdfs": ("#dae8fc", "#6c8ebf"),
    "spark": ("#ffe6cc", "#d79b00"),
    "mapreduce": ("#fff2cc", "#b8a100"),
    "sql": ("#ffe6cc", "#d79b00"),
    "mongo": ("#d5e8d4", "#82b366"),
    "dash": ("#f8cecc", "#b85450"),
    "kafka": ("#e1d5e7", "#9673a6"),
    "band": ("#ffffff", "#999999"),
}
LEGEND = [("hdfs", "HDFS storage"), ("spark", "Spark on YARN"), ("mapreduce", "MapReduce on YARN"),
          ("mongo", "MongoDB"), ("kafka", "Kafka (optional, D16)"), ("dash", "Dashboard")]

W, H = 1880, 1080

# ---------------------------------------------------------------------------
# The boxes. x, y, w, h in pixels; title; lines under it.
# ---------------------------------------------------------------------------
NODES = [
    # orchestration band
    dict(id="orch", kind="band", x=20, y=56, w=1840, h=44,
         title="run_pipeline.sh (D10): every step below in order, each day's own script, a failed step or check stops the run; results fingerprinted, timings in out/pipeline/",
         lines=[], small=True),
    # sources
    dict(id="csv", kind="source", x=30, y=150, w=190, h=110, title="Raw dataset",
         lines=["data/raw/jobs.csv", "97,930 Naukri postings", "84 MB, 17 columns"]),
    # landing
    dict(id="landing", kind="hdfs", x=270, y=130, w=220, h=150, title="HDFS landing (D2)",
         lines=["/data/jobmarket/landing/jobs.csv", "the original, multi-line CSV",
                "/user/hive/warehouse/jobs_raw", "Hive-safe copy (no descriptions)"]),
    # cleaning
    dict(id="clean", kind="spark", x=540, y=130, w=220, h=150, title="Spark cleaning (D3–D5)",
         lines=["clean_jobs_spark.py: D4 rules,", "dedupe, parse salary/experience,",
                "canonical skills (skills.py)", "audited (D4), schema-checked (D5)"]),
    # curated
    dict(id="parquet", kind="hdfs", x=810, y=130, w=230, h=150, title="jobs_clean Parquet",
         lines=["/user/hive/warehouse/jobs_clean", "88,089 postings, 23 columns", "Hive external table",
                "(src/hive_ddl.sql)", "the contract for every job below"]),
    # engines
    dict(id="mr", kind="mapreduce", x=1100, y=120, w=250, h=96, title="MapReduce counts (D6–D7)",
         lines=["Hadoop Streaming, Python mappers", "skills, roles, cities, role × city",
                "→ /user/hive/warehouse/mr_*"]),
    dict(id="sql", kind="sql", x=1100, y=228, w=250, h=96, title="Spark SQL analytics (D6–D9)",
         lines=["Preethi's src/hive_queries.sql via", "run_queries_local.py: 10 res_* tables",
                "+ D8 salary by city → res_location_salary"]),
    dict(id="ml", kind="spark", x=1100, y=336, w=250, h=118, title="Spark ML (D11–D13)",
         lines=["features + fixed split → /data/jobmarket/ml", "feature pipeline (469 slots) and",
                "salary model (random forest)", "→ /data/jobmarket/models"]),
    dict(id="graph", kind="spark", x=1100, y=466, w=250, h=104, title="Skill graph (D14–D15)",
         lines=["co-occurrence pairs + lift", "→ /user/hive/warehouse/skill_pairs",
                "PageRank + clusters → skill_nodes,", "skill_clusters"]),
    # loader
    dict(id="loader", kind="mongo", x=1400, y=120, w=180, h=450, title="Spark → MongoDB",
         lines=["MongoDB Spark", "connector 10.7", "", "D9: 16 result", "collections",
                "D13: predictions,", "metrics, model run", "D15: nodes, edges,", "clusters", "",
                "each written whole,", "checked by reading", "it back"]),
    # mongo
    dict(id="mongo", kind="mongo", x=1620, y=120, w=230, h=310, title="MongoDB  jobmarket",
         lines=["127.0.0.1:27017", "", "analytics: top_skills,", "skill_premium, city_demand,",
                "location_salary, salary_by_role,", "exp_vs_salary, … (15)",
                "filters: skill_city_exp_counts",
                "model: salary_predictions (88,089),", "model_metrics, feature_importance",
                "graph: skill_nodes, skill_edges,", "skill_clusters", "stream: stream_postings,",
                "stream_batches, stream_live"]),
    dict(id="dash", kind="dash", x=1620, y=450, w=230, h=120, title="Streamlit dashboard",
         lines=["src/dashboard/app.py, :8501", "Skills · Locations · Salary", "(with Predict) · Skill graph",
                "falls back to data/docs/results/"]),
    # streaming row
    dict(id="producer", kind="kafka", x=30, y=640, w=190, h=110, title="Producer (D16)",
         lines=["stream_postings.py produce", "one JSON message", "per posting, acks=all"]),
    dict(id="kafka", kind="kafka", x=270, y=640, w=220, h=110, title="Kafka 3.9 (KRaft)",
         lines=["topic jobs-new, 3 partitions", "127.0.0.1:9092", "7-day retention"]),
    dict(id="stream", kind="spark", x=540, y=630, w=500, h=130, title="Spark Structured Streaming consumer (D16)",
         lines=["micro-batch every 5 s: clean() — the same D4–D5 code as the batch job —",
                "skip postings already stored, price each with the saved D13 model,",
                "write HDFS and MongoDB idempotently; checkpoint gives exactly-once replay",
                "→ /data/jobmarket/stream/postings"]),
    # infra band
    dict(id="infra", kind="band", x=20, y=820, w=1840, h=116,
         title="One machine (macOS, Apple Silicon), native install in ~/bigdata, no Docker: started by cluster/start_cluster.sh",
         lines=["HDFS: NameNode :9870, DataNode, replication 1, 128 MB blocks\t"
                "YARN: ResourceManager :8088, NodeManager, 6 GB and 4 vcores for containers",
                "Spark 3.5.10 on YARN, client mode, 2 executors × 2 cores × 2 GB\t"
                "Hadoop 3.4.3 · Java 11 · Python 3.9 on driver and executors",
                "History: MapReduce :19888, Spark :18080 (Spark UI of finished jobs)\t"
                "MongoDB 8.0 :27017 (1 GB cache) · Kafka :9092 (optional, 512 MB heap)"],
         small=True),
]

# Arrows: (from, to, label, style). style: "" normal, "dashed" for reads of a model/side input.
EDGES = [
    ("csv", "landing", "", ""),
    ("landing", "clean", "", ""),
    ("clean", "parquet", "", ""),
    ("parquet", "mr", "", ""),
    ("parquet", "sql", "", ""),
    ("parquet", "ml", "", ""),
    ("parquet", "graph", "", ""),
    ("mr", "loader", "", ""),
    ("sql", "loader", "", ""),
    ("ml", "loader", "", ""),
    ("graph", "loader", "", ""),
    ("loader", "mongo", "", ""),
    ("mongo", "dash", "reads", ""),
    ("producer", "kafka", "", ""),
    ("kafka", "stream", "", ""),
    ("stream", "mongo", "stream_*", ""),
    ("ml", "stream", "saved model", "dashed"),
]

# What the live check verifies, and the doc lists.
HDFS_PATHS = [
    ("/data/jobmarket/landing/jobs.csv", "D2", "the raw CSV as downloaded (multi-line text fields kept)"),
    ("/user/hive/warehouse/jobs_raw", "D2", "Hive-safe copy: one line per posting, no descriptions"),
    ("/user/hive/warehouse/jobs_clean", "D4–D5", "cleaned postings, Parquet, the Hive `jobs_clean` table"),
    ("/data/jobmarket/mr", "D6–D7", "MapReduce working sets and raw-row counts"),
    ("/user/hive/warehouse/mr_skill_counts", "D6", "MapReduce skill counts"),
    ("/user/hive/warehouse/mr_role_counts", "D7", "MapReduce role counts"),
    ("/user/hive/warehouse/mr_city_counts", "D7", "MapReduce city counts"),
    ("/user/hive/warehouse/mr_role_city_counts", "D7", "MapReduce role × city counts"),
    ("/user/hive/warehouse/res_location_salary", "D8", "salary mean and median by city"),
    ("/data/jobmarket/ml", "D11", "ML train/test sets and the skills vocabulary"),
    ("/data/jobmarket/models/feature_pipeline", "D12", "the fitted feature pipeline"),
    ("/data/jobmarket/models/salary_model", "D13", "the chosen salary model"),
    ("/user/hive/warehouse/skill_pairs", "D14", "every skill pair with counts and lift"),
    ("/user/hive/warehouse/skill_nodes", "D15", "skills with PageRank and cluster"),
    ("/user/hive/warehouse/skill_clusters", "D15", "the skill clusters"),
    ("/data/jobmarket/stream/postings", "D16", "streamed postings, one folder per micro-batch"),
]

# collection -> (day, written by)
COLLECTIONS = {
    "top_skills": ("D9", "load_mongo_spark.py (Spark SQL)"), "skill_premium": ("D9", "load_mongo_spark.py (Spark SQL)"),
    "city_demand": ("D9", "load_mongo_spark.py (Spark SQL)"), "salary_by_role": ("D9", "load_mongo_spark.py (Spark SQL)"),
    "role_city_salary": ("D9", "load_mongo_spark.py (Spark SQL)"), "exp_vs_salary": ("D9", "load_mongo_spark.py (Spark SQL)"),
    "salary_by_exp_year": ("D9", "load_mongo_spark.py (Spark SQL)"), "top_companies": ("D9", "load_mongo_spark.py (Spark SQL)"),
    "headline": ("D9", "load_mongo_spark.py (Spark SQL)"), "location_salary": ("D9", "load_mongo_spark.py (D8 Spark)"),
    "mr_skill_counts": ("D9", "load_mongo_spark.py (D6 MapReduce)"), "mr_role_counts": ("D9", "load_mongo_spark.py (D7 MapReduce)"),
    "mr_city_counts": ("D9", "load_mongo_spark.py (D7 MapReduce)"),
    "mr_role_city_counts": ("D9", "load_mongo_spark.py (D7 MapReduce)"), "meta": ("D9", "load_mongo_spark.py"),
    "salary_predictions": ("D13", "salary_model.py"), "model_metrics": ("D13", "salary_model.py"),
    "model_run": ("D13", "salary_model.py"), "feature_importance": ("D13", "salary_model.py"),
    "skill_nodes": ("D15", "skill_graph_export.py"), "skill_edges": ("D15", "skill_graph_export.py"),
    "skill_clusters": ("D15", "skill_graph_export.py"), "graph_run": ("D15", "skill_graph_export.py"),
    "stream_postings": ("D16", "stream_postings.py"), "stream_batches": ("D16", "stream_postings.py"),
    "stream_live": ("D16", "stream_postings.py"),
    "skill_city_exp_counts": ("D9", "load_mongo_spark.py (Spark, for the dashboard filters)"),
}

# pipeline step id -> diagram box
STEP_BOX = {"cluster": "infra", "d2": "landing", "d3": "clean", "d4": "clean", "d4-audit": "clean",
            "d5": "clean", "d6": "mr", "d7": "mr", "d8": "sql", "d9": "loader", "d11": "ml", "d12": "ml",
            "d13": "ml", "d14": "graph", "d15": "graph", "d16": "stream"}

# pipeline step id -> (script, reads, writes)
STEP_IO = {
    "cluster": ("cluster/start_cluster.sh", "—", "HDFS, YARN, history servers, MongoDB, Kafka running"),
    "d2": ("src/hdfs_load.py", "data/raw/jobs.csv", "landing/jobs.csv, warehouse/jobs_raw"),
    "d3": ("src/spark_read_check.py", "both HDFS copies", "check only: schema, row counts, same postings"),
    "d4": ("src/clean_jobs_spark.py", "landing/jobs.csv", "warehouse/jobs_clean (Parquet)"),
    "d4-audit": ("src/clean_audit.py", "landing/jobs.csv", "check only: every cleaning rule"),
    "d5": ("src/parquet_check.py", "jobs_clean", "check only: rows, schema vs Hive DDL, skills"),
    "d6": ("src/mr_skill_counts.py", "jobs_raw + clean job IDs", "warehouse/mr_skill_counts"),
    "d7": ("src/mr_role_city_counts.py", "jobs_raw + clean job IDs", "warehouse/mr_role, mr_city, mr_role_city_counts"),
    "d8": ("src/location_salary_spark.py", "jobs_clean", "warehouse/res_location_salary"),
    "d9": ("src/load_mongo_spark.py", "jobs_clean (Spark SQL), mr_*, res_location_salary", "16 MongoDB collections + meta"),
    "d11": ("src/ml_features.py", "jobs_clean + landing (company ratings)", "/data/jobmarket/ml/{train,test,skills_vocab}"),
    "d12": ("src/ml_pipeline.py", "ml/train", "models/feature_pipeline"),
    "d13": ("src/salary_model.py", "ml/train, ml/test, feature_pipeline", "models/salary_model; salary_predictions, model_metrics, model_run, feature_importance"),
    "d14": ("src/skill_pairs_spark.py", "jobs_clean", "warehouse/skill_pairs"),
    "d15": ("src/skill_graph_export.py", "skill_pairs", "skill_nodes, skill_edges, skill_clusters, graph_run (MongoDB + HDFS)"),
    "d16": ("src/stream_postings.py", "Kafka jobs-new", "stream/postings; stream_postings, stream_batches, stream_live"),
}

# Collections the dashboard asks for that the pipeline does not make yet (open requests).
PENDING: dict[str, str] = {}


# ---------------------------------------------------------------------------
# Rendering
# ---------------------------------------------------------------------------

def _box(n: dict) -> tuple[float, float, float, float]:
    return n["x"], n["y"], n["w"], n["h"]


def _anchor(a: dict, b: dict) -> tuple[tuple[float, float], tuple[float, float], str]:
    """Exit/entry points: right->left when b is to the right, else bottom->top or top->bottom."""
    ax, ay, aw, ah = _box(a)
    bx, by, bw, bh = _box(b)
    if bx >= ax + aw - 1:
        return (ax + aw, ay + ah / 2), (bx, by + bh / 2), "h"
    if by >= ay + ah:
        return (ax + aw / 2, ay + ah), (bx + bw / 2, by), "v"
    return (ax + aw / 2, ay), (bx + bw / 2, by + bh), "v"


def _route(a: dict, b: dict) -> list[tuple[float, float]]:
    (x1, y1), (x2, y2), d = _anchor(a, b)
    if a["id"] == "ml" and b["id"] == "stream":          # side input: out of the model's left side, down the gap
        my = a["y"] + a["h"] / 2
        return [(a["x"], my), (1086, my), (1086, 600), (b["x"] + b["w"] - 60, 600), (b["x"] + b["w"] - 60, b["y"])]
    if b["id"] == "loader":                               # the loader spans every engine: straight across
        return [(x1, y1), (b["x"], y1)]
    if a["id"] == "stream" and b["id"] == "mongo":       # along the bottom, up into MongoDB
        return [(x1, y1), (1600, y1), (1600, 390), (b["x"], 390)]
    if d == "h":
        if abs(y1 - y2) < 1:
            return [(x1, y1), (x2, y2)]
        mx = x1 + (x2 - x1) / 2
        return [(x1, y1), (mx, y1), (mx, y2), (x2, y2)]
    return [(x1, y1), (x2, y2)]


def _label_point(pts: list[tuple[float, float]]) -> tuple[float, float]:
    """Middle of the longest horizontal segment, else of the longest segment."""
    segs = list(zip(pts, pts[1:]))
    flat = [s for s in segs if abs(s[0][1] - s[1][1]) < 1]
    (x1, y1), (x2, y2) = max(flat or segs, key=lambda s: abs(s[0][0] - s[1][0]) + abs(s[0][1] - s[1][1]))
    return (x1 + x2) / 2, (y1 + y2) / 2


def _esc(s: str) -> str:
    return html.escape(s, quote=True)


def render_svg() -> str:
    ids = {n["id"]: n for n in NODES}
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}" '
           'font-family="Helvetica, Arial, sans-serif">',
           '<defs><marker id="arr" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" '
           'orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="#444"/></marker></defs>',
           f'<rect width="{W}" height="{H}" fill="#ffffff"/>',
           '<text x="30" y="36" font-size="22" font-weight="bold" fill="#222">Job Market &amp; Skill Demand '
           'Analytics — pipeline architecture</text>']
    # edges first, under the boxes; their labels last, on top
    labels = []
    for a, b, label, style in EDGES:
        pts = _route(ids[a], ids[b])
        d = "M" + " L".join(f"{x:.0f},{y:.0f}" for x, y in pts)
        dash = ' stroke-dasharray="6,4"' if style == "dashed" else ""
        out.append(f'<path d="{d}" fill="none" stroke="#444" stroke-width="1.6"{dash} marker-end="url(#arr)"/>')
        if label:
            labels.append((_label_point(pts), label))
    for n in NODES:
        fill, stroke = KIND[n["kind"]]
        x, y, w, h = _box(n)
        dash = ' stroke-dasharray="5,3"' if n["kind"] == "band" else ""
        out.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="8" fill="{fill}" stroke="{stroke}" '
                   f'stroke-width="1.5"{dash}/>')
        if n.get("small"):
            out.append(f'<text x="{x + 12}" y="{y + 20}" font-size="13" font-weight="bold" fill="#222">'
                       f'{_esc(n["title"])}</text>')
            for i, line in enumerate(n["lines"]):
                for j, part in enumerate(line.split("\t")):   # a tab starts the second column
                    out.append(f'<text x="{x + 12 + j * 480}" y="{y + 44 + i * 22}" font-size="12.5" '
                               f'fill="#333">{_esc(part)}</text>')
            continue
        cx = x + w / 2
        out.append(f'<text x="{cx}" y="{y + 22}" font-size="14" font-weight="bold" fill="#222" '
                   f'text-anchor="middle">{_esc(n["title"])}</text>')
        for i, line in enumerate(n["lines"]):
            out.append(f'<text x="{cx}" y="{y + 42 + i * 15.5}" font-size="11.5" fill="#333" '
                       f'text-anchor="middle">{_esc(line)}</text>')
    for (lx, ly), label in labels:
        tw = 6.4 * len(label) + 10
        out.append(f'<rect x="{lx - tw / 2:.0f}" y="{ly - 9:.0f}" width="{tw:.0f}" height="16" rx="3" '
                   'fill="#ffffff" stroke="#bbbbbb" stroke-width="0.8"/>')
        out.append(f'<text x="{lx:.0f}" y="{ly + 3:.0f}" font-size="11" fill="#333" text-anchor="middle">'
                   f'{_esc(label)}</text>')
    # legend
    lx, ly = 30, 985
    out.append(f'<text x="{lx}" y="{ly}" font-size="12" font-weight="bold" fill="#222">Legend</text>')
    for i, (k, label) in enumerate(LEGEND):
        fill, stroke = KIND[k]
        x = lx + 70 + i * 210
        out.append(f'<rect x="{x}" y="{ly - 13}" width="22" height="16" rx="3" fill="{fill}" stroke="{stroke}"/>')
        out.append(f'<text x="{x + 30}" y="{ly}" font-size="12" fill="#333">{_esc(label)}</text>')
    x = lx + 70 + len(LEGEND) * 210
    out.append(f'<line x1="{x}" y1="{ly - 5}" x2="{x + 30}" y2="{ly - 5}" stroke="#444" stroke-width="1.6" '
               'stroke-dasharray="6,4"/>')
    out.append(f'<text x="{x + 38}" y="{ly}" font-size="12" fill="#333">reads the saved model</text>')
    out.append(f'<text x="{lx}" y="{ly + 30}" font-size="11.5" fill="#666">D-numbers are the project days that '
               'built each part. Source: src/architecture.py, checked against the running cluster.</text>')
    out.append("</svg>")
    return "\n".join(out) + "\n"


def render_drawio() -> str:
    """The same diagram as an uncompressed draw.io file (mxGraph XML), editable in diagrams.net."""
    ids = {n["id"]: n for n in NODES}
    cells = ['<mxCell id="0"/>', '<mxCell id="1" parent="0"/>']
    cells.append('<mxCell id="title" value="Job Market &amp; Skill Demand Analytics — pipeline architecture" '
                 'style="text;html=1;fontSize=22;fontStyle=1;align=left;verticalAlign=middle;" vertex="1" '
                 'parent="1"><mxGeometry x="30" y="14" width="900" height="30" as="geometry"/></mxCell>')
    for n in NODES:
        fill, stroke = KIND[n["kind"]]
        if n.get("small"):
            value = f"<b>{html.escape(n['title'])}</b>" + "".join(
                f"<br>{html.escape(l).replace(chr(9), '&nbsp;&nbsp;·&nbsp;&nbsp;')}" for l in n["lines"])
            align = "align=left;spacingLeft=12;verticalAlign=top;spacingTop=4;"
        else:
            value = f"<b>{html.escape(n['title'])}</b>" + "".join(f"<br>{html.escape(l)}" for l in n["lines"])
            align = "align=center;verticalAlign=top;spacingTop=6;"
        dashed = "dashed=1;" if n["kind"] == "band" else ""
        style = (f"rounded=1;arcSize=6;whiteSpace=wrap;html=1;fillColor={fill};strokeColor={stroke};"
                 f"fontSize={12 if n.get('small') else 11};{align}{dashed}")
        cells.append(f'<mxCell id="{n["id"]}" value="{html.escape(value, quote=True)}" style="{style}" vertex="1" '
                     f'parent="1"><mxGeometry x="{n["x"]}" y="{n["y"]}" width="{n["w"]}" height="{n["h"]}" '
                     f'as="geometry"/></mxCell>')
    for i, (a, b, label, st) in enumerate(EDGES):
        pts = _route(ids[a], ids[b])
        mids = "".join(f'<mxPoint x="{x:.0f}" y="{y:.0f}"/>' for x, y in pts[1:-1])
        (sx, sy), (tx, ty) = pts[0], pts[-1]
        style = ("edgeStyle=none;rounded=1;html=1;endArrow=block;endFill=1;strokeColor=#444444;strokeWidth=1.6;"
                 "fontSize=11;labelBackgroundColor=#ffffff;" + ("dashed=1;" if st == "dashed" else ""))
        geom = (f'<mxGeometry relative="1" as="geometry"><mxPoint x="{sx:.0f}" y="{sy:.0f}" as="sourcePoint"/>'
                f'<mxPoint x="{tx:.0f}" y="{ty:.0f}" as="targetPoint"/>'
                + (f'<Array as="points">{mids}</Array>' if mids else "") + "</mxGeometry>")
        # Fixed exit/entry points so draw.io keeps the routes drawn here.
        ax, ay, aw, ah = _box(ids[a])
        bx, by, bw, bh = _box(ids[b])
        style += (f"exitX={(sx - ax) / aw:.3f};exitY={(sy - ay) / ah:.3f};exitDx=0;exitDy=0;"
                  f"entryX={(tx - bx) / bw:.3f};entryY={(ty - by) / bh:.3f};entryDx=0;entryDy=0;")
        cells.append(f'<mxCell id="e{i}" value="{html.escape(label, quote=True)}" style="{style}" edge="1" '
                     f'parent="1" source="{a}" target="{b}">{geom}</mxCell>')
    lx, ly = 30, 970
    cells.append(f'<mxCell id="legend" value="&lt;b&gt;Legend&lt;/b&gt;" style="text;html=1;fontSize=12;" '
                 f'vertex="1" parent="1"><mxGeometry x="{lx}" y="{ly}" width="60" height="20" as="geometry"/></mxCell>')
    for i, (k, label) in enumerate(LEGEND):
        fill, stroke = KIND[k]
        x = lx + 70 + i * 210
        cells.append(f'<mxCell id="lg{i}" value="{html.escape(label)}" style="rounded=1;html=1;fillColor={fill};'
                     f'strokeColor={stroke};fontSize=11;" vertex="1" parent="1"><mxGeometry x="{x}" y="{ly}" '
                     f'width="180" height="22" as="geometry"/></mxCell>')
    body = "".join(cells)
    return ('<mxfile host="src/architecture.py" type="device">'
            f'<diagram id="arch" name="Architecture"><mxGraphModel dx="{W}" dy="{H}" grid="1" gridSize="10" '
            f'guides="1" tooltips="1" connect="1" arrows="1" fold="1" page="1" pageScale="1" '
            f'pageWidth="{W}" pageHeight="{H}" math="0" shadow="0"><root>{body}</root></mxGraphModel>'
            '</diagram></mxfile>\n')


def render_png(svg: Path, png: Path) -> bool:
    """PNG via macOS Quick Look (qlmanage), the only SVG renderer on this machine."""
    if not shutil.which("qlmanage"):
        return False
    # Quick Look makes square thumbnails at 2x: centre the diagram in a square at half size,
    # render it, then crop the square back to the diagram with sips.
    inner = svg.read_text(encoding="utf-8").split("\n", 1)[1].rsplit("</svg>", 1)[0]
    pad = (W - H) / 2
    square = (f'<svg xmlns="http://www.w3.org/2000/svg" width="{W // 2}" height="{W // 2}" '
              f'viewBox="0 0 {W} {W}" font-family="Helvetica, Arial, sans-serif">'
              f'<rect width="{W}" height="{W}" fill="#ffffff"/><g transform="translate(0,{pad})">{inner}</g></svg>')
    with tempfile.TemporaryDirectory() as tmp:
        src = Path(tmp) / "architecture.svg"
        src.write_text(square, encoding="utf-8")
        subprocess.run(["qlmanage", "-t", "-s", str(W), "-o", tmp, str(src)], capture_output=True)
        made = Path(tmp) / "architecture.svg.png"
        if not made.exists():
            return False
        subprocess.run(["sips", "--cropToHeightWidth", str(H), str(W), str(made)], capture_output=True)
        shutil.move(str(made), png)
    return True


# ---------------------------------------------------------------------------
# Live checks
# ---------------------------------------------------------------------------

def hdfs_info(path: str) -> dict | None:
    p = subprocess.run(["hdfs", "dfs", "-du", "-s", path], capture_output=True, text=True)
    if p.returncode != 0 or not p.stdout.strip():
        return None
    size = int(p.stdout.split()[0])
    c = subprocess.run(["hdfs", "dfs", "-count", path], capture_output=True, text=True)
    files = int(c.stdout.split()[1]) if c.returncode == 0 else None
    return {"bytes": size, "files": files}


def mongo_counts() -> dict[str, int] | None:
    try:
        from pymongo import MongoClient
        db = MongoClient("mongodb://localhost:27017", serverSelectionTimeoutMS=2000)["jobmarket"]
        return {c: db[c].estimated_document_count() for c in db.list_collection_names()}
    except Exception:
        return None


def dashboard_collections() -> set[str]:
    import re
    found = set()
    for f in (REPO_ROOT / "src" / "dashboard").rglob("*.py"):
        if f.name.startswith("test_") or f.name in ("dummy.py", "load_samples.py"):
            continue
        found.update(re.findall(r'load\("([a-z_]+)"', f.read_text(encoding="utf-8")))
    return found


def pipeline_steps() -> list[dict]:
    sys.path.insert(0, str(REPO_ROOT / "src"))
    import run_pipeline
    return run_pipeline.steps(Path("/tmp/x"), False)


def latest_complete_run() -> dict | None:
    runs = sorted((OUT_DIR / "pipeline").glob("run_*/summary.json"))
    for p in reversed(runs):
        s = json.loads(p.read_text())
        if s.get("status") == "done" and s.get("complete"):
            return s
    return None


def live_checks(live: bool) -> tuple[list[tuple[str, bool, str]], dict]:
    checks: list[tuple[str, bool, str]] = []
    facts: dict = {"hdfs": {}, "mongo": None, "dash": sorted(dashboard_collections())}
    ids = {n["id"] for n in NODES}

    steps = pipeline_steps()
    missing_steps = [s["id"] for s in steps if STEP_BOX.get(s["id"]) not in ids]
    checks.append(("Every pipeline step is in the diagram", not missing_steps,
                   f"{len(steps)} steps of src/run_pipeline.py, each mapped to a box"
                   + (f"; missing {missing_steps}" if missing_steps else "")))
    scripts = [STEP_IO[s["id"]][0] for s in steps if s["id"] in STEP_IO]
    gone = [s for s in scripts if not (REPO_ROOT / s).exists()]
    checks.append(("Every script named exists", not gone and len(scripts) == len(steps),
                   f"{len(scripts)} scripts" + (f"; missing {gone}" if gone else "")))
    edge_ok = all(a in ids and b in ids for a, b, _, _ in EDGES)
    checks.append(("Every arrow joins two boxes", edge_ok, f"{len(EDGES)} arrows"))
    if not live:
        return checks, facts

    for path, _, _ in HDFS_PATHS:
        facts["hdfs"][path] = hdfs_info(path)
    absent = [p for p, i in facts["hdfs"].items() if i is None]
    checks.append(("Every HDFS path exists", not absent,
                   f"{len(HDFS_PATHS) - len(absent)} of {len(HDFS_PATHS)} present"
                   + (f"; missing {absent}" if absent else "")))
    counts = mongo_counts()
    facts["mongo"] = counts
    if counts is None:
        checks.append(("MongoDB collections filled", False, "MongoDB not reachable on 127.0.0.1:27017"))
    else:
        empty = [c for c in COLLECTIONS if counts.get(c, 0) == 0]
        extra = sorted(set(counts) - set(COLLECTIONS))
        checks.append(("Every MongoDB collection in the doc exists and is filled", not empty,
                       f"{len(COLLECTIONS) - len(empty)} of {len(COLLECTIONS)} filled, "
                       f"{sum(counts.get(c, 0) for c in COLLECTIONS):,} documents"
                       + (f"; empty or missing {empty}" if empty else "")))
        checks.append(("No undocumented collections", not extra,
                       "every collection in `jobmarket` is listed" + (f"; not listed: {extra}" if extra else "")))
        unmet = sorted(c for c in facts["dash"] if c not in counts and c not in PENDING)
        pend = sorted(c for c in facts["dash"] if c not in counts and c in PENDING)
        checks.append(("Every collection the dashboard reads is in MongoDB", not unmet,
                       f"{len(facts['dash']) - len(unmet) - len(pend)} of {len(facts['dash'])} present"
                       + (f"; missing {unmet}" if unmet else "")
                       + (f"; known open request: {', '.join(pend)}" if pend else "")))
    return checks, facts


# ---------------------------------------------------------------------------
# The document
# ---------------------------------------------------------------------------

def human(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:,.0f} {unit}" if unit == "B" else f"{n:,.1f} {unit}"
        n /= 1024
    return str(n)


def build_doc(checks, facts, png: bool) -> str:
    L: list[str] = []
    a = L.append
    run = latest_complete_run()
    times = {s["id"]: s["seconds"] for s in run["steps"]} if run else {}
    a("# D18 — Architecture and pipeline documentation (Pragna)\n")
    a(f"Generated {datetime.now():%d %B %Y, %H:%M} by `src/architecture.py`, which draws the diagram and "
      "checks this document against the running cluster.\n")
    a("![Pipeline architecture](architecture/architecture.svg)\n")
    a("*Figure 1: pipeline architecture.* Editable in draw.io: "
      "[`architecture/architecture.drawio`](architecture/architecture.drawio) (open it at "
      "https://app.diagrams.net or in the draw.io desktop app)"
      + ("; PNG for the report: [`architecture/architecture.png`](architecture/architecture.png)" if png else "")
      + ".\n")
    ok = all(c[1] for c in checks)
    a(f"**Checked against the system: {'all' if ok else 'NOT all'} {sum(c[1] for c in checks)} of "
      f"{len(checks)} checks pass.**\n")
    a("| Check | Result | Detail |")
    a("|---|---|---|")
    for name, good, detail in checks:
        a(f"| {name} | {'PASS' if good else '**FAIL**'} | {detail} |")
    a("")

    a("## In one paragraph\n")
    a("A Kaggle dataset of 97,930 Indian job postings is landed in HDFS, cleaned once by a Spark job into a "
      "Parquet table that Hive also describes, and every analysis reads that table: MapReduce counts, Spark SQL "
      "analytics, a Spark ML salary model and a skill co-occurrence graph. Their results go into MongoDB through "
      "the MongoDB Spark connector, and a Streamlit dashboard reads MongoDB. One command, `bash run_pipeline.sh`, "
      "runs it all in order on a single-node Hadoop/YARN cluster on a laptop, checks each stage, and "
      "fingerprints the results so two runs can be compared. Optionally, Kafka feeds new postings to a Spark "
      "Structured Streaming job that cleans and prices them with the same code and the saved model.\n")

    a("## The stages\n")
    a("Each stage is the script that did that day's work, run unchanged by `src/run_pipeline.py`. "
      + (f"Times are from the last complete run, `{run['run']}` ({run['seconds'] / 60:.1f} min in all)." if run else "")
      + "\n")
    a("| # | Day | Stage | Engine | Script | Reads | Writes | Time |")
    a("|---|---|---|---|---|---|---|---:|")
    for i, s in enumerate(pipeline_steps(), 1):
        script, reads, writes = STEP_IO[s["id"]]
        kind = " *(check)*" if s.get("check") else (" *(optional, `--stream`)*" if s.get("optional") else "")
        t = f"{times[s['id']]:.0f} s" if s["id"] in times else "–"
        a(f"| {i} | {s['day']} | {s['what']}{kind} | {s['engine']} | `{script}` | {reads} | {writes} | {t} |")
    a("")
    a("Steps marked *check* only verify and stop the run if anything is wrong, so nothing downstream is built on "
      "bad data. `bash run_pipeline.sh --quick` skips them and the raw-row comparison jobs for a faster demo run; "
      "`--from <step>` resumes after a fix; `--stream` adds the D16 Kafka step.\n")

    a("## Where the data lives\n")
    a("### HDFS\n")
    a("| Path | Day | Holds | Size | Files |")
    a("|---|---|---|---:|---:|")
    for path, day, what in HDFS_PATHS:
        i = facts["hdfs"].get(path)
        a(f"| `{path}` | {day} | {what} | {human(i['bytes']) if i else '–'} | "
          f"{i['files'] if i and i['files'] is not None else '–'} |")
    a("")
    a("Hive: `src/hive_ddl.sql` declares `jobs_raw` and `jobs_clean` as external tables over these folders, and "
      "Preethi's `src/hive_queries.sql` holds the analytics. On this cluster there is no Hive server: the same "
      "SQL runs through Spark SQL (`src/run_queries_local.py`, inside step D9), and `src/parquet_check.py` (D5) "
      "checks the Parquet schema against the Hive DDL column by column, so the tables stay valid for Hive.\n")
    a("### MongoDB `jobmarket` (127.0.0.1:27017)\n")
    counts = facts["mongo"] or {}
    dash = set(facts["dash"])
    a("| Collection | Documents | Day | Written by | Dashboard reads it |")
    a("|---|---:|---|---|---|")
    for c, (day, who) in COLLECTIONS.items():
        a(f"| `{c}` | {counts.get(c, 0):,} | {day} | `{who.split(' ')[0]}`{who[len(who.split(' ')[0]):]} | "
          f"{'yes' if c in dash else ''} |")
    for c, why in PENDING.items():
        a(f"| `{c}` | – | – | **not built yet**: {why} | yes |")
    a("")
    a("Every batch collection is replaced whole on each run (never appended), so a re-run leaves no stale rows; "
      "D9 reads each one back and compares it with its source. The stream collections are upserted by job ID, "
      "so a replayed micro-batch writes nothing twice. The dashboard falls back to the CSVs in "
      "`data/docs/results/` when MongoDB is not running, so it opens on any laptop.\n")

    a("## The cluster\n")
    a("| Component | Version | Role | Address |")
    a("|---|---|---|---|")
    for row in [
        ("HDFS NameNode + DataNode", "Hadoop 3.4.3", "storage, replication 1", "http://localhost:9870"),
        ("YARN ResourceManager + NodeManager", "Hadoop 3.4.3", "runs Spark and MapReduce, 6 GB and 4 vcores",
         "http://localhost:8088"),
        ("MapReduce JobHistory", "Hadoop 3.4.3", "counters of finished MapReduce jobs", "http://localhost:19888"),
        ("Spark", "3.5.10", "on YARN, client mode, 2 executors × 2 cores × 2 GB", "job UI http://localhost:4040"),
        ("Spark History Server", "3.5.10", "Spark UI of finished jobs (D17)", "http://localhost:18080"),
        ("MongoDB", "8.0.38", "serving store for the dashboard, 1 GB cache", "mongodb://localhost:27017"),
        ("MongoDB Spark connector", "10.7.0", "Spark reads and writes MongoDB", "—"),
        ("Kafka (optional)", "3.9.1, KRaft", "new postings for the D16 stream", "127.0.0.1:9092"),
        ("Streamlit", "1.50", "the dashboard (Nishanth)", "http://localhost:8501"),
        ("Java / Python", "Temurin 11 / 3.9", "Hadoop and Spark / PySpark, mappers, dashboard", "—"),
    ]:
        a("| " + " | ".join(row) + " |")
    a("")
    a("Everything is a native install in `~/bigdata` (D1 chose no Docker); `cluster/setup_cluster.sh` installs it "
      "and `cluster/README.md` explains each setting. Memory is shared out on purpose: YARN gets 6 GB, MongoDB's "
      "cache 1 GB, Kafka 512 MB, leaving the rest of the 16 GB for macOS and the Spark driver.\n")

    a("## Running it\n")
    a("```bash")
    a("source cluster/env.sh                  # Java, Hadoop, Spark, MongoDB and Kafka paths")
    a("bash cluster/start_cluster.sh          # HDFS, YARN, history servers, MongoDB, Kafka")
    a("bash run_pipeline.sh                   # everything, with every check (about 26 minutes)")
    a("bash run_pipeline.sh --quick           # without the check-only steps")
    a("bash run_pipeline.sh --stream          # also the D16 Kafka stream")
    a("python3 -m streamlit run src/dashboard/app.py    # http://localhost:8501")
    a("bash cluster/stop_cluster.sh           # stop everything; HDFS and MongoDB data are kept")
    a("```\n")
    a("Each run writes `out/pipeline/run_<timestamp>/`: one log per step, each step's report, and "
      "`summary.json` with timings and a content fingerprint of every result. Re-runs give identical "
      "fingerprints (D10, D17).\n")

    a("## Design decisions\n")
    for title, text in [
        ("One cleaning, one contract.", "Raw text becomes numbers in exactly one place, `clean()` in "
         "`src/clean_jobs_spark.py`. Every batch job reads its Parquet output, and the D16 stream calls the same "
         "function, so a posting means the same thing in Hive, MapReduce, the model, the graph and the dashboard."),
        ("Rules shared across engines.", "The title and city rules live in `src/normalise.py` and the skills "
         "dictionary in `src/skills.py`; the Spark job and the MapReduce mappers import the same files, and D6–D7 "
         "compare every MapReduce count with Spark's count over the same Parquet."),
        ("HDFS for processing, MongoDB for serving.", "HDFS holds every dataset the jobs read and write; "
         "MongoDB holds only the small result collections the dashboard queries, written whole and checked."),
        ("Checks are pipeline steps.", "The D3–D5 audits run inside the pipeline and stop it on a failure, and "
         "each result is fingerprinted, so a change that alters any number shows up."),
        ("Single node, real services.", "HDFS, YARN, MapReduce, Spark and MongoDB run as their real daemons on one "
         "machine, so the code is the code a cluster would run; only replication (1) and sizes differ."),
        ("Tuned where measured.", "D17 tuned partitioning and caching in the stages the Spark event logs showed "
         "were slow, with results identical before and after (`data/docs/d17-performance.md`)."),
    ]:
        a(f"- **{title}** {text}")
    a("")

    a("## Who owns what\n")
    a("| Part | Owner |")
    a("|---|---|")
    a("| Cluster, HDFS, Spark cleaning, MapReduce, ML features and model pipeline, skill pairs and graph export, "
      "MongoDB loading, pipeline, tuning, Kafka stream | Pragna |")
    a("| Parsing rules, skills dictionary, Hive DDL and queries, model choice, graph analysis, report | Preethi |")
    a("| MongoDB collection design, dashboard | Nishanth |")
    a("")
    a("## Hand-off\n")
    a("- **Preethi:** Figure 1 for section 5 of the report: `data/docs/architecture/architecture.png` (or the "
      "SVG). The ASCII block there predates the cluster: the landing path is `/data/jobmarket/landing`, the "
      "MapReduce and Kafka paths are missing, and the skill graph is computed with PageRank in Spark "
      "(`src/skill_graph_export.py`); the diagram shows what runs.")
    a("- **Nishanth:** the collection table above is the full list in MongoDB, with which ones the dashboard reads. "
      + "His two D2 requests are delivered: `skill_city_exp_counts` (D9, checked against `top_skills`) and "
        "`data/samples/salary_predictions_sample.csv` (D13).")
    a("- **D19:** a fresh end-to-end run follows the *Running it* commands above from an empty HDFS and MongoDB.")
    return "\n".join(L) + "\n"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--no-live", action="store_true", help="skip the HDFS and MongoDB checks")
    ap.add_argument("--doc", default=str(DOCS_DIR / "d18-architecture.md"))
    args = ap.parse_args()

    ARCH_DIR.mkdir(parents=True, exist_ok=True)
    svg, drawio, png = ARCH_DIR / "architecture.svg", ARCH_DIR / "architecture.drawio", ARCH_DIR / "architecture.png"
    svg.write_text(render_svg(), encoding="utf-8")
    drawio.write_text(render_drawio(), encoding="utf-8")
    made_png = render_png(svg, png)
    print(f"Wrote {svg.relative_to(REPO_ROOT)}, {drawio.relative_to(REPO_ROOT)}"
          + (f", {png.relative_to(REPO_ROOT)}" if made_png else " (no PNG: qlmanage not available)"))

    checks, facts = live_checks(not args.no_live)
    for name, good, detail in checks:
        print(f"  [{'PASS' if good else 'FAIL'}] {name}: {detail}")
    Path(args.doc).write_text(build_doc(checks, facts, made_png), encoding="utf-8")
    print(f"Wrote {Path(args.doc).relative_to(REPO_ROOT) if Path(args.doc).is_relative_to(REPO_ROOT) else args.doc}")
    return 0 if all(c[1] for c in checks) else 1


if __name__ == "__main__":
    sys.exit(main())
