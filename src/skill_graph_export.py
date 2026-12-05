"""
D15 — Export the skill graph's nodes and edges, with scores, to MongoDB.

    source cluster/env.sh && bash cluster/start_cluster.sh
    spark-submit --jars "$MONGO_SPARK_JARS" src/skill_graph_export.py

Builds the skill network from the D14 pairs in HDFS and writes it to MongoDB for the
dashboard's network tab:

  * edges   the D14 pairs seen in >= 5 postings, with count, lift, PMI and confidence
  * nodes   every skill on those edges: postings, degree, weighted degree, PageRank, cluster
  * clusters  communities of skills that are asked for together

The scores are Preethi's (src/skill_graph.py): weighted PageRank by power iteration on
Spark DataFrames (pagerank_spark), greedy-modularity clusters with networkx
(find_communities) and her cluster names (name_cluster). This job runs them on the D14
table on YARN instead of re-deriving the pairs from the postings, checks them, and loads
the result. Collection names and columns are the ones src/dashboard/app.py reads.

Writes:
  * MongoDB `jobmarket`: skill_nodes, skill_edges, skill_clusters, graph_run
  * /user/hive/warehouse/skill_nodes, /user/hive/warehouse/skill_clusters   Parquet, for Hive
  * out/graph/*.csv and data/docs/results/skill_{nodes,edges,clusters}.csv
  * data/docs/d15-graph-export.md
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from config import DOCS_DIR, OUT_DIR, REPO_ROOT
from skill_graph import find_communities, name_cluster, pagerank_spark

PAIRS = "/user/hive/warehouse/skill_pairs"          # D14
HDFS_NODES = "/user/hive/warehouse/skill_nodes"
HDFS_CLUSTERS = "/user/hive/warehouse/skill_clusters"
DB = "jobmarket"
MIN_COUNT = 5
DAMPING, ITERATIONS = 0.85, 20                       # skill_graph.py's defaults

NODE_COLS = ["skill", "postings", "degree", "weighted_degree", "pagerank", "cluster_id", "cluster_name"]
EDGE_COLS = ["skill_a", "skill_b", "cooccurrence", "count_a", "count_b",
             "lift", "pmi", "conf_a_to_b", "conf_b_to_a"]
CLUSTER_COLS = ["cluster_id", "cluster_name", "size", "central_skill", "members"]


def python_pagerank(edges: list[dict], damping: float, iterations: int) -> dict[str, float]:
    """pagerank_spark's algorithm in plain Python, as an independent check."""
    out_w: dict[str, float] = defaultdict(float)
    links: dict[str, list[tuple[str, float]]] = defaultdict(list)
    for e in edges:
        for s, d in ((e["skill_a"], e["skill_b"]), (e["skill_b"], e["skill_a"])):
            out_w[s] += e["cooccurrence"]
            links[s].append((d, e["cooccurrence"]))
    nodes = sorted(out_w)
    n = len(nodes)
    rank = {v: 1.0 / n for v in nodes}
    for _ in range(iterations):
        incoming: dict[str, float] = defaultdict(float)
        for s in nodes:
            for d, w in links[s]:
                incoming[d] += rank[s] * w / out_w[s]
        rank = {v: (1 - damping) / n + damping * incoming[v] for v in nodes}
    total = sum(rank.values())
    return {v: r / total for v, r in rank.items()}


def write_csv(path: Path, rows: list[dict], cols: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=cols, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def read_csv(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with open(path, encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--pairs", default=f"hdfs://{PAIRS}")
    ap.add_argument("--min-count", type=int, default=MIN_COUNT)
    ap.add_argument("--uri", default=os.environ.get("MONGO_URI", "mongodb://localhost:27017"))
    ap.add_argument("--docs-results", default=str(DOCS_DIR / "results"),
                    help="folder for the committed skill_{nodes,edges,clusters}.csv")
    ap.add_argument("--doc", default=str(DOCS_DIR / "d15-graph-export.md"))
    args = ap.parse_args()

    # Preethi's committed graph, read before anything is rewritten, to compare with.
    committed_dir = DOCS_DIR / "results"
    before = {k: read_csv(committed_dir / f"skill_{k}.csv") for k in ("nodes", "edges", "clusters")}

    t0 = time.time()
    spark = (SparkSession.builder.appName("d15-graph-export")
             .config("spark.mongodb.write.connection.uri", args.uri)
             .config("spark.mongodb.read.connection.uri", args.uri).getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext
    jvm = sc._jvm
    run = {"app_id": sc.applicationId, "master": sc.master, "spark": spark.version}

    # ---- Edges: the D14 pairs that make the graph ----
    pairs = spark.read.parquet(args.pairs)
    n_pairs_all = pairs.count()
    edges = (pairs.filter(F.col("cooccurrence") >= args.min_count).select(*EDGE_COLS)
                  .orderBy(F.desc("cooccurrence"), "skill_a", "skill_b").cache())
    edge_rows = [r.asDict() for r in edges.collect()]
    n_edges = len(edge_rows)

    # ---- Degree and PageRank in Spark ----
    t = time.time()
    ends = (edges.select(F.col("skill_a").alias("skill"), F.col("count_a").alias("postings"), "cooccurrence")
            .unionByName(edges.select(F.col("skill_b").alias("skill"), F.col("count_b").alias("postings"),
                                      "cooccurrence")))
    degree = ends.groupBy("skill").agg(F.first("postings").alias("postings"),
                                       F.count(F.lit(1)).alias("degree"),
                                       F.sum("cooccurrence").alias("weighted_degree"))
    ranks = pagerank_spark(spark, edges, DAMPING, ITERATIONS)
    raw_pr = {r.skill: r.pagerank for r in ranks.collect()}
    node_rows = [r.asDict() for r in degree.collect()]
    run["score_seconds"] = time.time() - t
    distinct_ends = ends.select("skill").distinct().count()

    # ---- Clusters on the driver (networkx), from a fixed edge order ----
    t = time.time()
    communities = find_communities(edge_rows)
    run["cluster_seconds"] = time.time() - t
    members: dict[int, list[str]] = defaultdict(list)
    for skill, cid in communities.items():
        members[cid].append(skill)
    for row in node_rows:
        row["pagerank"] = round(raw_pr[row["skill"]], 6)
    pr = {r["skill"]: r["pagerank"] for r in node_rows}
    for cid in members:
        members[cid].sort(key=lambda s: (-pr[s], s))
    for row in node_rows:
        row["cluster_id"] = communities.get(row["skill"], -1)
        row["cluster_name"] = name_cluster(members.get(row["cluster_id"], []))
    node_rows.sort(key=lambda r: (-r["pagerank"], r["skill"]))
    cluster_rows = [{"cluster_id": cid, "cluster_name": name_cluster(m), "size": len(m),
                     "central_skill": m[0], "members": " | ".join(m)}
                    for cid, m in sorted(members.items(), key=lambda kv: (-len(kv[1]), kv[0]))]

    import networkx as nx
    graph = nx.Graph()
    for e in edge_rows:
        graph.add_edge(e["skill_a"], e["skill_b"], weight=e["cooccurrence"])
    modularity = nx.community.modularity(graph, [set(m) for m in members.values()], weight="weight")
    try:  # networkx's own pure-Python PageRank: nx.pagerank itself needs scipy
        from networkx.algorithms.link_analysis.pagerank_alg import _pagerank_python as nx_pagerank
    except ImportError:
        nx_pagerank = nx.pagerank
    nx_pr = nx_pagerank(graph, alpha=DAMPING, weight="weight", tol=1e-12, max_iter=1000)

    # ---- Write: HDFS for Hive, MongoDB for the dashboard ----
    loaded_at = datetime.now(timezone.utc).replace(microsecond=0)
    nodes_df = spark.createDataFrame(node_rows, schema=(
        "skill STRING, postings LONG, degree LONG, weighted_degree LONG, pagerank DOUBLE, "
        "cluster_id INT, cluster_name STRING")).select(*NODE_COLS)
    clusters_df = spark.createDataFrame(cluster_rows, schema=(
        "cluster_id INT, cluster_name STRING, size INT, central_skill STRING, members STRING")).select(*CLUSTER_COLS)
    nodes_df.coalesce(1).write.mode("overwrite").parquet(f"hdfs://{HDFS_NODES}")
    clusters_df.coalesce(1).write.mode("overwrite").parquet(f"hdfs://{HDFS_CLUSTERS}")

    t = time.time()
    frames = {"skill_nodes": nodes_df, "skill_edges": edges, "skill_clusters": clusters_df}
    for name, df in frames.items():
        # One writer, in rank order: the dashboard lists documents in stored order (D10 finding).
        (df.coalesce(1).withColumn("_loaded_at", F.lit(loaded_at).cast("timestamp"))
           .write.format("mongodb").mode("overwrite").option("database", DB)
           .option("collection", name).save())
    run["mongo_seconds"] = time.time() - t

    Document = jvm.org.bson.Document
    unique = jvm.com.mongodb.client.model.IndexOptions().unique(True)
    client = jvm.com.mongodb.client.MongoClients.create(args.uri)
    db = client.getDatabase(DB)
    nodes_c, edges_c = db.getCollection("skill_nodes"), db.getCollection("skill_edges")
    nodes_c.createIndex(Document("skill", 1), unique)
    nodes_c.createIndex(Document("pagerank", -1))
    nodes_c.createIndex(Document("cluster_id", 1))
    edges_c.createIndex(Document.parse('{"skill_a": 1, "skill_b": 1}'), unique)
    edges_c.createIndex(Document("skill_b", 1))           # a skill's partners: skill_a OR skill_b
    edges_c.createIndex(Document("cooccurrence", -1))
    edges_c.createIndex(Document("lift", -1))
    db.getCollection("skill_clusters").createIndex(Document("cluster_id", 1), unique)
    graph_run = {"_id": "latest", "source": PAIRS, "min_count": args.min_count,
                 "nodes": len(node_rows), "edges": n_edges, "clusters": len(cluster_rows),
                 "pagerank": {"damping": DAMPING, "iterations": ITERATIONS, "weight": "cooccurrence"},
                 "clustering": "greedy modularity (networkx), weight = cooccurrence",
                 "modularity": round(modularity, 4), "spark_app": run["app_id"],
                 "loaded_at": {"$date": loaded_at.isoformat().replace("+00:00", "Z")}}
    gr = db.getCollection("graph_run")
    gr.drop()
    gr.insertOne(Document.parse(json.dumps(graph_run)))
    index_names = {name: [json.loads(i.toJson())["name"] for i in db.getCollection(name).listIndexes()
                          .into(jvm.java.util.ArrayList())] for name in frames}
    client.close()

    def back(name: str, cols: list[str]) -> list[dict]:
        df = spark.read.format("mongodb").option("database", DB).option("collection", name).load()
        return [r.asDict() for r in df.select(*cols).collect()]
    back_rows = {"skill_nodes": back("skill_nodes", NODE_COLS), "skill_edges": back("skill_edges", EDGE_COLS),
                 "skill_clusters": back("skill_clusters", CLUSTER_COLS)}
    spark.stop()

    # ---- What the dashboard sees: its own query, through pymongo ----
    try:
        import pymongo
        mdb = pymongo.MongoClient(args.uri, serverSelectionTimeoutMS=3000)[DB]
        dash = {n: list(mdb[n].find({}, {"_id": 0, "_loaded_at": 0})) for n in frames}
        dash_first = dash["skill_nodes"][0]["skill"] if dash["skill_nodes"] else None
    except Exception as exc:      # pymongo missing: the check says so
        dash, dash_first = {}, f"pymongo unavailable: {exc}"
    run["seconds"] = time.time() - t0

    # ---- Files ----
    out_dir = OUT_DIR / "graph"
    for d in (out_dir, Path(args.docs_results)):
        write_csv(d / "skill_nodes.csv", node_rows, NODE_COLS)
        write_csv(d / "skill_edges.csv", edge_rows, EDGE_COLS)
        write_csv(d / "skill_clusters.csv", cluster_rows, CLUSTER_COLS)

    # ---- Checks ----
    py_pr = python_pagerank(edge_rows, DAMPING, ITERATIONS)
    pr_gap = max(abs(py_pr[s] - raw_pr[s]) for s in py_pr)
    top_ours = [r["skill"] for r in node_rows[:10]]
    top_nx = sorted(nx_pr, key=lambda s: -nx_pr[s])[:10]
    nx_gap = max(abs(nx_pr[s] - raw_pr[s]) for s in nx_pr)
    in_cluster = sum(len(m) for m in members.values())

    def same(a: list[dict], b: list[dict], key, cols) -> list:
        ka = {key(r): r for r in a}
        kb = {key(r): r for r in b}
        return [k for k in set(ka) | set(kb) if k not in ka or k not in kb
                or any(str(ka[k][c]) != str(kb[k][c]) for c in cols)]
    mongo_diff = {
        "skill_nodes": same(node_rows, back_rows["skill_nodes"], lambda r: r["skill"], NODE_COLS),
        "skill_edges": same(edge_rows, back_rows["skill_edges"], lambda r: (r["skill_a"], r["skill_b"]), EDGE_COLS),
        "skill_clusters": same(cluster_rows, back_rows["skill_clusters"], lambda r: r["cluster_id"], CLUSTER_COLS),
    }
    hers = {
        "nodes": same(node_rows, before["nodes"], lambda r: r["skill"],
                      ["postings", "degree", "weighted_degree", "cluster_name"]),
        "pagerank": [r["skill"] for r in before["nodes"]
                     if abs(float(r["pagerank"]) - pr.get(r["skill"], -1)) > 1.5e-6],
        "edges": same(edge_rows, before["edges"], lambda r: (r["skill_a"], r["skill_b"]), EDGE_COLS),
        "clusters": sorted({frozenset(r["members"].split(" | ")) for r in before["clusters"]}, key=len)
                    != sorted({frozenset(m) for m in members.values()}, key=len),
    }
    dash_ok = (bool(dash) and all(len(dash[n]) == len(rows) for n, rows in
                                  (("skill_nodes", node_rows), ("skill_edges", edge_rows),
                                   ("skill_clusters", cluster_rows)))
               and dash_first == node_rows[0]["skill"]
               and all(c in dash["skill_nodes"][0] for c in ["skill", "pagerank", "degree", "postings", "cluster_name"])
               and all(c in dash["skill_edges"][0] for c in ["skill_a", "skill_b", "cooccurrence", "lift", "conf_a_to_b"])
               and all(c in dash["skill_clusters"][0] for c in ["cluster_name", "size", "members"]))

    checks = [
        ("The graph is the D14 pairs", n_edges > 0 and distinct_ends == len(node_rows)
         and sum(r["degree"] for r in node_rows) == 2 * n_edges
         and sum(r["weighted_degree"] for r in node_rows) == 2 * sum(e["cooccurrence"] for e in edge_rows),
         f"{n_edges:,} of the {n_pairs_all:,} pairs in `{PAIRS}` (≥ {args.min_count} postings) → "
         f"{len(node_rows)} skills; degrees add up to twice the edges"),
        ("PageRank matches plain Python", pr_gap < 1e-9 and abs(sum(raw_pr.values()) - 1) < 1e-9,
         f"the same {ITERATIONS} weighted iterations in plain Python: largest gap {pr_gap:.1e}; scores sum to 1"),
        ("PageRank has converged", top_ours == top_nx and nx_gap < 1e-4,
         f"networkx's PageRank run to 1e-12: same top 10 in the same order, largest gap {nx_gap:.1e}"),
        ("Every skill is in one cluster", in_cluster == len(node_rows) and modularity > 0.3,
         f"{len(cluster_rows)} clusters cover all {len(node_rows)} skills; modularity {modularity:.3f} "
         "(above 0.3 is clear community structure)"),
        ("Same graph as Preethi's committed CSVs",
         before["nodes"] and not hers["nodes"] and not hers["pagerank"] and not hers["edges"] and not hers["clusters"],
         f"{len(before['edges']):,} edges, {len(before['nodes'])} nodes and {len(before['clusters'])} clusters in "
         "`data/docs/results/` identical; PageRank equal to 6 decimals"
         if before["nodes"] and not any(hers.values()) else
         f"differ: nodes {hers['nodes'][:3]}, PageRank {hers['pagerank'][:3]}, edges {hers['edges'][:3]}, "
         f"clusters {'differ' if hers['clusters'] else 'same'}"),
        ("MongoDB holds exactly this graph", not any(mongo_diff.values()),
         "; ".join(f"`{n}` {len(back_rows[n]):,}" for n in frames) + " documents, every field equal to Spark's; "
         "unique indexes on skill and (skill_a, skill_b)"
         if not any(mongo_diff.values()) else str({k: v[:3] for k, v in mongo_diff.items() if v})),
        ("The dashboard's query gets it, in rank order", dash_ok,
         f"`find()` as src/dashboard/app.py runs it: {len(dash.get('skill_nodes', []))} nodes, first "
         f"{dash_first}; every column the network tab uses is there"),
    ]
    for name, ok, detail in checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {detail}")
    ok = all(c[1] for c in checks)

    facts = dict(nodes=node_rows, edges=edge_rows, clusters=cluster_rows, modularity=modularity,
                 n_pairs_all=n_pairs_all, min_count=args.min_count, indexes=index_names,
                 nx_gap=nx_gap, graph_run=graph_run)
    Path(args.doc).write_text(build_doc(facts, checks, ok, run), encoding="utf-8")
    print(f"\nD15 {'DONE' if ok else 'FAILED'}: {len(node_rows)} skills, {n_edges:,} edges, "
          f"{len(cluster_rows)} clusters in MongoDB; report {args.doc}")
    return 0 if ok else 1


def build_doc(f, checks, ok, run) -> str:
    L: list[str] = []
    a = L.append
    nodes, edges, clusters = f["nodes"], f["edges"], f["clusters"]
    by_postings = {r["skill"]: i for i, r in enumerate(sorted(nodes, key=lambda r: (-r["postings"], r["skill"])), 1)}

    a("# D15 — Skill graph in MongoDB (Pragna)\n")
    a(f"Generated {datetime.now():%d %B %Y, %H:%M} by `src/skill_graph_export.py`. "
      f"Status: **{'done' if ok else 'FAILED'}**, {sum(c[1] for c in checks)}/{len(checks)} checks passed.\n")
    a("The skill network's nodes and edges, with their scores, are in MongoDB, and the dashboard's "
      "**Skill network** tab reads them. With this, the D15 milestone is met: analytics, salary "
      "prediction and the skill network are all on the dashboard from MongoDB.\n")

    a("## The run\n")
    a("| | |")
    a("|---|---|")
    a(f"| Spark | {run['spark']} on `{run['master']}`, application `{run['app_id']}` |")
    a(f"| Input | D14 pairs `{PAIRS}`: {f['n_pairs_all']:,} pairs, {len(edges):,} seen in ≥ {f['min_count']} postings |")
    a(f"| Graph | **{len(nodes)} skills, {len(edges):,} edges, {len(clusters)} clusters**, modularity "
      f"{f['modularity']:.3f} |")
    a(f"| Scores | degree and weighted PageRank ({ITERATIONS} iterations, damping {DAMPING}) in Spark: "
      f"{run['score_seconds']:.1f} s; clusters with networkx on the driver: {run['cluster_seconds']:.1f} s |")
    a(f"| MongoDB | `skill_nodes`, `skill_edges`, `skill_clusters`, `graph_run` in `{DB}`, "
      f"{run['mongo_seconds']:.1f} s with the Spark connector |")
    a(f"| Time | {run['seconds']:.0f} s in total |")
    a("")

    a("## What each score means\n")
    a("| Field | Meaning |")
    a("|---|---|")
    a("| `postings` | postings asking for the skill (among those with 2+ skills, as in D14) |")
    a("| `degree` | how many other skills it is paired with in ≥ 5 postings |")
    a("| `weighted_degree` | the sum of those pair counts: its total co-occurrences |")
    a("| `pagerank` | share of a random walk that moves along edges in proportion to their counts. High when a "
      "skill is paired, often, with skills that are themselves central. All the skills' scores add up to 1 |")
    a("| `cluster_id`, `cluster_name` | its community: skills more connected to each other than to the rest |")
    a("| edge `lift`, `pmi`, `conf_a_to_b` | from D14: together vs. chance, and the share of A's postings that also ask for B |")
    a("")

    a("## Checks\n")
    a("| Check | Result | Detail |")
    a("|---|---|---|")
    for name, good, detail in checks:
        a(f"| {name} | {'PASS' if good else '**FAIL**'} | {detail} |")
    a("")

    a("## The most central skills\n")
    a("| # | Skill | PageRank | Connections | Postings | Rank by postings | Cluster |")
    a("|---|---|---|---|---|---|---|")
    for i, r in enumerate(nodes[:15], 1):
        a(f"| {i} | {r['skill']} | {r['pagerank']:.4f} | {r['degree']} | {r['postings']:,} | "
          f"{by_postings[r['skill']]} | {r['cluster_name']} |")
    a("")
    top_pr = nodes[0]
    most_conn = max(nodes, key=lambda r: (r["degree"], -by_postings[r["skill"]]))
    if most_conn is top_pr:
        a(f"**{top_pr['skill']}** is the centre of the network: the highest PageRank and the most "
          f"connections, paired with {top_pr['degree']} of the {len(nodes) - 1} other skills, though "
          f"only #{by_postings[top_pr['skill']]} by postings.\n")
    else:
        a(f"**{top_pr['skill']}** is the centre of the network; **{most_conn['skill']}** has the most "
          f"connections ({most_conn['degree']} of the {len(nodes) - 1} other skills).\n")
    risers = sorted(((by_postings[r["skill"]] - i, i, r) for i, r in enumerate(nodes[:15], 1)
                     if by_postings[r["skill"]] - i >= 5), key=lambda t: (-t[0], t[1]))[:5]
    if risers:
        a("**Connectors** rank far higher by PageRank than by postings: "
          + ", ".join(f"{r['skill']} (#{i} vs #{by_postings[r['skill']]})" for _, i, r in risers)
          + ". They are paired with many different skills, so they carry over between kinds of job.\n")

    a("## Clusters\n")
    a("| Cluster | Skills | Centre | Core members (by PageRank) |")
    a("|---|---|---|---|")
    for c in clusters:
        m = c["members"].split(" | ")
        a(f"| {c['cluster_name']} | {c['size']} | {c['central_skill']} | {', '.join(m[:10])}{' …' if len(m) > 10 else ''} |")
    a("")
    big = clusters[0] if clusters else None
    if big and big["size"] > len(nodes) / 2:
        a(f"The largest cluster holds {big['size']} of the {len(nodes)} skills: most of software and IT, "
          f"from {', '.join(big['members'].split(' | ')[:4])} to the frontend and cloud skills. Greedy "
          "modularity keeps merging groups for as long as that raises modularity, so backend, "
          "frontend and cloud, which share many postings, end up as one community. Its name, "
          f"*{big['cluster_name']}*, comes from `name_cluster` "
          "(the theme with the most members in it) and undersells it: **\"Software & IT\"** would "
          "describe it better. The name is Preethi's to choose; it is one line in `skill_graph.py`.\n")

    a("## MongoDB collections\n")
    a("| Collection | Documents | One document is | Indexes | Read by |")
    a("|---|---|---|---|---|")
    ix = f["indexes"]
    def idx(name): return ", ".join(f"`{i}`" for i in ix.get(name, []) if i != "_id_")
    a(f"| `skill_nodes` | {len(nodes)} | a skill and its scores, stored by PageRank | {idx('skill_nodes')} | "
      "network tab: central skills chart and table |")
    a(f"| `skill_edges` | {len(edges):,} | a pair and its scores, stored by count | {idx('skill_edges')} | "
      "network tab: strongest pairings |")
    a(f"| `skill_clusters` | {len(clusters)} | a cluster, its centre and members | {idx('skill_clusters')} | "
      "network tab: clusters |")
    a("| `graph_run` | 1 | how the graph was built: source, cut, PageRank settings, modularity | — | the report |")
    a("")
    a("Example node:\n")
    a("```json")
    a(json.dumps({k: nodes[0][k] for k in NODE_COLS}, indent=2))
    a("```\n")
    a("A skill's partners in one query (both index-backed): "
      "`db.skill_edges.find({$or: [{skill_a: \"Python\"}, {skill_b: \"Python\"}]}).sort({cooccurrence: -1})`.\n")

    a("## Reproduce\n")
    a("```bash")
    a("source cluster/env.sh && bash cluster/start_cluster.sh")
    a("spark-submit src/skill_pairs_spark.py                                  # D14")
    a('spark-submit --jars "$MONGO_SPARK_JARS" src/skill_graph_export.py      # D15')
    a("```\n")
    a("Needs `networkx` on the driver (`pip3 install --user networkx`), as `skill_graph.py` does.\n")

    a("## Hand-off\n")
    a("- **Nishanth (dashboard):** the network tab now reads `skill_nodes`, `skill_edges` and "
      "`skill_clusters` from MongoDB; no change to `app.py` was needed. Its \"No graph results\" hint "
      "still names `skill_graph.py`; this job is what fills the collections now.")
    a("- **Preethi (report):** the scores are her `skill_graph.py` functions on the D14 table, "
      "checked against plain Python and networkx, so her insights stand. Hive can read the nodes:")
    a("")
    a("```sql")
    a("CREATE EXTERNAL TABLE IF NOT EXISTS skill_nodes (")
    a("  skill STRING, postings BIGINT, degree BIGINT, weighted_degree BIGINT, pagerank DOUBLE,")
    a("  cluster_id INT, cluster_name STRING)")
    a(f"STORED AS PARQUET LOCATION '{HDFS_NODES}';")
    a("```")
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    sys.exit(main())
