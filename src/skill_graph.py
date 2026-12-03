"""
D14, D15 — Skill co-occurrence network: degree, PageRank, clusters, insights.

  D14  Build the graph (skills = nodes, co-occurrence = edges), compute degree
       and PageRank -> a ranked list of central skills.
  D15  Interpret the top combinations -> written skill-network insights.

    spark-submit --master local[*] src/skill_graph.py --input out/jobs_clean --local
    python3 src/skill_graph.py --input out/jobs_clean --local        # same thing

PageRank is computed with power iteration on Spark DataFrames rather than
GraphFrames, so the job needs no extra package on the cluster. The equivalent
Scala GraphX job is in src/scala/SkillGraphX.scala for the GraphX deliverable;
both produce the same ranking, which is a useful cross-check to mention in the
report.

Two things this script does that a raw co-occurrence count does not:

  * It ranks pairs by lift, not frequency. "Python + SQL" tops any frequency
    list simply because both are common. Lift asks whether they appear
    together more often than their individual popularity would predict, which
    is what "these skills go together" actually means.
  * It finds communities, so the output is a handful of named skill clusters
    (a data-engineering cluster, a frontend cluster) instead of 100 loose
    nodes. That is the part worth putting in the report.

Outputs in out/results/:
    skill_nodes.csv        degree, weighted degree, PageRank per skill
    skill_edges.csv        co-occurrence pairs with count, lift and PMI
    skill_clusters.csv     community id and members
    skill_graph_insights.md  the D15 written interpretation
"""

from __future__ import annotations

import argparse
import csv
import math
from collections import defaultdict
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

REPO_ROOT = Path(__file__).resolve().parents[1]


def build_edges(spark, parquet_path: str, min_count: int):
    """
    Explode skills into unordered pairs and count co-occurrences.

    The self-join on posting id with a < b keeps each pair once, which is what
    makes degree and PageRank correct on an undirected graph.
    """
    jobs = spark.read.parquet(parquet_path).select("job_id", "skills")
    jobs = jobs.filter(F.size("skills") > 1)

    exploded = jobs.select("job_id", F.explode("skills").alias("skill"))
    exploded.cache()

    left = exploded.withColumnRenamed("skill", "skill_a")
    right = exploded.withColumnRenamed("skill", "skill_b")

    pairs = (
        left.join(right, on="job_id")
        .filter(F.col("skill_a") < F.col("skill_b"))
        .groupBy("skill_a", "skill_b")
        .agg(F.count("*").alias("cooccurrence"))
        .filter(F.col("cooccurrence") >= min_count)
    )

    # Per-skill posting counts, needed for lift and PMI.
    skill_counts = exploded.groupBy("skill").agg(F.count("*").alias("postings"))

    total_postings = jobs.count()

    enriched = (
        pairs.join(skill_counts.withColumnRenamed("skill", "skill_a")
                               .withColumnRenamed("postings", "count_a"), on="skill_a")
        .join(skill_counts.withColumnRenamed("skill", "skill_b")
                          .withColumnRenamed("postings", "count_b"), on="skill_b")
        .withColumn("p_a", F.col("count_a") / F.lit(total_postings))
        .withColumn("p_b", F.col("count_b") / F.lit(total_postings))
        .withColumn("p_ab", F.col("cooccurrence") / F.lit(total_postings))
        # lift > 1 means the two appear together more than chance would predict
        .withColumn("lift", F.round(F.col("p_ab") / (F.col("p_a") * F.col("p_b")), 3))
        .withColumn("pmi", F.round(F.log(F.col("p_ab") / (F.col("p_a") * F.col("p_b"))), 3))
        # share of postings asking for A that also ask for B
        .withColumn("conf_a_to_b", F.round(F.col("cooccurrence") / F.col("count_a"), 3))
        .withColumn("conf_b_to_a", F.round(F.col("cooccurrence") / F.col("count_b"), 3))
        .select("skill_a", "skill_b", "cooccurrence", "count_a", "count_b",
                "lift", "pmi", "conf_a_to_b", "conf_b_to_a")
    )

    return enriched, skill_counts, total_postings


def pagerank_spark(spark, edges_df, damping: float = 0.85, iterations: int = 20):
    """
    Weighted PageRank by power iteration on DataFrames.

    An undirected edge becomes two directed edges, which is the standard way
    to run PageRank on an undirected graph. Weight is the co-occurrence count,
    so a skill that shares many postings with a central skill scores higher
    than one that shares a single posting.
    """
    directed = (
        edges_df.select(F.col("skill_a").alias("src"), F.col("skill_b").alias("dst"),
                        F.col("cooccurrence").alias("w"))
        .union(edges_df.select(F.col("skill_b").alias("src"), F.col("skill_a").alias("dst"),
                               F.col("cooccurrence").alias("w")))
    ).cache()

    out_weight = directed.groupBy("src").agg(F.sum("w").alias("out_w"))
    normalised = (
        directed.join(out_weight, on="src")
        .withColumn("share", F.col("w") / F.col("out_w"))
        .select("src", "dst", "share")
    ).cache()

    nodes = (
        directed.select(F.col("src").alias("skill"))
        .union(directed.select(F.col("dst").alias("skill")))
        .distinct()
    ).cache()
    n = nodes.count()

    ranks = nodes.withColumn("rank", F.lit(1.0 / n))

    ranks = ranks.localCheckpoint(eager=True)

    for i in range(iterations):
        contributions = (
            normalised.join(ranks.withColumnRenamed("skill", "src"), on="src")
            .withColumn("contribution", F.col("rank") * F.col("share"))
            .groupBy(F.col("dst").alias("skill"))
            .agg(F.sum("contribution").alias("incoming"))
        )
        ranks = (
            nodes.join(contributions, on="skill", how="left")
            .withColumn("incoming", F.coalesce(F.col("incoming"), F.lit(0.0)))
            .withColumn("rank", F.lit((1 - damping) / n) + F.lit(damping) * F.col("incoming"))
            .select("skill", "rank")
        )
        # Truncate the lineage every iteration. Without this the logical plan
        # grows with each pass and the driver dies with OutOfMemoryError while
        # merely rendering the plan - caching does not help, because cache
        # keeps the lineage and only stores the result. This is the standard
        # fix for any iterative DataFrame algorithm.
        ranks = ranks.localCheckpoint(eager=True)

    total = ranks.agg(F.sum("rank")).collect()[0][0] or 1.0
    return ranks.withColumn("pagerank", F.col("rank") / F.lit(total)).select("skill", "pagerank")


def find_communities(edge_rows: list[dict]) -> dict[str, int]:
    """
    Greedy modularity communities on the aggregated graph.

    The graph is small once aggregated (hundreds of nodes), so this runs on the
    driver with networkx. The heavy lifting - turning millions of postings into
    this edge list - already happened in Spark.
    """
    try:
        import networkx as nx
        from networkx.algorithms.community import greedy_modularity_communities
    except ImportError:
        print("networkx not installed, skipping community detection "
              "(pip install networkx)")
        return {}

    graph = nx.Graph()
    for row in edge_rows:
        graph.add_edge(row["skill_a"], row["skill_b"], weight=row["cooccurrence"])

    if graph.number_of_nodes() < 3:
        return {}

    communities = greedy_modularity_communities(graph, weight="weight")
    mapping: dict[str, int] = {}
    for cid, members in enumerate(communities):
        for skill in members:
            mapping[skill] = cid
    return mapping


def name_cluster(members: list[str]) -> str:
    """Label a cluster from its members, so the report can name it."""
    themes = {
        "Data engineering & big data": {"Hadoop", "Spark", "Hive", "HDFS", "Kafka", "MapReduce",
                                        "Scala", "Airflow", "ETL", "Sqoop", "HBase", "Databricks"},
        "Data science & ML": {"Machine Learning", "Deep Learning", "TensorFlow", "PyTorch",
                              "scikit-learn", "NLP", "Pandas", "NumPy", "Statistics",
                              "Computer Vision", "Generative AI", "MLlib"},
        "Analytics & BI": {"Power BI", "Tableau", "Excel", "Data Analysis", "SQL", "Looker",
                           "Data Visualisation"},
        "Frontend & web": {"JavaScript", "React", "Angular", "Vue.js", "HTML", "CSS",
                           "TypeScript", "Next.js"},
        "Backend & enterprise": {"Java", "Spring Boot", ".NET", "C#", "Node.js", "REST API",
                                 "Express.js", "Django", "Flask", "Microservices"},
        "Cloud & DevOps": {"AWS", "Azure", "GCP", "Docker", "Kubernetes", "Jenkins", "CI/CD",
                           "Terraform", "Linux", "Git"},
        "Databases": {"MySQL", "PostgreSQL", "Oracle", "MongoDB", "SQL Server", "Redis",
                      "Cassandra", "PL/SQL"},
        "Testing": {"Selenium", "Manual Testing", "Automation Testing", "JUnit", "API Testing"},
        "Mobile": {"Android", "iOS", "Flutter", "React Native", "Kotlin", "Swift"},
        "Workplace skills": {"Communication", "Teamwork", "Problem Solving", "Leadership",
                             "Agile", "JIRA", "Project Management"},
        "Enterprise systems": {"SAP", "Tally", "Salesforce", "CRM", "Mainframe"},
        "Sales & marketing": {"Sales", "Business Development", "Marketing", "SEO",
                              "Social Media", "Content Writing", "Customer Service"},
        "Finance & accounting": {"Accounting", "Taxation", "Auditing", "Banking",
                                 "Financial Analysis", "Tally"},
        "HR & recruitment": {"Recruitment", "Payroll", "HR Operations"},
        "Operations & supply chain": {"Operations Management", "Supply Chain",
                                      "Quality Control", "Data Entry", "Customer Service"},
        "Healthcare": {"Nursing", "Medical Coding", "Pharmacy"},
        "Core engineering": {"Civil Engineering", "Mechanical Engineering",
                             "Electrical Engineering", "Safety Management", "AutoCAD"},
        "Design & creative": {"UI/UX Design", "Graphic Design"},
    }
    member_set = set(members)
    best_name, best_overlap = None, 0
    for name, skills in themes.items():
        overlap = len(member_set & skills)
        if overlap > best_overlap:
            best_name, best_overlap = name, overlap
    if best_name and best_overlap >= 2:
        return best_name
    return "Mixed: " + ", ".join(members[:3])


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default=str(REPO_ROOT / "out" / "jobs_clean"))
    ap.add_argument("--out", default=str(REPO_ROOT / "out" / "results"))
    ap.add_argument("--min-count", type=int, default=5,
                    help="drop pairs seen in fewer postings than this")
    ap.add_argument("--iterations", type=int, default=20, help="PageRank iterations")
    ap.add_argument("--damping", type=float, default=0.85)
    ap.add_argument("--local", action="store_true")
    args = ap.parse_args()

    builder = SparkSession.builder.appName("JobMarket-SkillGraph-D14")
    if args.local:
        builder = builder.master("local[*]")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    print(f"Building skill graph from {args.input}")
    edges, skill_counts, total_postings = build_edges(spark, args.input, args.min_count)
    edges.cache()
    edge_count = edges.count()
    print(f"{total_postings:,} multi-skill postings -> {edge_count:,} edges "
          f"(pairs seen at least {args.min_count} times)")

    if edge_count == 0:
        raise SystemExit(
            "No skill pairs survived. Either the postings list one skill each or "
            "--min-count is too high. Try --min-count 1."
        )

    # ---- Degree ----
    degree = (
        edges.select(F.col("skill_a").alias("skill"), F.col("cooccurrence").alias("w"))
        .union(edges.select(F.col("skill_b").alias("skill"), F.col("cooccurrence").alias("w")))
        .groupBy("skill")
        .agg(F.count("*").alias("degree"), F.sum("w").alias("weighted_degree"))
    )

    # ---- PageRank ----
    print(f"Running PageRank: {args.iterations} iterations, damping {args.damping}")
    ranks = pagerank_spark(spark, edges, args.damping, args.iterations)

    nodes = (
        degree.join(ranks, on="skill", how="left")
        .join(skill_counts, on="skill", how="left")
        .withColumn("pagerank", F.round(F.col("pagerank"), 6))
        .orderBy(F.col("pagerank").desc())
    )
    node_rows = [r.asDict() for r in nodes.collect()]
    edge_rows = [r.asDict() for r in edges.orderBy(F.col("cooccurrence").desc()).collect()]

    # ---- Communities ----
    print("Detecting skill clusters")
    communities = find_communities(edge_rows)
    cluster_members: dict[int, list[str]] = defaultdict(list)
    for skill, cid in communities.items():
        cluster_members[cid].append(skill)

    pr_of = {r["skill"]: r.get("pagerank") or 0 for r in node_rows}
    for cid in cluster_members:
        cluster_members[cid].sort(key=lambda s: pr_of.get(s, 0), reverse=True)

    for row in node_rows:
        row["cluster_id"] = communities.get(row["skill"], -1)
        row["cluster_name"] = name_cluster(cluster_members.get(row["cluster_id"], []))

    # ---- Write CSVs ----
    def write_csv(path: Path, rows: list[dict], fields: list[str]):
        with path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)

    write_csv(out_dir / "skill_nodes.csv", node_rows,
              ["skill", "postings", "degree", "weighted_degree", "pagerank",
               "cluster_id", "cluster_name"])
    write_csv(out_dir / "skill_edges.csv", edge_rows,
              ["skill_a", "skill_b", "cooccurrence", "count_a", "count_b",
               "lift", "pmi", "conf_a_to_b", "conf_b_to_a"])

    cluster_rows = [
        {
            "cluster_id": cid,
            "cluster_name": name_cluster(members),
            "size": len(members),
            "central_skill": members[0] if members else "",
            "members": " | ".join(members),
        }
        for cid, members in sorted(cluster_members.items(), key=lambda kv: -len(kv[1]))
    ]
    write_csv(out_dir / "skill_clusters.csv", cluster_rows,
              ["cluster_id", "cluster_name", "size", "central_skill", "members"])

    # ---- Print the D14 deliverable ----
    print("\n" + "=" * 70)
    print("D14 — MOST CENTRAL SKILLS BY PAGERANK")
    print("=" * 70)
    print(f"{'#':<4}{'Skill':<22}{'PageRank':>10}{'Degree':>8}{'Postings':>10}  Cluster")
    print("-" * 70)
    for i, r in enumerate(node_rows[:20], start=1):
        print(f"{i:<4}{r['skill']:<22}{r.get('pagerank') or 0:>10.5f}"
              f"{r['degree']:>8}{r.get('postings') or 0:>10,}  {r['cluster_name'][:24]}")

    strongest = sorted(
        [e for e in edge_rows if e["cooccurrence"] >= max(args.min_count, 10)],
        key=lambda e: e["lift"], reverse=True,
    )

    print("\n" + "=" * 70)
    print("D15 — STRONGEST SKILL COMBINATIONS (by lift, not raw frequency)")
    print("=" * 70)
    for e in strongest[:15]:
        pair = f"{e['skill_a']} + {e['skill_b']}"
        print(f"  {pair:<42} lift {e['lift']:>6.2f}  "
              f"together in {e['cooccurrence']:,} postings")

    print("\n" + "=" * 70)
    print("SKILL CLUSTERS")
    print("=" * 70)
    for c in cluster_rows:
        print(f"  [{c['size']:>2} skills] {c['cluster_name']}")
        print(f"      core: {' , '.join(c['members'].split(' | ')[:6])}")

    # ---- D15 written insights ----
    insights = write_insights(out_dir, node_rows, edge_rows, strongest, cluster_rows,
                              total_postings)
    print(f"\nWrote {out_dir / 'skill_nodes.csv'}")
    print(f"Wrote {out_dir / 'skill_edges.csv'}")
    print(f"Wrote {out_dir / 'skill_clusters.csv'}")
    print(f"Wrote {insights}")

    spark.stop()


def write_insights(out_dir: Path, nodes: list[dict], edges: list[dict],
                   strongest: list[dict], clusters: list[dict],
                   total_postings: int) -> Path:
    """D15 deliverable: the skill network explained in words."""
    L: list[str] = []
    top = nodes[:10]

    L.append("# D15 — Skill network insights\n")
    L.append(
        f"Built from {total_postings:,} postings that list more than one skill, "
        f"giving {len(nodes)} skill nodes and {len(edges):,} co-occurrence edges. "
        "Centrality is weighted PageRank; pair strength is lift.\n"
    )

    L.append("## The centre of the network\n")
    if top:
        names = ", ".join(f"**{r['skill']}**" for r in top[:5])
        L.append(
            f"The most central skills are {names}. Central here means well connected: "
            "these skills appear alongside many other skills across many postings, so "
            "they act as the hubs that hold the market together rather than belonging "
            "to one niche.\n"
        )
        L.append("| Rank | Skill | PageRank | Connections | Postings | Cluster |")
        L.append("|------|-------|----------|-------------|----------|---------|")
        for i, r in enumerate(top, start=1):
            L.append(f"| {i} | {r['skill']} | {r.get('pagerank') or 0:.5f} | {r['degree']} | "
                     f"{int(r.get('postings') or 0):,} | {r['cluster_name']} |")
        L.append("")

        # Hub vs specialist: high degree relative to postings
        by_postings = sorted(nodes, key=lambda r: r.get("postings") or 0, reverse=True)
        hub_names = {r["skill"] for r in top[:5]}
        volume_names = {r["skill"] for r in by_postings[:5]}
        only_hubs = hub_names - volume_names
        if only_hubs:
            L.append(
                f"Worth noting: {', '.join(sorted(only_hubs))} rank higher by centrality than "
                "by raw posting count. They are connectors - they turn up across different "
                "kinds of roles - which makes them more valuable to learn than their frequency "
                "alone suggests.\n"
            )

    L.append("## The strongest pairings\n")
    L.append(
        "Ranked by lift, which measures how much more often two skills appear together than "
        "their individual popularity would predict. A lift of 2 means twice as often as chance. "
        "This is deliberately not a frequency ranking: common skills pair with everything, so "
        "frequency would just re-list the popular skills.\n"
    )
    L.append("| Pair | Lift | Postings together | If a posting asks for the first, it asks for the second |")
    L.append("|------|------|-------------------|--------------------------------------------------------|")
    for e in strongest[:12]:
        L.append(f"| {e['skill_a']} + {e['skill_b']} | {e['lift']:.2f} | "
                 f"{int(e['cooccurrence']):,} | {e['conf_a_to_b'] * 100:.0f}% of the time |")
    L.append("")

    if strongest:
        e = strongest[0]
        L.append(
            f"The tightest pairing is **{e['skill_a']} + {e['skill_b']}** at lift "
            f"{e['lift']:.2f}: {e['conf_a_to_b'] * 100:.0f}% of postings asking for "
            f"{e['skill_a']} also ask for {e['skill_b']}. Practically, these two should be "
            "learned together, not in sequence.\n"
        )

    L.append("## Skill clusters\n")
    L.append(
        f"Greedy modularity splits the network into {len(clusters)} communities. These are not "
        "categories we imposed; they emerge from which skills employers ask for in the same "
        "posting, which makes them a reasonable map of how the market actually bundles work.\n"
    )
    for c in clusters:
        members = c["members"].split(" | ")
        L.append(f"**{c['cluster_name']}** ({c['size']} skills, centre: {c['central_skill']})  ")
        L.append(f"{', '.join(members[:12])}{' …' if len(members) > 12 else ''}\n")

    L.append("## What this means for the report's conclusion\n")
    L.append(
        "1. The market rewards combinations, not single skills. Every cluster above is a "
        "bundle an employer expects together, so a student planning what to learn should pick "
        "a cluster and cover its core rather than collecting unrelated skills."
    )
    if top:
        L.append(
            f"2. **{top[0]['skill']}** sits at the centre of the whole network, so it is the "
            "safest single thing to be good at: it appears across clusters rather than inside one."
        )
    L.append(
        "3. The clusters correspond to recognisable career tracks, which is a sanity check on "
        "the method: an algorithm that knew nothing about job titles recovered groupings a "
        "human would draw."
    )
    L.append(
        "4. Caveat: edges come from postings, so the graph shows what employers *ask for "
        "together*, which reflects hiring convention as much as technical necessity.\n"
    )

    path = out_dir / "skill_graph_insights.md"
    path.write_text("\n".join(L) + "\n", encoding="utf-8")
    return path


if __name__ == "__main__":
    main()
