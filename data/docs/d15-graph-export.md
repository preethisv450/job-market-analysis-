# D15 — Skill graph in MongoDB (Pragna)

Generated 05 December 2026, 11:42 by `src/skill_graph_export.py`. Status: **done**, 7/7 checks passed.

The skill network's nodes and edges, with their scores, are in MongoDB, and the dashboard's **Skill network** tab reads them. With this, the D15 milestone is met: analytics, salary prediction and the skill network are all on the dashboard from MongoDB.

## The run

| | |
|---|---|
| Spark | 3.5.10 on `yarn`, application `application_1796410176245_0056` |
| Input | D14 pairs `/user/hive/warehouse/skill_pairs`: 5,509 pairs, 3,135 seen in ≥ 5 postings |
| Graph | **137 skills, 3,135 edges, 3 clusters**, modularity 0.400 |
| Scores | degree and weighted PageRank (20 iterations, damping 0.85) in Spark: 14.2 s; clusters with networkx on the driver: 0.4 s |
| MongoDB | `skill_nodes`, `skill_edges`, `skill_clusters`, `graph_run` in `jobmarket`, 24.8 s with the Spark connector |
| Time | 93 s in total |

## What each score means

| Field | Meaning |
|---|---|
| `postings` | postings asking for the skill (among those with 2+ skills, as in D14) |
| `degree` | how many other skills it is paired with in ≥ 5 postings |
| `weighted_degree` | the sum of those pair counts: its total co-occurrences |
| `pagerank` | share of a random walk that moves along edges in proportion to their counts. High when a skill is paired, often, with skills that are themselves central. All the skills' scores add up to 1 |
| `cluster_id`, `cluster_name` | its community: skills more connected to each other than to the rest |
| edge `lift`, `pmi`, `conf_a_to_b` | from D14: together vs. chance, and the share of A's postings that also ask for B |

## Checks

| Check | Result | Detail |
|---|---|---|
| The graph is the D14 pairs | PASS | 3,135 of the 5,509 pairs in `/user/hive/warehouse/skill_pairs` (≥ 5 postings) → 137 skills; degrees add up to twice the edges |
| PageRank matches plain Python | PASS | the same 20 weighted iterations in plain Python: largest gap 1.4e-17; scores sum to 1 |
| PageRank has converged | PASS | networkx's PageRank run to 1e-12: same top 10 in the same order, largest gap 1.9e-05 |
| Every skill is in one cluster | PASS | 3 clusters cover all 137 skills; modularity 0.400 (above 0.3 is clear community structure) |
| Same graph as Preethi's committed CSVs | PASS | 3,135 edges, 137 nodes and 3 clusters in `data/docs/results/` identical; PageRank equal to 6 decimals |
| MongoDB holds exactly this graph | PASS | `skill_nodes` 137; `skill_edges` 3,135; `skill_clusters` 3 documents, every field equal to Spark's; unique indexes on skill and (skill_a, skill_b) |
| The dashboard's query gets it, in rank order | PASS | `find()` as src/dashboard/app.py runs it: 137 nodes, first Python; every column the network tab uses is there |

## The most central skills

| # | Skill | PageRank | Connections | Postings | Rank by postings | Cluster |
|---|---|---|---|---|---|---|
| 1 | Python | 0.0414 | 116 | 4,373 | 9 | Data engineering & big data |
| 2 | Sales | 0.0365 | 67 | 12,574 | 1 | Sales & marketing |
| 3 | Java | 0.0299 | 97 | 3,518 | 11 | Data engineering & big data |
| 4 | SQL | 0.0289 | 112 | 3,453 | 12 | Data engineering & big data |
| 5 | Operations Management | 0.0216 | 76 | 5,479 | 4 | Sales & marketing |
| 6 | Project Management | 0.0204 | 93 | 4,311 | 10 | Sales & marketing |
| 7 | Business Development | 0.0200 | 48 | 6,094 | 2 | Sales & marketing |
| 8 | JavaScript | 0.0197 | 92 | 2,390 | 17 | Data engineering & big data |
| 9 | CSS | 0.0190 | 91 | 2,269 | 19 | Data engineering & big data |
| 10 | Marketing | 0.0187 | 62 | 5,217 | 5 | Sales & marketing |
| 11 | Customer Service | 0.0182 | 70 | 5,608 | 3 | Sales & marketing |
| 12 | SAP | 0.0180 | 83 | 4,495 | 7 | Sales & marketing |
| 13 | AWS | 0.0179 | 97 | 1,898 | 23 | Data engineering & big data |
| 14 | CI/CD | 0.0177 | 94 | 1,898 | 24 | Data engineering & big data |
| 15 | Azure | 0.0156 | 94 | 1,788 | 26 | Data engineering & big data |

**Python** is the centre of the network: the highest PageRank and the most connections, paired with 116 of the 136 other skills, though only #9 by postings.

**Connectors** rank far higher by PageRank than by postings: Azure (#15 vs #26), CSS (#9 vs #19), AWS (#13 vs #23), CI/CD (#14 vs #24), JavaScript (#8 vs #17). They are paired with many different skills, so they carry over between kinds of job.

## Clusters

| Cluster | Skills | Centre | Core members (by PageRank) |
|---|---|---|---|
| Data engineering & big data | 81 | Python | Python, Java, SQL, JavaScript, CSS, AWS, CI/CD, Azure, Agile, Git … |
| Sales & marketing | 40 | Sales | Sales, Operations Management, Project Management, Business Development, Marketing, Customer Service, SAP, Banking, Communication, Supply Chain … |
| Data science & ML | 16 | Machine Learning | Machine Learning, Power BI, NLP, Generative AI, Tableau, TensorFlow, Deep Learning, PyTorch, Data Visualisation, Computer Vision … |

The largest cluster holds 81 of the 137 skills: most of software and IT, from Python, Java, SQL, JavaScript to the frontend and cloud skills. Greedy modularity keeps merging groups for as long as that raises modularity, so backend, frontend and cloud, which share many postings, end up as one community. Its name, *Data engineering & big data*, comes from `name_cluster` (the theme with the most members in it) and undersells it: **"Software & IT"** would describe it better. The name is Preethi's to choose; it is one line in `skill_graph.py`.

## MongoDB collections

| Collection | Documents | One document is | Indexes | Read by |
|---|---|---|---|---|
| `skill_nodes` | 137 | a skill and its scores, stored by PageRank | `skill_1`, `pagerank_-1`, `cluster_id_1` | network tab: central skills chart and table |
| `skill_edges` | 3,135 | a pair and its scores, stored by count | `skill_a_1_skill_b_1`, `skill_b_1`, `cooccurrence_-1`, `lift_-1` | network tab: strongest pairings |
| `skill_clusters` | 3 | a cluster, its centre and members | `cluster_id_1` | network tab: clusters |
| `graph_run` | 1 | how the graph was built: source, cut, PageRank settings, modularity | — | the report |

Example node:

```json
{
  "skill": "Python",
  "postings": 4373,
  "degree": 116,
  "weighted_degree": 15406,
  "pagerank": 0.041402,
  "cluster_id": 0,
  "cluster_name": "Data engineering & big data"
}
```

A skill's partners in one query (both index-backed): `db.skill_edges.find({$or: [{skill_a: "Python"}, {skill_b: "Python"}]}).sort({cooccurrence: -1})`.

## Reproduce

```bash
source cluster/env.sh && bash cluster/start_cluster.sh
spark-submit src/skill_pairs_spark.py                                  # D14
spark-submit --jars "$MONGO_SPARK_JARS" src/skill_graph_export.py      # D15
```

Needs `networkx` on the driver (`pip3 install --user networkx`), as `skill_graph.py` does.

## Hand-off

- **Nishanth (dashboard):** the network tab now reads `skill_nodes`, `skill_edges` and `skill_clusters` from MongoDB; no change to `app.py` was needed. Its "No graph results" hint still names `skill_graph.py`; this job is what fills the collections now.
- **Preethi (report):** the scores are her `skill_graph.py` functions on the D14 table, checked against plain Python and networkx, so her insights stand. Hive can read the nodes:

```sql
CREATE EXTERNAL TABLE IF NOT EXISTS skill_nodes (
  skill STRING, postings BIGINT, degree BIGINT, weighted_degree BIGINT, pagerank DOUBLE,
  cluster_id INT, cluster_name STRING)
STORED AS PARQUET LOCATION '/user/hive/warehouse/skill_nodes';
```
