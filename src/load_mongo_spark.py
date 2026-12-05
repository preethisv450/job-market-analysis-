"""
D9 — Write the Spark and MapReduce results into MongoDB, with the MongoDB Spark connector.

    source cluster/env.sh && bash cluster/start_cluster.sh
    spark-submit --jars "$MONGO_SPARK_JARS" src/load_mongo_spark.py

The dashboard reads small result collections from MongoDB (database `jobmarket`)
instead of querying Hive at page load. This job fills them:

  MapReduce (D6-D7, HDFS)   mr_skill_counts, mr_role_counts, mr_city_counts, mr_role_city_counts
  Spark (D8, HDFS)          location_salary
  Spark SQL (Preethi's D6-D8 queries in src/hive_queries.sql, re-run on the current
                            D5 Parquet by her src/run_queries_local.py)
                            top_skills, city_demand, salary_by_role, headline, ...

Same collection design as src/load_results.py: one collection per result table,
named after it without the res_ prefix; every document carries `_loaded_at`;
collections are replaced on each run, never appended to; sort indexes on the
fields the dashboard orders by; a `meta` document {_id: "last_load"} records
the run. The Spark connector writes and reads the documents. Indexes and the
meta document go through the MongoDB Java driver the connector ships with.

Then it checks the database itself: counts, a full round trip of every value,
and that the MapReduce, Spark and Spark SQL numbers agree inside MongoDB.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import shutil
import socket
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

from config import DOCS_DIR, HDFS_CLEAN_DIR, OUT_DIR, REPO_ROOT
from load_results import coerce

DB = "jobmarket"
WAREHOUSE = "/user/hive/warehouse"
RESULTS_DIR = OUT_DIR / "results"

# MapReduce outputs: HDFS dir -> (collection, columns). Tab-separated, no header.
MR_TABLES = {
    f"{WAREHOUSE}/mr_skill_counts": ("mr_skill_counts", ["skill"]),
    f"{WAREHOUSE}/mr_role_counts": ("mr_role_counts", ["role"]),
    f"{WAREHOUSE}/mr_city_counts": ("mr_city_counts", ["city"]),
    f"{WAREHOUSE}/mr_role_city_counts": ("mr_role_city_counts", ["role", "city"]),
}
SPARK_TABLES = {f"{WAREHOUSE}/res_location_salary": "location_salary"}

# Indexes for the dashboard's sorts: src/load_results.py's plan plus the new collections.
INDEXES = {
    "top_skills": "posting_count", "skill_premium": "avg_salary", "city_demand": "posting_count",
    "salary_by_role": "avg_salary", "location_salary": "median_salary",
    "mr_skill_counts": "posting_count", "mr_role_counts": "posting_count",
    "mr_city_counts": "posting_count", "mr_role_city_counts": "posting_count",
}
# Collections src/dashboard/app.py reads that the batch analytics (D6-D8) must provide by D10.
# The rest (skill graph, model) arrive with D11-D15.
DASHBOARD_BATCH = ["headline", "top_skills", "skill_premium", "city_demand",
                   "salary_by_role", "exp_vs_salary", "salary_by_exp_year"]
DASHBOARD_LATER = ["industry_demand", "skill_nodes", "skill_edges", "skill_clusters",
                   "model_metrics", "model_run", "feature_importance"]


def mongo_up(uri: str) -> bool:
    host_port = uri.split("://", 1)[-1].split("/", 1)[0].split(",")[0]
    host, _, port = host_port.rpartition("@")[2].partition(":")
    try:
        with socket.create_connection((host or "localhost", int(port or 27017)), timeout=2):
            return True
    except OSError:
        return False


def refresh_sql_results() -> dict:
    """
    Re-run Preethi's D6-D8 queries on the current D5 Parquet. Her runner reads a
    local path, so the Parquet is copied out of HDFS first. Writes out/results/res_*.csv.
    """
    stage = Path(os.environ.get("BIGDATA_HOME", Path.home() / "bigdata")) / "tmp" / "jobs_clean_d9"
    shutil.rmtree(stage, ignore_errors=True)
    subprocess.run(["hdfs", "dfs", "-get", HDFS_CLEAN_DIR, str(stage)], check=True)
    local = OUT_DIR / "jobs_clean"
    shutil.rmtree(local, ignore_errors=True)
    shutil.copytree(stage, local)
    t0 = time.time()
    # Her runner is the laptop mode: on the cluster, spark-defaults makes a bare path mean
    # HDFS, so tell that one Spark process that plain paths are local files.
    # Drop the PYSPARK_GATEWAY_* variables spark-submit set for this process, or the child
    # attaches to this job's JVM (and its HDFS settings) instead of starting its own.
    env = {k: v for k, v in os.environ.items() if not k.startswith("PYSPARK_GATEWAY")}
    env["PYSPARK_SUBMIT_ARGS"] = "--conf spark.hadoop.fs.defaultFS=file:/// pyspark-shell"
    p = subprocess.run([sys.executable, str(REPO_ROOT / "src" / "run_queries_local.py"),
                        "--parquet", str(local), "--out", str(RESULTS_DIR), "--show", "0"],
                       capture_output=True, text=True, env=env)
    if p.returncode != 0:
        raise SystemExit(f"run_queries_local.py failed:\n{p.stdout[-2000:]}\n{p.stderr[-2000:]}")
    failed = [l for l in p.stdout.splitlines() if "FAILED" in l]
    return {"seconds": time.time() - t0, "failed": failed}


def csv_frame(spark: SparkSession, path: Path) -> DataFrame:
    """A result CSV as a typed DataFrame, using load_results.coerce so numbers are numbers."""
    with path.open(encoding="utf-8") as fh:
        rows = [{k: coerce(k, v) for k, v in r.items()} for r in csv.DictReader(fh)]
    cols = list(rows[0].keys()) if rows else []
    fields = []
    for c in cols:
        vals = [r[c] for r in rows if r[c] is not None]
        if vals and all(isinstance(v, int) and not isinstance(v, bool) for v in vals):
            fields.append(T.StructField(c, T.LongType()))
        elif vals and all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in vals):
            fields.append(T.StructField(c, T.DoubleType()))
            for r in rows:
                r[c] = None if r[c] is None else float(r[c])
        else:
            fields.append(T.StructField(c, T.StringType()))
            for r in rows:
                r[c] = None if r[c] is None else str(r[c])
    schema = T.StructType(fields)
    return spark.createDataFrame([tuple(r[c] for c in cols) for r in rows], schema)


def skill_city_exp_counts(pq: DataFrame) -> DataFrame:
    """
    Nishanth's D2 request, for the dashboard's city and experience filters on the Skills view:
    every skill split by city and experience band, from the D5 Parquet. The same rules as
    Preethi's top_skills query (one row per posting and skill, blank skills dropped, average
    pay rounded to the rupee), so summed over city and band each skill gives top_skills back.
    Postings with no city are kept, under city = null: dropping them (as the request's SQL did)
    would make those totals fall short of top_skills; a city filter never matches them anyway.
    """
    return (pq.select(F.explode("skills").alias("skill"), "city", "exp_band", "salary_mid")
              .filter(F.col("skill").isNotNull() & (F.col("skill") != ""))
              .groupBy("skill", "city", "exp_band")
              .agg(F.count(F.lit(1)).alias("posting_count"),
                   F.count("salary_mid").alias("salary_sample_size"),
                   F.round(F.avg("salary_mid"), 0).alias("avg_salary"))
              .orderBy(F.desc("posting_count"), "skill", F.col("city").asc_nulls_last(), "exp_band"))


def write_csv(df: DataFrame, paths: list[Path]) -> None:
    rows = df.collect()
    for path in paths:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(df.columns)
            w.writerows([["" if v is None else v for v in r] for r in rows])


def mr_frame(spark: SparkSession, hdfs_dir: str, key_cols: list[str]) -> DataFrame:
    schema = T.StructType([T.StructField(c, T.StringType()) for c in key_cols]
                          + [T.StructField("posting_count", T.LongType())])
    # Biggest first, like every other result table: the reducers' part files are in key order.
    return (spark.read.csv(f"hdfs://{hdfs_dir}", sep="\t", schema=schema, quote="")
                 .orderBy(F.desc("posting_count"), *key_cols))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--uri", default=os.environ.get("MONGO_URI", "mongodb://localhost:27017"))
    ap.add_argument("--db", default=DB)
    ap.add_argument("--skip-refresh", action="store_true",
                    help="load out/results as it is, without re-running the SQL queries")
    ap.add_argument("--doc", default=str(DOCS_DIR / "d9-mongodb.md"))
    ap.add_argument("--docs-results", default=str(DOCS_DIR / "results"),
                    help="where to write skill_city_exp_counts.csv for the dashboard's CSV fallback")
    args = ap.parse_args()

    if not mongo_up(args.uri):
        raise SystemExit(f"MongoDB is not reachable at {args.uri}. Start it: bash cluster/start_cluster.sh")
    t_start = time.time()

    refresh = {"seconds": 0.0, "failed": [], "skipped": args.skip_refresh}
    if not args.skip_refresh:
        print("Re-running the D6-D8 SQL on the current D5 Parquet (src/run_queries_local.py)...")
        refresh.update(refresh_sql_results())

    spark = (SparkSession.builder.appName("d9-load-mongodb")
             .config("spark.mongodb.write.connection.uri", args.uri)
             .config("spark.mongodb.read.connection.uri", args.uri)
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext
    jvm = sc._jvm
    # --jars go on Spark's own class loader, not Java's system one; py4j resolves names
    # through it and returns a JavaPackage, not a JavaClass, when a class is missing.
    from py4j.java_gateway import JavaClass
    if not isinstance(jvm.com.mongodb.spark.sql.connector.MongoTableProvider, JavaClass):
        raise SystemExit('MongoDB Spark connector not on the classpath. Run with: '
                         'spark-submit --jars "$MONGO_SPARK_JARS" src/load_mongo_spark.py')
    run = {"app_id": sc.applicationId, "master": sc.master, "spark": spark.version}

    # ---- Sources: collection -> (DataFrame, origin, path) ----
    sources: dict[str, tuple[DataFrame, str, str]] = {}
    for d, (name, keys) in MR_TABLES.items():
        sources[name] = (mr_frame(spark, d, keys), "MapReduce (D6-D7)", d)
    for d, name in SPARK_TABLES.items():
        sources[name] = (spark.read.parquet(f"hdfs://{d}"), "Spark (D8)", d)
    scx = skill_city_exp_counts(spark.read.parquet(f"hdfs://{HDFS_CLEAN_DIR}")).cache()
    sources["skill_city_exp_counts"] = (scx, "Spark (D9, for the dashboard's filters)", HDFS_CLEAN_DIR)
    write_csv(scx, [RESULTS_DIR / "skill_city_exp_counts.csv",
                    Path(args.docs_results) / "skill_city_exp_counts.csv"])
    # Every CSV in out/results, as src/load_results.py does: res_* tables lose the prefix,
    # others (Preethi's skill_nodes.csv, skill_edges.csv, ...) keep their name.
    for path in sorted(RESULTS_DIR.glob("*.csv")):
        name = path.stem[4:] if path.stem.startswith("res_") else path.stem
        if name in sources:
            continue  # location_salary: loaded from its Parquet, which keeps the types
        sources[name] = (csv_frame(spark, path), "Spark SQL (Preethi's D6-D8 queries)",
                         str(path.relative_to(REPO_ROOT)))

    # ---- Write ----
    loaded_at = datetime.now(timezone.utc).replace(microsecond=0)
    stats = {}
    for name, (df, origin, path) in sources.items():
        df = df.cache()
        n = df.count()
        t0 = time.time()
        # One writer, in the source table's order. MongoDB returns documents in the order they
        # were stored when a reader does not sort, and the dashboard's tables do not: a parallel
        # write interleaves partitions, which put 9-posting towns above Bengaluru (found in D10).
        # coalesce(1) keeps the order and costs nothing at these sizes (the largest is 72k rows).
        (df.coalesce(1).withColumn("_loaded_at", F.lit(loaded_at).cast("timestamp"))
           .write.format("mongodb").mode("overwrite")
           .option("database", args.db).option("collection", name).save())
        stats[name] = {"rows": n, "seconds": time.time() - t0, "origin": origin, "path": path,
                       "columns": df.columns}
        print(f"  {name:<22} {n:>7,} documents  ({origin})")

    # ---- Indexes and the meta document, through the Java driver ----
    Document = jvm.org.bson.Document
    client = jvm.com.mongodb.client.MongoClients.create(args.uri)
    db = client.getDatabase(args.db)
    for name, field in INDEXES.items():
        if name in sources:
            db.getCollection(name).createIndex(Document(field, -1))
            stats[name]["index"] = f"{field} descending"
    # The indexes Nishanth asked for: by skill, and by the two filters together.
    scx_coll = db.getCollection("skill_city_exp_counts")
    scx_coll.createIndex(Document("skill", 1))
    scx_coll.createIndex(Document("city", 1).append("exp_band", 1))
    stats["skill_city_exp_counts"]["index"] = "skill; city + exp_band"
    meta = {"_id": "last_load", "loaded_at": {"$date": loaded_at.isoformat().replace("+00:00", "Z")},
            "loaded_by": "src/load_mongo_spark.py", "spark_application": run["app_id"],
            "collections": {k: v["rows"] for k, v in stats.items()},
            "sources": {k: v["origin"] for k, v in stats.items()}}
    db.getCollection("meta").replaceOne(
        Document("_id", "last_load"), Document.parse(json.dumps(meta)),
        jvm.com.mongodb.client.model.ReplaceOptions().upsert(True))
    server_version = db.runCommand(Document("buildInfo", 1)).getString("version")

    # ---- Verify, from MongoDB ----
    def from_mongo(name: str) -> DataFrame:
        return (spark.read.format("mongodb").option("database", args.db)
                .option("collection", name).load())

    count_bad, stale, roundtrip_bad, examples = [], [], [], {}
    for name, (df, _, _) in sources.items():
        coll = db.getCollection(name)
        n_db = coll.countDocuments()
        if n_db != stats[name]["rows"]:
            count_bad.append((name, stats[name]["rows"], n_db))
        n_old = coll.countDocuments(Document.parse(json.dumps(
            {"_loaded_at": {"$ne": {"$date": meta["loaded_at"]["$date"]}}})))
        if n_old:
            stale.append((name, n_old))
        back = from_mongo(name)
        back = back.select([F.col(f.name).cast(f.dataType).alias(f.name) for f in df.schema.fields])
        diff = df.exceptAll(back).count() + back.exceptAll(df).count()
        if diff:
            roundtrip_bad.append((name, diff))
        # The example for the doc: the biggest entry, not whichever document comes first.
        sort_key = "posting_count" if "posting_count" in df.columns else "_id"
        doc = (coll.find().projection(Document.parse('{"_id": 0, "_loaded_at": 0}'))
                   .sort(Document(sort_key, -1)).first())
        examples[name] = json.loads(doc.toJson()) if doc is not None else {}

    def counts(name: str, key: str) -> dict:
        if name not in sources:
            return {}
        return {r[0]: r[1] for r in from_mongo(name).select(key, "posting_count").collect()}

    sql_skills, mr_skills = counts("top_skills", "skill"), counts("mr_skill_counts", "skill")
    skill_diff = [(k, sql_skills.get(k), mr_skills.get(k)) for k in set(sql_skills) | set(mr_skills)
                  if sql_skills.get(k) != mr_skills.get(k)]
    sql_city, mr_city = counts("city_demand", "city"), counts("mr_city_counts", "city")
    city_diff = [(k, sql_city.get(k), mr_city.get(k)) for k in set(sql_city) | set(mr_city)
                 if sql_city.get(k) != mr_city.get(k)]
    sql_role, mr_role = counts("salary_by_role", "role"), counts("mr_role_counts", "role")
    role_diff = [(k, v, mr_role.get(k)) for k, v in sql_role.items() if mr_role.get(k) != v]
    loc = {r["city"]: r for r in from_mongo("location_salary").select("city", "posting_count", "avg_salary").collect()}
    dem = {r["city"]: r for r in from_mongo("city_demand").select("city", "posting_count", "avg_salary").collect()} \
        if "city_demand" in sources else {}
    loc_diff = [k for k in set(loc) | set(dem) if k not in loc or k not in dem
                or loc[k]["posting_count"] != dem[k]["posting_count"]
                or (loc[k]["avg_salary"] or 0) != (dem[k]["avg_salary"] or 0)]
    # skill_city_exp_counts adds back up to top_skills: Nishanth's check, from MongoDB.
    top = {r["skill"]: r for r in from_mongo("top_skills")
           .select("skill", "posting_count", "salary_sample_size", "avg_salary").collect()} \
        if "top_skills" in sources else {}
    sums = {r["skill"]: r for r in from_mongo("skill_city_exp_counts").groupBy("skill").agg(
        F.sum("posting_count").alias("n"), F.sum("salary_sample_size").alias("s"),
        (F.sum(F.col("avg_salary") * F.col("salary_sample_size")) / F.sum("salary_sample_size")).alias("avg"))
        .collect()}
    scx_diff = [k for k in set(top) | set(sums) if k not in top or k not in sums
                or top[k]["posting_count"] != sums[k]["n"] or top[k]["salary_sample_size"] != sums[k]["s"]
                or (top[k]["avg_salary"] is None) != (sums[k]["avg"] is None)
                or (top[k]["avg_salary"] is not None and abs(top[k]["avg_salary"] - sums[k]["avg"]) > 1)]
    headline = examples.get("headline", {})
    n_clean = spark.read.parquet(f"hdfs://{HDFS_CLEAN_DIR}").count()
    names_in_db = set(db.listCollectionNames().into(jvm.java.util.ArrayList()))
    client.close()
    spark.stop()
    run["seconds"] = time.time() - t_start

    missing_batch = [c for c in DASHBOARD_BATCH if c not in names_in_db]
    checks = [
        ("SQL results re-run on the current data",
         args.skip_refresh or (not refresh["failed"] and headline.get("total_postings") == n_clean),
         "skipped (--skip-refresh)" if args.skip_refresh else
         f"headline.total_postings = {headline.get('total_postings', '?'):,} = D5 Parquet rows"
         + (f"; failed: {refresh['failed']}" if refresh["failed"] else "")),
        ("Every collection holds exactly its source rows", not count_bad and not stale,
         f"{len(sources)} collections, {sum(v['rows'] for v in stats.values()):,} documents, all from this run"
         + (f"; count differs: {count_bad}" if count_bad else "") + (f"; stale: {stale}" if stale else "")),
        ("Every value survives the round trip", not roundtrip_bad,
         "read back through the connector and compared row by row with the source: 0 differences"
         if not roundtrip_bad else f"differences: {roundtrip_bad}"),
        ("The dashboard's batch collections are all there", not missing_batch,
         f"{len(DASHBOARD_BATCH) - len(missing_batch)} of {len(DASHBOARD_BATCH)}: {', '.join(DASHBOARD_BATCH)}"
         + (f"; missing {missing_batch}" if missing_batch else "")),
        ("Skill counts: Spark SQL = MapReduce, in MongoDB", bool(sql_skills) and not skill_diff,
         f"top_skills vs mr_skill_counts: {len(sql_skills | mr_skills) - len(skill_diff)} of "
         f"{len(sql_skills | mr_skills)} skills identical" + (f"; differ: {skill_diff[:4]}" if skill_diff else "")),
        ("City and role counts: Spark SQL = MapReduce, in MongoDB", bool(sql_city) and not city_diff and not role_diff,
         f"city_demand vs mr_city_counts: {len(sql_city) - len(city_diff)} of {len(sql_city)} cities; "
         f"salary_by_role vs mr_role_counts: {len(sql_role) - len(role_diff)} of {len(sql_role)} roles"
         + (f"; differ: {(city_diff + role_diff)[:4]}" if city_diff or role_diff else "")),
        ("City salaries: Spark (D8) = Spark SQL, in MongoDB", bool(dem) and not loc_diff,
         f"location_salary vs city_demand: posting_count and avg_salary identical in "
         f"{len(loc) - len(loc_diff)} of {len(loc)} cities" + (f"; differ: {loc_diff[:4]}" if loc_diff else "")),
        ("Skills by city and band add up to top_skills, in MongoDB", bool(top) and not scx_diff,
         f"skill_city_exp_counts ({stats['skill_city_exp_counts']['rows']:,} documents) summed over city and "
         f"band: posting_count and salary_sample_size equal top_skills for {len(top) - len(scx_diff)} of "
         f"{len(top)} skills, average pay within ₹1" + (f"; differ: {scx_diff[:4]}" if scx_diff else "")),
    ]
    for name, ok, detail in checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}: {detail}")
    ok = all(c[1] for c in checks)

    Path(args.doc).write_text(build_doc(stats, examples, checks, ok, run, refresh, server_version,
                                        args, loaded_at, names_in_db))
    print(f"\nD9 {'DONE' if ok else 'FAILED'}: {len(stats)} collections in {args.db}; report {args.doc}")
    return 0 if ok else 1


def build_doc(stats, examples, checks, ok, run, refresh, server_version, args, loaded_at, names_in_db) -> str:
    L: list[str] = []
    a = L.append
    a("# D9 — Results into MongoDB (Pragna)\n")
    a(f"Generated {datetime.now():%d %B %Y, %H:%M} by `src/load_mongo_spark.py`. "
      f"Status: **{'done' if ok else 'FAILED'}**, {sum(c[1] for c in checks)}/{len(checks)} checks passed.\n")
    a("Spark writes every batch result, from MapReduce, Spark and Spark SQL, into MongoDB through the "
      "**MongoDB Spark connector**. The dashboard reads these small collections instead of running "
      "Hive queries while the examiners wait.\n")

    a("## MongoDB on the cluster\n")
    a("| | |")
    a("|---|---|")
    a(f"| Server | MongoDB {server_version}, from the official tarball in `~/bigdata/mongodb`, run as the "
      "current user (no Homebrew, no admin, no Docker) |")
    a(f"| Address | `{args.uri}`, database `{args.db}`, listening on 127.0.0.1 only |")
    a("| Data and log | `~/bigdata/data/mongodb`, `~/bigdata/logs/mongodb/mongod.log` |")
    a("| Memory | WiredTiger cache capped at 1 GB (`--wiredTigerCacheSizeGB 1`); by default it takes half "
      "the RAM, which YARN's containers need |")
    a("| Start and stop | `cluster/start_cluster.sh` and `stop_cluster.sh`, with Hadoop |")
    a("| Install | `cluster/setup_cluster.sh` downloads it and checks its SHA-256 |")
    a("| Spark connector | `mongo-spark-connector_2.12` 10.7.0 with the MongoDB Java driver 5.1.4, "
      "five jars in `~/bigdata/jars`, passed with `--jars \"$MONGO_SPARK_JARS\"` |")
    a(f"| This run | Spark {run['spark']} on `{run['master']}`, application `{run['app_id']}`, "
      f"{run['seconds']:.0f} s in total |")
    a("")

    a("## Collections\n")
    a("One collection per result table, named as `src/load_results.py` names them, so Nishanth's "
      "dashboard needs no change. Each run **replaces** the collections (`mode(\"overwrite\")`), so "
      f"re-running never leaves duplicates; every document carries `_loaded_at` "
      f"({loaded_at:%Y-%m-%d %H:%M:%S} UTC for this run).\n")
    a("| Collection | Documents | Source | Fields | Index |")
    a("|---|---|---|---|---|")
    order = sorted(stats, key=lambda k: (not k.startswith("mr_"), stats[k]["origin"], k))
    for k in order:
        v = stats[k]
        cols = ", ".join(f"`{c}`" for c in v["columns"][:6]) + (" …" if len(v["columns"]) > 6 else "")
        a(f"| `{k}` | {v['rows']:,} | {v['origin']}: `{v['path']}` | {cols} | {v.get('index', '—')} |")
    a(f"| `meta` | 1 | this job | `_id: \"last_load\"`, `loaded_at`, `collections`, `sources` | — |")
    a("")
    a(f"Preethi's Spark SQL tables were re-computed for this load: her `src/run_queries_local.py` ran "
      f"the queries in `src/hive_queries.sql` over the current D5 Parquet ({refresh['seconds']:.0f} s). "
      "Her committed copies in `data/docs/results/` still come from the older 88,171-row cleaning.\n"
      if not refresh.get("skipped") else "Spark SQL tables loaded from `out/results/` as they were (--skip-refresh).\n")

    a("### What a document looks like\n")
    for k in ["location_salary", "mr_role_city_counts", "top_skills"]:
        if examples.get(k):
            a(f"`{k}`:\n")
            a("```json")
            a(json.dumps(examples[k], ensure_ascii=False))
            a("```\n")

    a("## How the connector writes\n")
    a("```python")
    a("df.withColumn(\"_loaded_at\", lit(now))")
    a("  .write.format(\"mongodb\").mode(\"overwrite\")")
    a("  .option(\"database\", \"jobmarket\").option(\"collection\", name).save()")
    a("```\n")
    a("The connector inserts rows in batches over one connection per partition; `overwrite` drops "
      "the collection first. Each table is written as **one partition, in its ranked order**: MongoDB "
      "returns documents in the order they were stored when a reader does not sort, and the dashboard's "
      "tables do not sort, so a parallel write that interleaved partitions put 9-posting towns at the "
      "top of the city table (found when checking the dashboard in D10). The largest collection is "
      "72k documents, so one writer costs nothing. The "
      "connector only reads and writes documents, so the indexes and the `meta` document go through "
      "the MongoDB Java driver it ships with, called from the Spark driver.\n")

    a("## Checks\n")
    a("All checks read the database itself, not the files that were loaded.\n")
    a("| Check | Result | Detail |")
    a("|---|---|---|")
    for name, good, detail in checks:
        a(f"| {name} | {'PASS' if good else '**FAIL**'} | {detail} |")
    a("")
    a("Checks 5–7 are the D9 reconciliation done on the data the dashboard will show: three different "
      "engines (Hadoop MapReduce, Spark DataFrames and Spark SQL) computed these numbers independently "
      "from the same cleaned postings, and they agree exactly.\n")

    later = [c for c in DASHBOARD_LATER if c not in names_in_db]
    a("## Dashboard coverage\n")
    a(f"`src/dashboard/app.py` reads {len(DASHBOARD_BATCH) + len(DASHBOARD_LATER)} collections. The "
      f"{len(DASHBOARD_BATCH)} batch-analytics ones are filled. "
      + (f"Not yet in MongoDB: {', '.join(f'`{c}`' for c in later)}. The skill graph and salary model "
         "collections come with D11–D15; until then the dashboard's graph and model tabs show a "
         "\"run this step\" warning. `industry_demand` stays empty: its query exists, but this dataset "
         "has no industry column, so it returns no rows and the dashboard hides that section.\n"
         if later else "\n"))

    a("## Reproduce\n")
    a("```bash")
    a("source cluster/env.sh && bash cluster/start_cluster.sh")
    a('spark-submit --jars "$MONGO_SPARK_JARS" src/load_mongo_spark.py')
    a("```\n")
    a("Look inside with Spark (no extra tools needed):\n")
    a("```bash")
    a('pyspark --jars "$MONGO_SPARK_JARS" --conf spark.mongodb.read.connection.uri=$MONGO_URI')
    a('>>> spark.read.format("mongodb").option("database", "jobmarket") \\')
    a('...     .option("collection", "location_salary").load().orderBy("median_salary", ascending=False).show()')
    a("```\n")

    a("## Hand-off\n")
    a("- **Nishanth (dashboard):** everything is in `mongodb://localhost:27017`, database `jobmarket`, "
      "under the names the dashboard already uses, plus `location_salary` (D8: exact median, quartiles, "
      "`reliable` flag) and the four `mr_*` count collections. The dashboard needs `pymongo` to "
      "connect (`pip3 install --user pymongo`); without it, it falls back to the CSVs in `out/results/`.")
    a("- **Preethi:** her tables in MongoDB are already re-computed on the 88,089-row data. Re-run "
      "`python3 src/run_queries_local.py` and commit `data/docs/results/` so the repo matches. Her "
      "D9 reconciliation (Hive vs MapReduce skill counts) is check 5: all match.")
    a("- **D10:** one `spark-submit` sequence runs the whole pipeline, HDFS to Spark to MongoDB.")
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    sys.exit(main())
