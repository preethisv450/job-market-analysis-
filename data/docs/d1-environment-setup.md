# D1 — Hadoop and Spark environment (Pragna)

Date: 4 December 2026 · Status: **done** — both start without errors and run sample jobs.

## Choice of environment

The timeline allowed Docker, a VM or WSL. The development machine is an
Apple Silicon MacBook Air (16 GB RAM, macOS 26) with no Docker and no admin
rights required for the project, so Hadoop and Spark run **natively in
pseudo-distributed mode**: every daemon of a real cluster, one of each, on one
machine. This avoids x86 Docker images running under emulation on ARM, and
the same scripts work on Linux and WSL for the rest of the team.

| Component | Version |
|-----------|---------|
| Java (Eclipse Temurin) | 11.0.33.1 |
| Hadoop (HDFS, YARN, MapReduce) | 3.4.3 |
| Spark, built for Hadoop 3 | 3.5.10 (Scala 2.12) |
| Python for PySpark | 3.9 |

All three downloads were verified against the publishers' official SHA-512 /
SHA-256 checksums before installation.

## Cluster layout

| Daemon | Role | Web UI |
|--------|------|--------|
| NameNode | HDFS metadata: file → blocks → DataNodes | http://localhost:9870 |
| DataNode | Stores the HDFS blocks | — |
| ResourceManager | YARN scheduler for MapReduce and Spark jobs | http://localhost:8088 |
| NodeManager | Runs the job containers (6 GB, 4 vcores) | — |
| JobHistoryServer | Keeps finished MapReduce job counters | http://localhost:19888 |

Configuration: `fs.defaultFS = hdfs://localhost:9000`, block size 128 MB,
replication factor 1 (single DataNode), MapReduce and Spark both on YARN.
Full settings and reasons are in `cluster/README.md`.

## Sample jobs run (smoke test)

`bash cluster/smoke_test.sh` — run twice, including once after a full
stop / reconfigure / start cycle. Both runs: **ALL 4 CHECKS PASSED**.

| # | Check | Result |
|---|-------|--------|
| 1 | HDFS put, list, read back, fsck | PASS — `Status: HEALTHY`, 1 block, replication 1 |
| 2 | MapReduce WordCount on YARN | PASS — `spark 3, hadoop 2, hdfs 1, mapreduce 1, python 1, sql 1` |
| 3 | MapReduce Pi estimator on YARN (2 maps × 1000) | PASS — `Estimated value of Pi is 3.144` |
| 4 | PySpark on YARN: write Parquet to HDFS, read back, explode + groupBy skill counts | PASS — 4 rows round-tripped, counts match |

## How to reproduce

```bash
bash cluster/setup_cluster.sh
source cluster/env.sh
bash cluster/start_cluster.sh
bash cluster/smoke_test.sh
```

## Hand-off

Ready for D2: upload `jobs.csv` into `hdfs:///user/hive/warehouse/jobs_raw`
(the path `src/config.py` and `src/hive_ddl.sql` already use) and verify
blocks and replication with `hdfs fsck`.
