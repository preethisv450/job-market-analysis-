# D2 — Dataset in HDFS: blocks and replication (Pragna)

Generated 04 December 2026, 19:04 by `src/hdfs_load.py`. Status: **done**: both copies in HDFS, byte-identical to the source, every block healthy.

## What was uploaded

| | Original | Hive-safe copy |
|---|---|---|
| Local file | `jobs.csv` | `jobs_hive.csv` |
| HDFS path | `/data/jobmarket/landing/jobs.csv` | `/user/hive/warehouse/jobs_raw/jobs_hive.csv` |
| Records (excluding header) | 97,929 | 97,929 |
| Physical lines | 174,148 | 97,930 |
| Columns | 17 | 16 |
| Size | 80.2 MB | 26.3 MB |
| Upload time | 1.2 s | 1.1 s |
| Read by | Spark (`multiLine` CSV), D3 onwards | Hive external table `jobs_raw` (D3) |

**Why two copies.** The original has 174,148 lines for 97,929 records: 76,218 extra line breaks sit inside quoted job descriptions and titles. Spark's CSV reader with `multiLine` handles quoted line breaks, so Spark reads the original and keeps the descriptions. Hive's text input splits on every newline *before* the CSV SerDe sees the row, so it needs one record per line. `src/prepare_hive_csv.py` flattens line breaks and drops `jobDescription`, which gives 97,929 records on 97,929 lines.

## Integrity check

Each file was streamed back out of HDFS and hashed.

| Copy | Local bytes | HDFS bytes | SHA-256 (first 16) | Match |
|---|---|---|---|---|
| original | 84,074,147 | 84,074,147 | `037ee6cf8f893b04` | yes |
| hive-safe | 27,527,946 | 27,527,946 | `e78ed2953a381655` | yes |

## Blocks

Block size: **128.0 MB** (`dfs.blocksize`, the Hadoop default). A file is cut into fixed-size blocks and each block is stored and replicated independently; the last block is only as large as the remaining data.

`/data/jobmarket/landing/jobs.csv`: **1 block(s)**

| # | Block ID | Size | Live replicas | Stored on |
|---|---|---|---|---|
| 0 | `blk_1073741909` | 80.2 MB | 1 | 127.0.0.1:9866 |

`/user/hive/warehouse/jobs_raw/jobs_hive.csv`: **1 block(s)**

| # | Block ID | Size | Live replicas | Stored on |
|---|---|---|---|---|
| 0 | `blk_1073741910` | 26.3 MB | 1 | 127.0.0.1:9866 |

Blocks are also the unit of parallelism: by default a MapReduce job gets one input split, and so one map task, per block. The original file therefore starts 1 map task(s) in D6-D7; the 16 MB demo below shows the same file spread across more.

## Replication

| Check | Value |
|---|---|
| Live DataNodes | 1 |
| Default replication factor (`dfs.replication`) | 1 |
| Replication of the uploaded files | 1 |
| Under-replicated blocks | 0 |
| Missing replicas | 0 |
| fsck status | HEALTHY / HEALTHY |
| HDFS capacity / used | 460.38 GB / 109.75 MB |

The cluster has one DataNode, so replication is set to 1: a second copy of a block would have to live on a second machine. On a production cluster the default is 3 (two copies on one rack, one on another), which lets HDFS lose a whole node without losing data. The demo below shows exactly what HDFS reports when asked for more replicas than it has DataNodes.

## Demo: splitting and under-replication

The original file was uploaded a second time with `-D dfs.blocksize=16m` to make the split visible, then its replication was raised with `hdfs dfs -setrep 3`. The copy was deleted afterwards.

| | Block size 16 MB, replication 1 | After `setrep 3` |
|---|---|---|
| Blocks | 6 | 6 |
| Target replication | 1 | 3 |
| Under-replicated blocks | 0 | 6 |
| Missing replicas | 0 | 12 |
| fsck status | HEALTHY | HEALTHY |

With 16 MB blocks the same file becomes 6 blocks instead of 1. Asking for 3 replicas on a 1-DataNode cluster leaves every block under-replicated (12 replicas missing), but fsck still calls the file HEALTHY: the data is all there, it just has less redundancy than requested. HDFS would copy the missing replicas automatically as soon as more DataNodes joined.

## Reproduce

```bash
source cluster/env.sh && bash cluster/start_cluster.sh
python3 src/hdfs_load.py
hdfs fsck /data/jobmarket/landing/jobs.csv -files -blocks -locations
```

Raw `fsck` and `dfsadmin -report` output is saved under `out/d2/`.

## Hand-off

- **Preethi (D3 Hive):** `/user/hive/warehouse/jobs_raw` holds exactly one file. `SELECT COUNT(*) FROM jobs_raw` must return **97,929**.
- **D3 Spark:** reads `hdfs:///data/jobmarket/landing/jobs.csv` and checks it against 97,929 records (`src/spark_read_check.py`).
