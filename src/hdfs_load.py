"""
D2 — Upload the dataset to HDFS, check how it is split into blocks, verify replication.

    source cluster/env.sh && bash cluster/start_cluster.sh     # cluster up first
    python3 src/hdfs_load.py                                   # data/raw/jobs.csv -> HDFS

Two copies go into HDFS, for two different readers:

  /data/jobmarket/landing/jobs.csv
      The original file, byte for byte. Spark reads this one (multiLine CSV),
      so nothing is lost: job descriptions with line breaks stay intact.

  /user/hive/warehouse/jobs_raw/jobs_hive.csv
      One record per line, jobDescription dropped, produced by
      src/prepare_hive_csv.py. Hive splits text on newlines before parsing CSV,
      so the original file would turn ~98k postings into ~174k fragments.
      This is the directory Preethi's src/hive_ddl.sql points jobs_raw at,
      and it must hold exactly one file.

Then, for the record:
  * each upload is verified: same size and same SHA-256 as the local file
  * `hdfs fsck -files -blocks -locations` shows the blocks and replicas
  * a short demo re-uploads the file with a small block size to show a file
    being split, and raises its replication to 3 to show what fsck reports
    when there are not enough DataNodes to hold the replicas (then removes it)

Writes data/docs/d2-hdfs-storage.md (the deliverable) and out/d2/manifest.json
(the expected row count and paths, which D3 checks against).
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import shutil
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

from config import RAW_DIR, OUT_DIR, DOCS_DIR, HDFS_RAW_DIR, REPO_ROOT

HDFS_LANDING_DIR = "/data/jobmarket/landing"
DEMO_DIR = "/tmp/d2_block_demo"
DEMO_MAX_BLOCK_MB = 16  # demo block size: at most this, small enough for >= 4 blocks, at least 1 MB (HDFS minimum)


# ---------------------------------------------------------------- helpers ----

def run(cmd: list[str], check: bool = True) -> str:
    """Run a Hadoop CLI command, return stdout+stderr with Java noise removed."""
    proc = subprocess.run(cmd, capture_output=True, text=True)
    out = "\n".join(
        line for line in (proc.stdout + proc.stderr).splitlines()
        if "NativeCodeLoader" not in line and "WARN util." not in line
    )
    if check and proc.returncode != 0:
        raise SystemExit(f"FAILED: {' '.join(cmd)}\n{out}")
    return out


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def sha256_hdfs(path: str) -> str:
    """Stream the file back out of HDFS and hash it: proves the bytes survived."""
    h = hashlib.sha256()
    proc = subprocess.Popen(["hdfs", "dfs", "-cat", path],
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    assert proc.stdout is not None
    for chunk in iter(lambda: proc.stdout.read(1 << 20), b""):
        h.update(chunk)
    if proc.wait() != 0:
        raise SystemExit(f"FAILED: could not read back {path}")
    return h.hexdigest()


def count_records(path: Path) -> tuple[int, int, list[str]]:
    """(CSV records excluding header, physical lines, header)."""
    csv.field_size_limit(sys.maxsize)
    with path.open(newline="", encoding="utf-8", errors="replace") as fh:
        reader = csv.reader(fh)
        header = next(reader)
        records = sum(1 for _ in reader)
    with path.open("rb") as fh:
        lines = sum(c.count(b"\n") for c in iter(lambda: fh.read(1 << 20), b""))
    return records, lines, header


def fsck(path: str) -> dict:
    """Parse `hdfs fsck -files -blocks -locations` into numbers."""
    text = run(["hdfs", "fsck", path, "-files", "-blocks", "-locations"], check=False)
    blocks = []
    for m in re.finditer(r"^\d+\. (BP-\S+?):(blk_\d+)_\d+ len=(\d+) Live_repl=(\d+)(.*)$", text, re.M):
        blocks.append({
            "block": m.group(2),
            "bytes": int(m.group(3)),
            "live_replicas": int(m.group(4)),
            "datanodes": re.findall(r"DatanodeInfoWithStorage\[([^,\]]+)", m.group(5)),
        })

    def num(label: str) -> int | None:
        m = re.search(rf"{label}:\s+(\d+)", text)
        return int(m.group(1)) if m else None

    target = re.search(r"replication=(\d+)", text)  # the file's target, not Live_repl
    return {
        "path": path,
        "status": "HEALTHY" if "is HEALTHY" in text else ("CORRUPT" if "CORRUPT" in text else "see raw"),
        "blocks": blocks,
        "total_blocks": num("Total blocks \\(validated\\)") or len(blocks),
        "target_replication": int(target.group(1)) if target else None,
        "under_replicated": num("Under-replicated blocks") or 0,
        "missing_replicas": num("Missing replicas") or 0,
        "default_replication": num("Default replication factor"),
        "raw": text,
    }


def human(nbytes: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if nbytes < 1024 or unit == "GB":
            return f"{nbytes:,.1f} {unit}" if unit != "B" else f"{int(nbytes)} B"
        nbytes /= 1024
    return str(nbytes)


def put(local: Path, hdfs_dir: str, name: str, extra: list[str] | None = None) -> tuple[str, float]:
    target = f"{hdfs_dir}/{name}"
    run(["hdfs", "dfs", "-mkdir", "-p", hdfs_dir])
    t0 = time.time()
    # Stream through stdin (`-put -`): Hadoop parses a local path as a URI and
    # rejects spaces, and this repo usually lives under "Job Market Analysis".
    with local.open("rb") as fh:
        proc = subprocess.run(["hdfs", "dfs", *(extra or []), "-put", "-f", "-", target],
                              stdin=fh, capture_output=True, text=True)
    if proc.returncode != 0:
        raise SystemExit(f"FAILED: upload of {local} to {target}\n{proc.stderr}")
    return target, time.time() - t0


# ------------------------------------------------------------------- main ----

def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", default=str(RAW_DIR / "jobs.csv"), help="local raw CSV")
    ap.add_argument("--landing-dir", default=HDFS_LANDING_DIR, help="HDFS dir for the original file")
    ap.add_argument("--hive-dir", default=HDFS_RAW_DIR, help="HDFS dir the Hive jobs_raw table reads")
    ap.add_argument("--doc", default=str(DOCS_DIR / "d2-hdfs-storage.md"), help="markdown report to write")
    ap.add_argument("--manifest", default=str(OUT_DIR / "d2" / "manifest.json"))
    ap.add_argument("--skip-demo", action="store_true", help="skip the block-split / replication demo")
    args = ap.parse_args()

    src = Path(args.input).resolve()
    if not src.exists():
        raise SystemExit(f"No CSV at {src}. Put the dataset there or pass --input.")
    if not shutil.which("hdfs"):
        raise SystemExit("`hdfs` not on PATH. Run: source cluster/env.sh")
    run(["hdfs", "dfs", "-ls", "/"])  # fails fast with a clear message if the NameNode is down

    out_dir = Path(args.manifest).parent
    out_dir.mkdir(parents=True, exist_ok=True)

    # 1. The local file -------------------------------------------------------
    print(f"[1/6] Inspecting {src.name}")
    records, lines, header = count_records(src)
    local_size = src.stat().st_size
    local_sha = sha256_file(src)
    print(f"      {records:,} records, {lines:,} physical lines, {len(header)} columns, {human(local_size)}")

    # 2. Hive-safe copy -------------------------------------------------------
    print("[2/6] Making the Hive-safe copy (src/prepare_hive_csv.py --drop-description)")
    hive_local = src.with_name(src.stem + "_hive.csv")
    prep = subprocess.run(
        [sys.executable, str(REPO_ROOT / "src" / "prepare_hive_csv.py"),
         "--input", str(src), "--output", str(hive_local), "--drop-description"],
        capture_output=True, text=True)
    print("      " + "\n      ".join(l for l in prep.stdout.splitlines() if l.strip().startswith(("records", "rows with", "ragged", "lines", "size"))))
    if prep.returncode != 0:
        raise SystemExit(prep.stdout + prep.stderr)
    hive_records, hive_lines, hive_header = count_records(hive_local)
    hive_size = hive_local.stat().st_size
    hive_sha = sha256_file(hive_local)

    # 3. Upload ---------------------------------------------------------------
    print("[3/6] Uploading to HDFS")
    # jobs_raw must hold exactly one file, or Hive counts every file in it.
    stale = run(["hdfs", "dfs", "-ls", "-C", args.hive_dir], check=False).split()
    stale = [p for p in stale if p.startswith("/") and not p.endswith("/jobs_hive.csv")]
    for p in stale:
        print(f"      removing stale {p}")
        run(["hdfs", "dfs", "-rm", "-r", "-skipTrash", p])
    landing_path, landing_secs = put(src, args.landing_dir, src.name)
    hive_path, hive_secs = put(hive_local, args.hive_dir, "jobs_hive.csv")
    print(f"      {landing_path}  ({landing_secs:.1f}s)")
    print(f"      {hive_path}  ({hive_secs:.1f}s)")

    # 4. Verify bytes ---------------------------------------------------------
    print("[4/6] Verifying size and SHA-256 of each copy read back from HDFS")
    checks = []
    for label, local_path, hdfs_path, size, sha in (
        ("original", src, landing_path, local_size, local_sha),
        ("hive-safe", hive_local, hive_path, hive_size, hive_sha),
    ):
        hdfs_size = int(run(["hdfs", "dfs", "-stat", "%b", hdfs_path]).strip().splitlines()[-1])
        hdfs_sha = sha256_hdfs(hdfs_path)
        ok = hdfs_size == size and hdfs_sha == sha
        checks.append({"label": label, "local": str(local_path), "hdfs": hdfs_path,
                       "local_bytes": size, "hdfs_bytes": hdfs_size,
                       "sha256": sha, "sha_match": hdfs_sha == sha, "ok": ok})
        print(f"      {label:<9} size {'=' if hdfs_size == size else '!='} local, "
              f"sha256 {'match' if hdfs_sha == sha else 'MISMATCH'}")
        if not ok:
            raise SystemExit(f"FAILED: {hdfs_path} differs from {local_path}")

    # 5. Blocks and replication -----------------------------------------------
    print("[5/6] Blocks and replication (hdfs fsck)")
    stat_fmt = "%o %r"  # block size, replication
    block_size, replication = map(int, run(["hdfs", "dfs", "-stat", stat_fmt, landing_path]).split()[-2:])
    fs_landing = fsck(landing_path)
    fs_hive = fsck(hive_path)
    for fs in (fs_landing, fs_hive):
        print(f"      {fs['path']}: {fs['total_blocks']} block(s), replication {fs['target_replication']}, "
              f"{fs['status']}, under-replicated {fs['under_replicated']}")
        if fs["status"] != "HEALTHY":
            raise SystemExit(f"FAILED: fsck reports {fs['status']} for {fs['path']}\n{fs['raw']}")
    report = run(["hdfs", "dfsadmin", "-report"], check=False)
    live = re.search(r"Live datanodes \((\d+)\)", report)
    live_datanodes = int(live.group(1)) if live else None
    cap = re.search(r"Configured Capacity: \d+ \(([^)]+)\)", report)
    used = re.search(r"DFS Used: \d+ \(([^)]+)\)", report)

    # 6. Demo: splitting and under-replication --------------------------------
    demo = None
    if not args.skip_demo:
        demo_mb = max(1, min(DEMO_MAX_BLOCK_MB, local_size // (4 * 1024 * 1024)))
        print(f"[6/6] Demo: same file with a {demo_mb} MB block size, then replication raised to 3")
        run(["hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", DEMO_DIR], check=False)
        demo_path, _ = put(src, DEMO_DIR, src.name, ["-D", f"dfs.blocksize={demo_mb * 1024 * 1024}"])
        fs_split = fsck(demo_path)
        run(["hdfs", "dfs", "-setrep", "3", demo_path])
        fs_under = fsck(demo_path)
        run(["hdfs", "dfs", "-rm", "-r", "-skipTrash", DEMO_DIR])
        demo = {"block_mb": demo_mb, "split": fs_split, "under": fs_under}
        print(f"      {demo_mb} MB blocks -> {fs_split['total_blocks']} blocks; "
              f"at replication 3: {fs_under['under_replicated']} under-replicated, "
              f"{fs_under['missing_replicas']} missing replicas (demo copy removed)")
    else:
        print("[6/6] Demo skipped")

    # Outputs -------------------------------------------------------------------
    for name, fs in (("fsck_landing.txt", fs_landing), ("fsck_hive.txt", fs_hive)):
        (out_dir / name).write_text(fs["raw"])
    (out_dir / "dfsadmin_report.txt").write_text(report)

    manifest = {
        "generated": datetime.now().isoformat(timespec="seconds"),
        "source_file": str(src), "records": records, "header": header,
        "hdfs_landing": landing_path, "hdfs_hive": hive_path,
        "hive_records": hive_records, "hive_header": hive_header,
        "block_size": block_size, "replication": replication,
    }
    Path(args.manifest).write_text(json.dumps(manifest, indent=2))

    doc = build_doc(src, records, lines, header, local_size, hive_records, hive_lines,
                    hive_header, hive_size, checks, landing_secs, hive_secs,
                    block_size, replication, fs_landing, fs_hive, live_datanodes,
                    cap.group(1) if cap else "?", used.group(1) if used else "?", demo)
    Path(args.doc).parent.mkdir(parents=True, exist_ok=True)
    Path(args.doc).write_text(doc)

    print(f"\nD2 DONE: {records:,} postings in HDFS, verified, replication {replication}, healthy.")
    print(f"  report   {args.doc}")
    print(f"  manifest {args.manifest}")
    print(f"  Hive must return {hive_records:,} for SELECT COUNT(*) FROM jobs_raw")


def build_doc(src, records, lines, header, size, h_records, h_lines, h_header, h_size,
              checks, l_secs, h_secs, block_size, replication, fs_l, fs_h, live,
              capacity, used, demo) -> str:
    L: list[str] = []
    a = L.append
    a("# D2 — Dataset in HDFS: blocks and replication (Pragna)\n")
    a(f"Generated {datetime.now():%d %B %Y, %H:%M} by `src/hdfs_load.py`. "
      "Status: **done**: both copies in HDFS, byte-identical to the source, every block healthy.\n")

    a("## What was uploaded\n")
    a("| | Original | Hive-safe copy |")
    a("|---|---|---|")
    a(f"| Local file | `{src.name}` | `{src.stem}_hive.csv` |")
    a(f"| HDFS path | `{fs_l['path']}` | `{fs_h['path']}` |")
    a(f"| Records (excluding header) | {records:,} | {h_records:,} |")
    a(f"| Physical lines | {lines:,} | {h_lines:,} |")
    a(f"| Columns | {len(header)} | {len(h_header)} |")
    a(f"| Size | {human(size)} | {human(h_size)} |")
    a(f"| Upload time | {l_secs:.1f} s | {h_secs:.1f} s |")
    a(f"| Read by | Spark (`multiLine` CSV), D3 onwards | Hive external table `jobs_raw` (D3) |")
    a("")
    extra = lines - 1 - records
    a("**Why two copies.** "
      + (f"The original has {lines:,} lines for {records:,} records: {extra:,} extra line breaks sit "
         "inside quoted job descriptions and titles. " if extra > 0 else "")
      + "Spark's CSV reader with `multiLine` handles quoted line breaks, so Spark reads the original "
      "and keeps the descriptions. Hive's text input splits on every newline *before* the CSV SerDe "
      "sees the row, so it needs one record per line. `src/prepare_hive_csv.py` flattens line breaks "
      f"and drops `jobDescription`, which gives {h_records:,} records on {h_lines - 1:,} lines.\n")

    a("## Integrity check\n")
    a("Each file was streamed back out of HDFS and hashed.\n")
    a("| Copy | Local bytes | HDFS bytes | SHA-256 (first 16) | Match |")
    a("|---|---|---|---|---|")
    for c in checks:
        a(f"| {c['label']} | {c['local_bytes']:,} | {c['hdfs_bytes']:,} | `{c['sha256'][:16]}` | "
          f"{'yes' if c['ok'] else 'NO'} |")
    a("")

    a("## Blocks\n")
    a(f"Block size: **{human(block_size)}** (`dfs.blocksize`, the Hadoop default). "
      "A file is cut into fixed-size blocks and each block is stored and replicated independently; "
      "the last block is only as large as the remaining data.\n")
    for fs in (fs_l, fs_h):
        a(f"`{fs['path']}`: **{fs['total_blocks']} block(s)**\n")
        a("| # | Block ID | Size | Live replicas | Stored on |")
        a("|---|---|---|---|---|")
        for i, b in enumerate(fs["blocks"]):
            a(f"| {i} | `{b['block']}` | {human(b['bytes'])} | {b['live_replicas']} | {', '.join(b['datanodes'])} |")
        a("")
    a("Blocks are also the unit of parallelism: by default a MapReduce job gets one input split, "
      f"and so one map task, per block. The original file therefore starts {fs_l['total_blocks']} map "
      "task(s) in D6-D7"
      + (f"; the {demo['block_mb']} MB demo below shows the same file spread across more.\n" if demo else ".\n"))

    a("## Replication\n")
    a("| Check | Value |")
    a("|---|---|")
    a(f"| Live DataNodes | {live} |")
    a(f"| Default replication factor (`dfs.replication`) | {fs_l['default_replication']} |")
    a(f"| Replication of the uploaded files | {replication} |")
    a(f"| Under-replicated blocks | {fs_l['under_replicated'] + fs_h['under_replicated']} |")
    a(f"| Missing replicas | {fs_l['missing_replicas'] + fs_h['missing_replicas']} |")
    a(f"| fsck status | {fs_l['status']} / {fs_h['status']} |")
    a(f"| HDFS capacity / used | {capacity} / {used} |")
    a("")
    a("The cluster has one DataNode, so replication is set to 1: a second copy of a block would have "
      "to live on a second machine. On a production cluster the default is 3 (two copies on one rack, "
      "one on another), which lets HDFS lose a whole node without losing data. The demo below shows "
      "exactly what HDFS reports when asked for more replicas than it has DataNodes.\n")

    if demo:
        s, u = demo["split"], demo["under"]
        a(f"## Demo: splitting and under-replication\n")
        a(f"The original file was uploaded a second time with `-D dfs.blocksize={demo['block_mb']}m` "
          f"to make the split visible, then its replication was raised with `hdfs dfs -setrep 3`. "
          "The copy was deleted afterwards.\n")
        a(f"| | Block size {demo['block_mb']} MB, replication 1 | After `setrep 3` |")
        a("|---|---|---|")
        a(f"| Blocks | {s['total_blocks']} | {u['total_blocks']} |")
        a(f"| Target replication | {s['target_replication']} | {u['target_replication']} |")
        a(f"| Under-replicated blocks | {s['under_replicated']} | {u['under_replicated']} |")
        a(f"| Missing replicas | {s['missing_replicas']} | {u['missing_replicas']} |")
        a(f"| fsck status | {s['status']} | {u['status']} |")
        a("")
        a(f"With {demo['block_mb']} MB blocks the same file becomes {s['total_blocks']} "
          f"block{'s' if s['total_blocks'] != 1 else ''} instead of {fs_l['total_blocks']}. "
          f"Asking for 3 replicas on a 1-DataNode cluster leaves every block under-replicated "
          f"({u['missing_replicas']} replicas missing), but fsck still calls the file "
          f"{u['status']}: the data is all there, it just has less redundancy than requested. "
          "HDFS would copy the missing replicas automatically as soon as more DataNodes joined.\n")

    a("## Reproduce\n")
    a("```bash")
    a("source cluster/env.sh && bash cluster/start_cluster.sh")
    a("python3 src/hdfs_load.py")
    a(f"hdfs fsck {fs_l['path']} -files -blocks -locations")
    a("```\n")
    a("Raw `fsck` and `dfsadmin -report` output is saved under `out/d2/`.\n")
    a("## Hand-off\n")
    a(f"- **Preethi (D3 Hive):** `{fs_h['path'].rsplit('/', 1)[0]}` holds exactly one file. "
      f"`SELECT COUNT(*) FROM jobs_raw` must return **{h_records:,}**.")
    a(f"- **D3 Spark:** reads `hdfs://{fs_l['path']}` and checks it against {records:,} records "
      "(`src/spark_read_check.py`).")
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    main()
