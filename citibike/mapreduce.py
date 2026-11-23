from datetime import datetime, timezone
import json
import math
from pathlib import Path
import re
import subprocess
import sys
import time
from pymongo import ReplaceOne
from .cleaning import POLICY_VERSION
from .hdfs import (
    ensure_hadoop,
    hadoop_env,
    run_hadoop_cmd,
    streaming_jar_path,
    upload_dataset_to_hdfs,
)
from .locking import database_lock
from .settings import CSV_DIR, HDFS_BASE

PACKAGE_DIR = Path(__file__).resolve().parent


def _stddev(n: int, m2: float) -> float:
    if n <= 0 or m2 <= 0.0:
        return 0.0
    return math.sqrt(m2 / n)


def parse_mapreduce_output(raw_text: str) -> dict:
    summary = None
    quality = {}
    hours = []
    weekdays = []
    months = []
    users = []
    bikes = []
    days = []
    stations = []

    for raw_line in raw_text.splitlines():
        line = raw_line.strip()
        if not line or "\t" not in line:
            continue
        key, raw_payload = line.split("\t", 1)
        cat, subkey = key.split("|", 1)
        payload = json.loads(raw_payload)

        if cat == "SUMMARY":
            n, mean_min, m2_min, min_start, max_start, miss_start, miss_end = payload
            summary = {
                "count": n,
                "mean_minutes": mean_min,
                "stddev_minutes": _stddev(n, m2_min),
                "min_started_at": min_start,
                "max_started_at": max_start,
                "missing_start_station": miss_start,
                "missing_end_station": miss_end,
            }
        elif cat == "QUALITY":
            quality[subkey] = int(payload)
        elif cat == "HOUR":
            n, mean_min, m2_min = payload
            hours.append(
                {
                    "_id": int(subkey),
                    "count": n,
                    "mean_minutes": mean_min,
                    "stddev_minutes": _stddev(n, m2_min),
                }
            )
        elif cat == "WEEKDAY":
            n, mean_min, m2_min = payload
            weekdays.append(
                {
                    "_id": int(subkey),
                    "count": n,
                    "mean_minutes": mean_min,
                    "stddev_minutes": _stddev(n, m2_min),
                }
            )
        elif cat == "MONTH":
            n, mean_min, m2_min = payload
            months.append(
                {
                    "_id": int(subkey),
                    "count": n,
                    "mean_minutes": mean_min,
                    "stddev_minutes": _stddev(n, m2_min),
                }
            )
        elif cat == "USER":
            n, mean_min, m2_min = payload
            users.append(
                {
                    "_id": subkey,
                    "count": n,
                    "mean_minutes": mean_min,
                    "stddev_minutes": _stddev(n, m2_min),
                }
            )
        elif cat == "BIKE":
            n, mean_min, m2_min = payload
            bikes.append(
                {
                    "_id": subkey,
                    "count": n,
                    "mean_minutes": mean_min,
                    "stddev_minutes": _stddev(n, m2_min),
                }
            )
        elif cat == "DAY":
            n, mean_min, m2_min, m_cnt, c_cnt, e_cnt = payload
            days.append(
                {
                    "_id": subkey,
                    "date": subkey,
                    "count": n,
                    "mean_minutes": mean_min,
                    "stddev_minutes": _stddev(n, m2_min),
                    "member_count": m_cnt,
                    "casual_count": c_cnt,
                    "electric_count": e_cnt,
                }
            )
        elif cat == "STATION":
            n, mean_min, m2_min, name = payload
            stations.append(
                {
                    "_id": subkey,
                    "name": name,
                    "count": n,
                    "mean_minutes": mean_min,
                }
            )

    if not summary or summary["count"] == 0:
        raise RuntimeError("Zadanie Hadoop MapReduce nie zwróciło żadnych poprawnych przejazdów.")

    hours.sort(key=lambda x: x["_id"])
    weekdays.sort(key=lambda x: x["_id"])
    months.sort(key=lambda x: x["_id"])
    users.sort(key=lambda x: x["_id"])
    bikes.sort(key=lambda x: (-x["count"], x["_id"]))
    days.sort(key=lambda x: x["_id"])
    stations.sort(key=lambda x: (-x["count"], x["_id"]))

    return {
        "summary": summary,
        "quality": quality,
        "hours": hours,
        "weekdays": weekdays,
        "months": months,
        "users": users,
        "bikes": bikes,
        "days": days,
        "stations": stations[:15],
        "total_distinct_stations": len(stations),
    }


def run_mapreduce_pipeline(
    databases: list[tuple[str, object]],
    mode: str = "full",
    limit: int = None,
    csv_dir: Path = CSV_DIR,
    force_upload: bool = False,
) -> dict:
    hadoop_home = ensure_hadoop()
    hdfs_info = upload_dataset_to_hdfs(mode=mode, limit=limit, csv_dir=csv_dir, force=force_upload)
    hdfs_input_dir = hdfs_info["hdfs_dir"]
    hdfs_output_dir = (
        f"{HDFS_BASE}/sample_{limit}/mapreduce_out"
        if mode == "sample"
        else f"{HDFS_BASE}/mapreduce_out"
    )

    run_hadoop_cmd(["hdfs", "dfs", "-rm", "-r", "-f", hdfs_output_dir], check=False)

    jar = streaming_jar_path(hadoop_home)
    python_exec = sys.executable
    shipped_files = [
        PACKAGE_DIR / "cleaning.py",
        PACKAGE_DIR / "mr_mapper.py",
        PACKAGE_DIR / "mr_reducer.py",
    ]
    split_max = 67_108_864 if mode == "sample" else 536_870_912

    cmd = [
        "hadoop",
        "jar",
        str(jar),
        "-D",
        f"mapreduce.job.name=citibike-2023-{mode}",
        "-D",
        "mapreduce.job.reduces=1",
        "-D",
        f"mapreduce.input.fileinputformat.split.maxsize={split_max}",
        "-D",
        "stream.map.input.ignoreKey=true",
        "-files",
        ",".join(str(p) for p in shipped_files),
        "-inputformat",
        "org.apache.hadoop.mapred.lib.CombineTextInputFormat",
        "-mapper",
        f"{python_exec} mr_mapper.py",
        "-combiner",
        f"{python_exec} mr_reducer.py",
        "-reducer",
        f"{python_exec} mr_reducer.py",
        "-input",
        f"{hdfs_input_dir}/*.csv",
        "-output",
        hdfs_output_dir,
    ]

    print(f"Uruchamianie zadania Hadoop MapReduce (Streaming) na {hdfs_input_dir}...", flush=True)
    started = time.monotonic()
    env = hadoop_env()
    proc = subprocess.Popen(
        cmd,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    yarn_app_id = None
    log_tail = []
    for line in proc.stdout:
        stripped = line.rstrip()
        log_tail.append(stripped)
        if len(log_tail) > 40:
            log_tail.pop(0)
        app_match = re.search(r"(application_\d+_\d+)", stripped)
        if app_match and yarn_app_id is None:
            yarn_app_id = app_match.group(1)
            print(f"Zadanie YARN przyjęte: {yarn_app_id}", flush=True)
        if "map " in stripped and "reduce " in stripped:
            print(f"  {stripped}", flush=True)

    returncode = proc.wait()
    elapsed_sec = round(time.monotonic() - started, 2)
    if returncode != 0:
        details = "\n".join(log_tail[-20:])
        raise RuntimeError(f"Zadanie Hadoop MapReduce zakończyło się błędem (kod {returncode}):\n{details}")

    cat_res = run_hadoop_cmd(["hdfs", "dfs", "-cat", f"{hdfs_output_dir}/part-*"], timeout=60)
    parsed = parse_mapreduce_output(cat_res.stdout)

    now = datetime.now(timezone.utc)
    run_id = f"mr_{mode}_{limit or 'all'}"
    run_metadata = {
        "_id": run_id,
        "engine": "hadoop_streaming_mapreduce",
        "yarn_application_id": yarn_app_id,
        "mode": mode,
        "limit": limit,
        "policy_version": POLICY_VERSION,
        "hdfs_input_dir": hdfs_input_dir,
        "hdfs_output_dir": hdfs_output_dir,
        "hdfs_bytes": hdfs_info["total_bytes"],
        "hdfs_files_count": hdfs_info["files_count"],
        "elapsed_seconds": elapsed_sec,
        "quality": parsed["quality"],
        "valid_trips": parsed["summary"]["count"],
        "distinct_stations": parsed["total_distinct_stations"],
        "completed_at": now,
    }

    source_files = [
        {"name": p.name, "bytes": p.stat().st_size}
        for p in sorted(csv_dir.glob("*.csv"))
    ]

    for target_label, db in databases:
        with database_lock(db):
            db.metadata.update_one(
                {"_id": "dataset"},
                {
                    "$set": {
                        "mode": mode,
                        "limit": limit,
                        "engine": "hadoop_streaming_mapreduce",
                        "policy_version": POLICY_VERSION,
                        "hdfs_uri": hdfs_info["hdfs_uri"],
                        "hdfs_input_dir": hdfs_input_dir,
                        "hdfs_output_dir": hdfs_output_dir,
                        "hdfs_bytes": hdfs_info["total_bytes"],
                        "source_files": source_files,
                        "status": "complete",
                        "yarn_application_id": yarn_app_id,
                        "elapsed_seconds": elapsed_sec,
                        "updated_at": now,
                    },
                    "$setOnInsert": {"created_at": now},
                },
                upsert=True,
            )
            db.mapreduce_runs.replace_one({"_id": run_id}, run_metadata, upsert=True)
            result_ops = [
                ReplaceOne({"_id": key}, {"_id": key, "data": val, "updated_at": now}, upsert=True)
                for key, val in parsed.items()
            ]
            db.results.bulk_write(result_ops, ordered=False)
            print(
                f"Zapisano wyniki MapReduce i metadane w [{target_label}:{db.name}] "
                f"(przejazdy: {parsed['summary']['count']:,}, czas MapReduce: {elapsed_sec:.1f}s).",
                flush=True,
            )

    return {**parsed, "mapreduce_run": run_metadata, "hdfs": hdfs_info}
