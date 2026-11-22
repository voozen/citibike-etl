from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
import itertools
import os
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import threading
import time
from xml.sax.saxutils import escape
import requests
from .settings import (
    CSV_DIR,
    HADOOP_FALLBACK_URL,
    HADOOP_RUNTIME,
    HADOOP_URL,
    HADOOP_VERSION,
    HDFS_BASE,
    HDFS_URI,
)

PART_SIZE = 32 * 1024 * 1024
DOWNLOAD_WORKERS = 6


def find_java_home() -> Path:
    env_java = os.environ.get("JAVA_HOME")
    if env_java and (Path(env_java) / "bin" / "java").exists():
        return Path(env_java)
    preferred = [
        Path("/usr/lib/jvm/java-17-openjdk-amd64"),
        Path("/usr/lib/jvm/java-17-openjdk-arm64"),
        Path("/usr/lib/jvm/java-11-openjdk-amd64"),
        Path("/usr/lib/jvm/default-java"),
    ]
    for candidate in preferred:
        if (candidate / "bin" / "java").exists():
            return candidate
    java_bin = shutil.which("java")
    if not java_bin:
        raise RuntimeError("Nie znaleziono środowiska Java (wymagane OpenJDK 11/17 dla Hadoop).")
    resolved = Path(java_bin).resolve()
    return resolved.parent.parent


def _download_hadoop_tarball(target: Path):
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_suffix(".tar.gz.part")
    urls = [HADOOP_URL, HADOOP_FALLBACK_URL]
    for url in urls:
        try:
            with requests.Session() as session:
                head = session.head(url, timeout=30, allow_redirects=True)
                head.raise_for_status()
                expected = int(head.headers["Content-Length"])
                accept_ranges = head.headers.get("Accept-Ranges", "").lower() == "bytes"
                print(f"Pobieranie Apache Hadoop {HADOOP_VERSION} ({expected / 1e6:.1f} MB) z {url}...", flush=True)

                if accept_ranges and expected >= PART_SIZE * 2:
                    with partial.open("wb") as out:
                        out.truncate(expected)
                    ranges = [
                        (s, min(s + PART_SIZE - 1, expected - 1))
                        for s in range(0, expected, PART_SIZE)
                    ]
                    done = 0
                    last = time.monotonic()
                    lock = threading.Lock()

                    def fetch_part(start, end):
                        nonlocal done, last
                        for attempt in range(1, 5):
                            try:
                                with requests.get(
                                    url,
                                    headers={"Range": f"bytes={start}-{end}"},
                                    stream=True,
                                    timeout=(20, 60),
                                ) as resp:
                                    resp.raise_for_status()
                                    pos = start
                                    with partial.open("r+b") as fh:
                                        fh.seek(start)
                                        for chunk in resp.iter_content(2 * 1024 * 1024):
                                            fh.write(chunk)
                                            pos += len(chunk)
                                            with lock:
                                                done += len(chunk)
                                                now = time.monotonic()
                                                if now - last > 4:
                                                    print(
                                                        f"Hadoop: {done / 1e6:.0f}/{expected / 1e6:.0f} MB ({100 * done / expected:.0f}%)",
                                                        flush=True,
                                                    )
                                                    last = now
                                    if pos == end + 1:
                                        return
                            except requests.RequestException:
                                if attempt == 4:
                                    raise
                                time.sleep(attempt)

                    with ThreadPoolExecutor(max_workers=DOWNLOAD_WORKERS) as pool:
                        futures = [pool.submit(fetch_part, s, e) for s, e in ranges]
                        for f in as_completed(futures):
                            f.result()
                else:
                    with session.get(url, stream=True, timeout=(30, 120)) as resp:
                        resp.raise_for_status()
                        with partial.open("wb") as out:
                            shutil.copyfileobj(resp.raw, out, length=2 * 1024 * 1024)

                if partial.stat().st_size != expected:
                    raise RuntimeError("Niepełne archiwum Hadoop.")
                partial.replace(target)
                return target
        except Exception as exc:
            partial.unlink(missing_ok=True)
            last_err = exc
    raise RuntimeError(f"Nie udało się pobrać Apache Hadoop {HADOOP_VERSION}: {last_err}")


def ensure_hadoop_home() -> Path:
    env_home = os.environ.get("HADOOP_HOME")
    if env_home and (Path(env_home) / "bin" / "hdfs").exists():
        return Path(env_home)

    hadoop_home = HADOOP_RUNTIME / f"hadoop-{HADOOP_VERSION}"
    if (hadoop_home / "bin" / "hdfs").exists():
        return hadoop_home

    tarball = HADOOP_RUNTIME / f"hadoop-{HADOOP_VERSION}.tar.gz"
    if not tarball.exists():
        _download_hadoop_tarball(tarball)

    print(f"Rozpakowywanie Apache Hadoop {HADOOP_VERSION} do {HADOOP_RUNTIME}...", flush=True)
    with tarfile.open(tarball, "r:gz") as archive:
        for member in archive.getmembers():
            member_path = (HADOOP_RUNTIME / member.name).resolve()
            if not str(member_path).startswith(str(HADOOP_RUNTIME.resolve())):
                raise ValueError(f"Niebezpieczna ścieżka w archiwum tar: {member.name}")
        archive.extractall(HADOOP_RUNTIME, filter="fully_trusted")

    if not (hadoop_home / "bin" / "hdfs").exists():
        raise RuntimeError(f"Nie znaleziono bin/hdfs po rozpakowaniu w {hadoop_home}.")
    tarball.unlink(missing_ok=True)
    return hadoop_home


def _write_xml(path: Path, properties: dict[str, str]):
    items = "\n".join(
        f"  <property><name>{escape(k)}</name><value>{escape(str(v))}</value></property>"
        for k, v in properties.items()
    )
    content = f'<?xml version="1.0" encoding="UTF-8"?>\n<configuration>\n{items}\n</configuration>\n'
    path.write_text(content, encoding="utf-8")


def hadoop_env() -> dict[str, str]:
    hadoop_home = ensure_hadoop_home()
    java_home = find_java_home()
    pid_dir = HADOOP_RUNTIME / "pids"
    log_dir = HADOOP_RUNTIME / "logs"
    pid_dir.mkdir(parents=True, exist_ok=True)
    log_dir.mkdir(parents=True, exist_ok=True)

    env = os.environ.copy()
    env["JAVA_HOME"] = str(java_home)
    env["HADOOP_HOME"] = str(hadoop_home)
    env["HADOOP_MAPRED_HOME"] = str(hadoop_home)
    env["HADOOP_COMMON_HOME"] = str(hadoop_home)
    env["HADOOP_HDFS_HOME"] = str(hadoop_home)
    env["YARN_HOME"] = str(hadoop_home)
    env["HADOOP_CONF_DIR"] = str(hadoop_home / "etc" / "hadoop")
    env["HADOOP_PID_DIR"] = str(pid_dir)
    env["HADOOP_LOG_DIR"] = str(log_dir)
    env["PATH"] = f"{hadoop_home / 'bin'}:{hadoop_home / 'sbin'}:{java_home / 'bin'}:{env.get('PATH', '')}"
    return env


def configure_pseudo_cluster(hadoop_home: Path):
    conf_dir = hadoop_home / "etc" / "hadoop"
    java_home = find_java_home()
    dfs_name = HADOOP_RUNTIME / "dfs" / "name"
    dfs_data = HADOOP_RUNTIME / "dfs" / "data"
    tmp_dir = HADOOP_RUNTIME / "tmp"
    pid_dir = HADOOP_RUNTIME / "pids"
    log_dir = HADOOP_RUNTIME / "logs"
    for d in (dfs_name, dfs_data, tmp_dir, pid_dir, log_dir):
        d.mkdir(parents=True, exist_ok=True)

    _write_xml(
        conf_dir / "core-site.xml",
        {
            "fs.defaultFS": HDFS_URI,
            "hadoop.tmp.dir": str(tmp_dir),
        },
    )
    _write_xml(
        conf_dir / "hdfs-site.xml",
        {
            "dfs.replication": "1",
            "dfs.namenode.name.dir": dfs_name.as_uri(),
            "dfs.datanode.data.dir": dfs_data.as_uri(),
            "dfs.namenode.http-address": "127.0.0.1:9870",
            "dfs.datanode.http.address": "127.0.0.1:9864",
            "dfs.datanode.address": "127.0.0.1:9866",
            "dfs.datanode.ipc.address": "127.0.0.1:9867",
            "dfs.permissions.enabled": "false",
        },
    )
    _write_xml(
        conf_dir / "mapred-site.xml",
        {
            "mapreduce.framework.name": "yarn",
            "yarn.app.mapreduce.am.env": f"HADOOP_MAPRED_HOME={hadoop_home}",
            "mapreduce.map.env": f"HADOOP_MAPRED_HOME={hadoop_home}",
            "mapreduce.reduce.env": f"HADOOP_MAPRED_HOME={hadoop_home}",
            "mapreduce.map.memory.mb": "1024",
            "mapreduce.reduce.memory.mb": "1536",
            "mapreduce.map.java.opts": "-Xmx768m",
            "mapreduce.reduce.java.opts": "-Xmx1152m",
        },
    )
    _write_xml(
        conf_dir / "yarn-site.xml",
        {
            "yarn.nodemanager.aux-services": "mapreduce_shuffle",
            "yarn.resourcemanager.hostname": "127.0.0.1",
            "yarn.resourcemanager.webapp.address": "127.0.0.1:8088",
            "yarn.nodemanager.address": "127.0.0.1:8041",
            "yarn.nodemanager.webapp.address": "127.0.0.1:8042",
            "yarn.nodemanager.resource.memory-mb": "6144",
            "yarn.scheduler.maximum-allocation-mb": "6144",
            "yarn.scheduler.minimum-allocation-mb": "512",
            "yarn.nodemanager.resource.cpu-vcores": "4",
            "yarn.nodemanager.vmem-check-enabled": "false",
            "yarn.nodemanager.disk-health-checker.max-disk-utilization-per-disk-percentage": "96.0",
        },
    )

    env_sh = conf_dir / "hadoop-env.sh"
    marker = "# CITIBIKE_CUSTOM_ENV"
    existing = env_sh.read_text(encoding="utf-8") if env_sh.exists() else ""
    if marker not in existing:
        addition = (
            f"\n{marker}\n"
            f'export JAVA_HOME="{java_home}"\n'
            f'export HADOOP_PID_DIR="{pid_dir}"\n'
            f'export HADOOP_LOG_DIR="{log_dir}"\n'
        )
        env_sh.write_text(existing + addition, encoding="utf-8")


def run_hadoop_cmd(args: list[str], check: bool = True, timeout: int = 300) -> subprocess.CompletedProcess:
    env = hadoop_env()
    return subprocess.run(
        args,
        env=env,
        check=check,
        text=True,
        capture_output=True,
        timeout=timeout,
    )


def hdfs_ready() -> bool:
    try:
        res = run_hadoop_cmd(["hdfs", "dfsadmin", "-report"], check=False, timeout=12)
        return res.returncode == 0 and "Live datanodes (1)" in res.stdout
    except Exception:
        return False


def yarn_ready() -> bool:
    try:
        res = run_hadoop_cmd(["yarn", "node", "-list"], check=False, timeout=12)
        return res.returncode == 0 and "RUNNING" in res.stdout
    except Exception:
        return False


def ensure_hadoop() -> Path:
    hadoop_home = ensure_hadoop_home()
    configure_pseudo_cluster(hadoop_home)

    if hdfs_ready() and yarn_ready():
        return hadoop_home

    version_file = HADOOP_RUNTIME / "dfs" / "name" / "current" / "VERSION"
    if not version_file.exists():
        print("Formatowanie systemu plików HDFS (NameNode)...", flush=True)
        run_hadoop_cmd(["hdfs", "namenode", "-format", "-nonInteractive", "-force"], timeout=60)

    print("Uruchamianie demonów HDFS (NameNode, DataNode) oraz YARN (ResourceManager, NodeManager)...", flush=True)
    run_hadoop_cmd(["hdfs", "--daemon", "start", "namenode"], check=False)
    run_hadoop_cmd(["hdfs", "--daemon", "start", "datanode"], check=False)
    run_hadoop_cmd(["yarn", "--daemon", "start", "resourcemanager"], check=False)
    run_hadoop_cmd(["yarn", "--daemon", "start", "nodemanager"], check=False)

    for _ in range(30):
        if hdfs_ready() and yarn_ready():
            run_hadoop_cmd(["hdfs", "dfsadmin", "-safemode", "wait"], check=False, timeout=30)
            print(
                "Klaster Hadoop gotowy (HDFS UI: http://127.0.0.1:9870 | YARN UI: http://127.0.0.1:8088).",
                flush=True,
            )
            return hadoop_home
        time.sleep(1.5)

    raise RuntimeError(
        f"Klaster Hadoop (HDFS/YARN) nie osiągnął stanu gotowości. Sprawdź logi w {HADOOP_RUNTIME / 'logs'}."
    )


def stop_hadoop():
    if not (HADOOP_RUNTIME / f"hadoop-{HADOOP_VERSION}" / "bin" / "hdfs").exists():
        return
    for cmd in (
        ["yarn", "--daemon", "stop", "nodemanager"],
        ["yarn", "--daemon", "stop", "resourcemanager"],
        ["hdfs", "--daemon", "stop", "datanode"],
        ["hdfs", "--daemon", "stop", "namenode"],
    ):
        run_hadoop_cmd(cmd, check=False, timeout=30)


def streaming_jar_path(hadoop_home: Path = None) -> Path:
    home = hadoop_home or ensure_hadoop_home()
    matches = sorted((home / "share" / "hadoop" / "tools" / "lib").glob("hadoop-streaming-*.jar"))
    if not matches:
        raise RuntimeError(f"Nie znaleziono pliku hadoop-streaming-*.jar w {home}.")
    return matches[0]


def list_hdfs_files(hdfs_dir: str) -> dict[str, int]:
    res = run_hadoop_cmd(["hdfs", "dfs", "-stat", "%n\t%b", f"{hdfs_dir}/*"], check=False, timeout=30)
    if res.returncode != 0:
        return {}
    files = {}
    for line in res.stdout.splitlines():
        if "\t" in line:
            name, size = line.strip().split("\t", 1)
            files[name] = int(size)
    return files


def prepare_sample_csv(limit: int, csv_dir: Path = CSV_DIR) -> Path:
    files = sorted(csv_dir.glob("*.csv"))
    if not files:
        raise RuntimeError("Brak plików CSV. Wykonaj najpierw download i extract.")
    sample_dir = HADOOP_RUNTIME / "sample_staging"
    sample_dir.mkdir(parents=True, exist_ok=True)
    sample_file = sample_dir / f"sample_{limit}.csv"

    written = 0
    header_written = False
    with sample_file.open("w", encoding="utf-8", newline="") as out_stream:
        writer = None
        for src in files:
            if written >= limit:
                break
            with src.open(encoding="utf-8-sig", newline="") as in_stream:
                reader = csv.reader(in_stream)
                header = next(reader, None)
                if not header:
                    continue
                if not header_written:
                    writer = csv.writer(out_stream)
                    writer.writerow(header)
                    header_written = True
                remaining = limit - written
                for row in itertools.islice(reader, remaining):
                    writer.writerow(row)
                    written += 1
    return sample_file


def upload_dataset_to_hdfs(mode: str = "full", limit: int = None, csv_dir: Path = CSV_DIR, force: bool = False) -> dict:
    ensure_hadoop()
    if mode == "sample":
        if not limit or limit <= 0:
            raise ValueError("Dla trybu sample wymagany jest dodatni limit wierszy.")
        sample_csv = prepare_sample_csv(limit, csv_dir=csv_dir)
        local_files = [sample_csv]
        hdfs_dir = f"{HDFS_BASE}/sample_{limit}/raw"
    else:
        local_files = sorted(csv_dir.glob("*.csv"))
        if not local_files:
            raise RuntimeError("Brak rozpakowanych plików CSV do wgrania do HDFS.")
        hdfs_dir = f"{HDFS_BASE}/raw"

    run_hadoop_cmd(["hdfs", "dfs", "-mkdir", "-p", hdfs_dir])
    existing = {} if force else list_hdfs_files(hdfs_dir)

    to_upload = [
        path for path in local_files if existing.get(path.name) != path.stat().st_size
    ]
    skipped = len(local_files) - len(to_upload)

    if to_upload:
        total_upload_mb = sum(p.stat().st_size for p in to_upload) / 1e6
        print(
            f"Wgrywanie {len(to_upload)} plików CSV ({total_upload_mb:,.1f} MB) do HDFS ({hdfs_dir})...",
            flush=True,
        )
        run_hadoop_cmd(
            ["hdfs", "dfs", "-put", "-f", *[str(p) for p in to_upload], f"{hdfs_dir}/"],
            timeout=900,
        )
    else:
        print(
            f"HDFS ({hdfs_dir}): wszystkie pliki ({skipped}) są już obecne i mają zgodny rozmiar – pomijanie.",
            flush=True,
        )

    final_files = list_hdfs_files(hdfs_dir)
    total_bytes = sum(final_files.values())
    return {
        "hdfs_uri": HDFS_URI,
        "hdfs_dir": hdfs_dir,
        "files_count": len(final_files),
        "uploaded_now": len(to_upload),
        "skipped_existing": skipped,
        "total_bytes": total_bytes,
        "total_gb": round(total_bytes / 1e9, 3),
    }


def hdfs_status() -> dict:
    ready_hdfs = hdfs_ready()
    ready_yarn = yarn_ready()
    if not ready_hdfs:
        return {
            "hdfs_running": False,
            "yarn_running": ready_yarn,
            "hdfs_uri": HDFS_URI,
        }
    files = list_hdfs_files(f"{HDFS_BASE}/raw")
    total_bytes = sum(files.values())
    report = run_hadoop_cmd(["hdfs", "dfsadmin", "-report"], check=False, timeout=12).stdout
    used_match = re.search(r"DFS Used:\s*(\d+)", report)
    return {
        "hdfs_running": True,
        "yarn_running": ready_yarn,
        "hdfs_uri": HDFS_URI,
        "namenode_ui": "http://127.0.0.1:9870",
        "yarn_ui": "http://127.0.0.1:8088",
        "raw_dir": f"{HDFS_BASE}/raw",
        "raw_csv_files": len(files),
        "raw_csv_bytes": total_bytes,
        "raw_csv_gb": round(total_bytes / 1e9, 3),
        "dfs_used_bytes": int(used_match.group(1)) if used_match else total_bytes,
    }
