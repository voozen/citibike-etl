from contextlib import contextmanager
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import subprocess
import time
from urllib.parse import quote_plus
from pymongo import MongoClient, ReplaceOne
from pymongo.errors import PyMongoError
from .settings import (
    ATLAS_DATABASE,
    ATLAS_URI,
    LOCAL_MONGO_PORT,
    MONGO_CACHE_GB,
    MONGO_PASSWORD,
    MONGO_TLS_CA,
    MONGO_URI,
    MONGO_USER,
    RUNTIME,
    TLS_DIR,
)


def _chmod_private(path: Path):
    if os.name != "nt" and path.exists():
        path.chmod(0o600)


def ensure_tls_certificates(tls_dir: Path = TLS_DIR):
    ca_pem = tls_dir / "ca.pem"
    server_pem = tls_dir / "server.pem"
    if ca_pem.exists() and server_pem.exists():
        return ca_pem, server_pem

    openssl = shutil.which("openssl")
    if not openssl:
        raise RuntimeError("Nie znaleziono narzędzia openssl wymaganego do wygenerowania certyfikatów TLS.")

    tls_dir.mkdir(parents=True, exist_ok=True)
    ca_key = tls_dir / "ca.key"
    server_key = tls_dir / "server.key"
    server_csr = tls_dir / "server.csr"
    server_crt = tls_dir / "server.crt"
    openssl_cnf = tls_dir / "openssl.cnf"

    openssl_cnf.write_text(
        """[ req ]
default_bits = 2048
prompt = no
default_md = sha256
distinguished_name = dn

[ dn ]
CN = 127.0.0.1

[ ca_ext ]
basicConstraints = critical,CA:TRUE
keyUsage = critical,keyCertSign,cRLSign
subjectKeyIdentifier = hash

[ server_ext ]
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature,keyEncipherment
extendedKeyUsage = serverAuth,clientAuth
subjectAltName = DNS:localhost,IP:127.0.0.1
authorityKeyIdentifier = keyid,issuer
""",
        encoding="utf-8",
    )

    subprocess.run(
        [
            openssl,
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "3650",
            "-keyout",
            str(ca_key),
            "-out",
            str(ca_pem),
            "-subj",
            "/O=CitiBikeBigData/CN=CitiBike-Local-CA",
            "-config",
            str(openssl_cnf),
            "-extensions",
            "ca_ext",
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )

    subprocess.run(
        [
            openssl,
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(server_key),
            "-out",
            str(server_csr),
            "-config",
            str(openssl_cnf),
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )

    subprocess.run(
        [
            openssl,
            "x509",
            "-req",
            "-in",
            str(server_csr),
            "-CA",
            str(ca_pem),
            "-CAkey",
            str(ca_key),
            "-CAcreateserial",
            "-out",
            str(server_crt),
            "-days",
            "825",
            "-extfile",
            str(openssl_cnf),
            "-extensions",
            "server_ext",
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )

    server_pem.write_bytes(server_crt.read_bytes() + b"\n" + server_key.read_bytes())
    _chmod_private(ca_key)
    _chmod_private(server_key)
    _chmod_private(server_pem)
    for temp in (server_csr, server_crt, openssl_cnf, tls_dir / "ca.srl"):
        temp.unlink(missing_ok=True)
    return ca_pem, server_pem


def ensure_local_credentials(tls_dir: Path = TLS_DIR):
    tls_dir.mkdir(parents=True, exist_ok=True)
    creds_file = tls_dir / "credentials.json"
    if MONGO_PASSWORD:
        return MONGO_USER, MONGO_PASSWORD
    if creds_file.exists():
        saved = json.loads(creds_file.read_text(encoding="utf-8"))
        if saved.get("username") == MONGO_USER and saved.get("password"):
            return saved["username"], saved["password"]
    password = secrets.token_urlsafe(24)
    creds_file.write_text(
        json.dumps({"username": MONGO_USER, "password": password}, indent=2),
        encoding="utf-8",
    )
    _chmod_private(creds_file)
    return MONGO_USER, password


def local_mongo_uri():
    if MONGO_URI:
        return MONGO_URI
    user, password = ensure_local_credentials()
    return (
        f"mongodb://{quote_plus(user)}:{quote_plus(password)}@127.0.0.1:{LOCAL_MONGO_PORT}"
        "/?authSource=admin&authMechanism=SCRAM-SHA-256&tls=true"
    )


def local_ca_path():
    if MONGO_TLS_CA:
        return Path(MONGO_TLS_CA)
    ca_pem, _ = ensure_tls_certificates()
    return ca_pem


def client(uri=None, ca_file=None, timeout_ms=4000):
    target_uri = uri or local_mongo_uri()
    kwargs = {"serverSelectionTimeoutMS": timeout_ms, "tz_aware": True}
    if ca_file:
        kwargs["tls"] = True
        kwargs["tlsCAFile"] = str(ca_file)
    elif not MONGO_URI:
        kwargs["tls"] = True
        kwargs["tlsCAFile"] = str(local_ca_path())
    elif "tls=true" in target_uri.lower() or target_uri.startswith("mongodb+srv://"):
        kwargs["tls"] = True
        if MONGO_TLS_CA:
            kwargs["tlsCAFile"] = str(Path(MONGO_TLS_CA))
    return MongoClient(target_uri, **kwargs)


def _find_mongod():
    executable = shutil.which("mongod")
    if not executable and os.name == "nt":
        candidates = sorted(Path("C:/Program Files/MongoDB/Server").glob("*/bin/mongod.exe"), reverse=True)
        executable = str(candidates[0]) if candidates else None
    if not executable:
        raise RuntimeError("Nie znaleziono mongod. Zainstaluj MongoDB Server lub ustaw CITIBIKE_MONGO_URI.")
    return executable


def _stop_process(proc: subprocess.Popen):
    if proc.poll() is not None:
        return
    if os.name == "nt":
        proc.terminate()
    else:
        proc.send_signal(signal.SIGTERM)
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def _bootstrap_local_user(executable: str, dbpath: Path, logpath: Path, user: str, password: str):
    bootstrap_port = LOCAL_MONGO_PORT + 10
    args = [
        executable,
        "--dbpath",
        str(dbpath),
        "--port",
        str(bootstrap_port),
        "--bind_ip",
        "127.0.0.1",
        "--wiredTigerCacheSizeGB",
        str(MONGO_CACHE_GB),
        "--logpath",
        str(logpath),
        "--logappend",
    ]
    proc = subprocess.Popen(
        args,
        creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        for _ in range(30):
            temp_client = MongoClient(
                f"mongodb://127.0.0.1:{bootstrap_port}",
                serverSelectionTimeoutMS=1500,
            )
            try:
                temp_client.admin.command("ping")
                existing = temp_client.admin.command("usersInfo", user).get("users", [])
                roles = [
                    {"role": "userAdminAnyDatabase", "db": "admin"},
                    {"role": "readWriteAnyDatabase", "db": "admin"},
                    {"role": "dbAdminAnyDatabase", "db": "admin"},
                    {"role": "clusterMonitor", "db": "admin"},
                ]
                if existing:
                    temp_client.admin.command("updateUser", user, pwd=password, roles=roles)
                else:
                    temp_client.admin.command(
                        "createUser",
                        user,
                        pwd=password,
                        roles=roles,
                        mechanisms=["SCRAM-SHA-256"],
                    )
                return
            except PyMongoError:
                if proc.poll() is not None:
                    break
                time.sleep(0.5)
            finally:
                temp_client.close()
        raise RuntimeError(f"Nie udało się zainicjalizować użytkownika MongoDB. Logi: {logpath}")
    finally:
        _stop_process(proc)


def ensure_mongo():
    connection = client()
    try:
        connection.admin.command("ping")
        return connection
    except PyMongoError:
        connection.close()

    if MONGO_URI:
        raise RuntimeError("Nie można połączyć się z CITIBIKE_MONGO_URI (sprawdź TLS i poświadczenia).")

    if not 0.25 <= MONGO_CACHE_GB <= 4:
        raise RuntimeError("CITIBIKE_MONGO_CACHE_GB musi mieścić się w zakresie 0.25–4 GB.")

    executable = _find_mongod()
    ca_pem, server_pem = ensure_tls_certificates()
    user, password = ensure_local_credentials()

    dbpath = RUNTIME / "mongodb_tls"
    logpath = RUNTIME / "mongodb_tls.log"
    marker = dbpath / ".auth_initialized"
    dbpath.mkdir(parents=True, exist_ok=True)

    if not marker.exists():
        print("Inicjalizacja certyfikatów TLS oraz użytkownika SCRAM-SHA-256 dla lokalnego MongoDB...", flush=True)
        _bootstrap_local_user(executable, dbpath, logpath, user, password)
        marker.write_text(user, encoding="utf-8")

    args = [
        executable,
        "--dbpath",
        str(dbpath),
        "--port",
        str(LOCAL_MONGO_PORT),
        "--bind_ip",
        "127.0.0.1",
        "--auth",
        "--tlsMode",
        "requireTLS",
        "--tlsCertificateKeyFile",
        str(server_pem),
        "--tlsCAFile",
        str(ca_pem),
        "--tlsAllowConnectionsWithoutCertificates",
        "--wiredTigerCacheSizeGB",
        str(MONGO_CACHE_GB),
        "--logpath",
        str(logpath),
        "--logappend",
    ]
    proc = subprocess.Popen(
        args,
        creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    (RUNTIME / "mongodb_tls.pid").write_text(str(proc.pid), encoding="ascii")

    for _ in range(30):
        connection = client()
        try:
            connection.admin.command("ping")
            print(
                f"Uruchomiono lokalne MongoDB z TLS i uwierzytelnianiem na porcie {LOCAL_MONGO_PORT} (cache {MONGO_CACHE_GB:g} GB).",
                flush=True,
            )
            return connection
        except PyMongoError:
            connection.close()
            if proc.poll() is not None:
                break
            time.sleep(1)
    raise RuntimeError(f"Nie udało się uruchomić zabezpieczonego MongoDB. Logi: {logpath}")


def ensure_atlas(required=False):
    from dotenv import dotenv_values
    from .settings import ROOT

    file_uri = dotenv_values(ROOT / ".env").get("CITIBIKE_ATLAS_URI", "").strip()
    atlas_uri = os.environ.get("CITIBIKE_ATLAS_URI", "").strip() or file_uri or ATLAS_URI
    if not atlas_uri:
        if required:
            raise RuntimeError(
                "Brak zmiennej CITIBIKE_ATLAS_URI w pliku .env (wymagana druga baza w chmurze MongoDB Atlas)."
            )
        return None
    if "tls=false" in atlas_uri.lower() or "ssl=false" in atlas_uri.lower():
        raise RuntimeError("Połączenie z MongoDB Atlas musi używać szyfrowania TLS.")
    atlas_client = MongoClient(
        atlas_uri,
        tls=True,
        serverSelectionTimeoutMS=10000,
        tz_aware=True,
    )
    try:
        atlas_client.admin.command("ping")
        status = inspect_security(atlas_client)
        if not status["authenticated"]:
            raise RuntimeError("Połączenie z MongoDB Atlas nie jest uwierzytelnione.")
        return atlas_client
    except Exception as exc:
        atlas_client.close()
        if required:
            raise RuntimeError(
                f"Nie udało się połączyć z MongoDB Atlas ({exc}). "
                "Sprawdź użytkownika/hasło w Database Access oraz Network Access w panelu Atlas."
            ) from exc
        print(
            f"Ostrzeżenie: MongoDB Atlas niedostępne ({exc}). "
            "Zapis zostanie wykonany w zabezpieczonej bazie lokalnej (użyj 'sync-atlas' po poprawieniu .env).",
            flush=True,
        )
        return None


def inspect_security(mongo_client: MongoClient):
    conn_status = mongo_client.admin.command("connectionStatus")
    users = conn_status.get("authInfo", {}).get("authenticatedUsers", [])
    tls_enabled = bool(getattr(mongo_client.options.pool_options, "_ssl_context", None))
    info = mongo_client.server_info()
    return {
        "version": info.get("version"),
        "tls_enabled": tls_enabled,
        "authenticated": len(users) > 0,
        "authenticated_users": [f"{u['user']}@{u['db']}" for u in users],
    }


def compass_connection_info():
    uri = local_mongo_uri()
    ca = local_ca_path()
    return {
        "local_compass_uri": f"{uri}&tlsCAFile={quote_plus(str(ca))}",
        "local_ca_file": str(ca),
        "atlas_configured": bool(ATLAS_URI),
        "atlas_database": ATLAS_DATABASE,
    }


SYNC_COLLECTIONS = (
    "metadata",
    "results",
    "weather_daily",
    "weather_summary",
    "system_history",
    "mapreduce_runs",
    "daily_analytics",
    "hourly_stats",
    "station_rankings",
    "imports",
)


def sync_databases(source_db, target_db, collections=SYNC_COLLECTIONS):
    synced = {}
    for col_name in collections:
        docs = list(source_db[col_name].find({}))
        if not docs:
            synced[col_name] = 0
            continue
        ops = [ReplaceOne({"_id": doc["_id"]}, doc, upsert=True) for doc in docs]
        target_db[col_name].bulk_write(ops, ordered=False)
        synced[col_name] = len(docs)
    return synced


class DualMongo:
    def __init__(self, local_client, atlas_client=None):
        self.local = local_client
        self.atlas = atlas_client

    def databases(self, local_name: str, atlas_name: str = None):
        dbs = [("local", self.local[local_name])]
        if self.atlas is not None:
            dbs.append(("atlas", self.atlas[atlas_name or ATLAS_DATABASE or local_name]))
        return dbs

    def close(self):
        if self.atlas is not None:
            self.atlas.close()
        self.local.close()


@contextmanager
def ensure_dual_mongo(require_atlas=False):
    local_conn = ensure_mongo()
    atlas_conn = None
    try:
        atlas_conn = ensure_atlas(required=require_atlas)
        dual = DualMongo(local_conn, atlas_conn)
        yield dual
    finally:
        if atlas_conn is not None:
            atlas_conn.close()
        local_conn.close()
