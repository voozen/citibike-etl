import argparse
import json
import shutil
import sys
from pymongo.errors import PyMongoError
from .settings import DATA, FULL_DATABASE, SAMPLE_DATABASE


def main():
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")

    parser = argparse.ArgumentParser(
        description="Analiza Big Data przejazdów Citi Bike NYC (2023) – HDFS + Hadoop MapReduce + 2x MongoDB (TLS/Auth) + Web Scraping"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    doc_cmd = sub.add_parser("doctor", help="Sprawdź MongoDB (lokalne + Atlas z TLS/Auth), Hadoop/HDFS i miejsce na dysku")
    doc_cmd.add_argument("--require-atlas", action="store_true", help="Wymagaj aktywnego połączenia z MongoDB Atlas")

    sub.add_parser("download", help="Pobierz roczne archiwum danych z AWS S3 (ok. 1,5 GB)")
    sub.add_parser("extract", help="Rozpakuj archiwum i pliki CSV (6,87 GB)")
    sub.add_parser("inventory", help="Podsumuj rozmiar rozpakowanych plików CSV (wymóg >= 5 GB)")

    scrape_cmd = sub.add_parser("scrape", help="Pobierz dane metodą Web Scrapingu (pogoda NYC 2023 + Wikipedia) do MongoDB")
    scrape_cmd.add_argument("--database", default=FULL_DATABASE)
    scrape_cmd.add_argument("--refresh", action="store_true", help="Wymuś ponowne pobranie stron HTML z sieci")

    hdfs_cmd = sub.add_parser("hdfs-upload", help="Uruchom klaster Hadoop i prześlij pliki CSV (6,87 GB) do HDFS")
    hdfs_cmd.add_argument("--force", action="store_true", help="Nadpisz pliki w HDFS nawet jeśli już istnieją")

    mr_cmd = sub.add_parser("mapreduce", help="Uruchom zadanie Hadoop Streaming MapReduce na danych w HDFS")
    mr_cmd.add_argument("--database", default=FULL_DATABASE)
    mr_cmd.add_argument("--limit", type=int, default=None, help="Opcjonalny limit wierszy dla trybu próbki")

    sync_cmd = sub.add_parser("sync-atlas", help="Zsynchronizuj idempotentnie kolekcje z lokalnego MongoDB do chmury MongoDB Atlas")
    sync_cmd.add_argument("--database", default=FULL_DATABASE)

    sub.add_parser("hadoop-stop", help="Zatrzymaj lokalne demony klastra HDFS i YARN")

    demo = sub.add_parser("demo", help="Uruchom pełny potok 5.0 (Scraping + HDFS + MapReduce + MongoDB + Wykresy) na próbce")
    demo.add_argument("--limit", type=int, default=100_000, help="Limit wierszy dla próbki")

    sub.add_parser("full", help="Uruchom pełny potok 5.0 na całym zbiorze 6,87 GB (Scraping + HDFS + MapReduce + MongoDB + Wykresy)")
    sub.add_parser("package", help="Utwórz archiwum ZIP z kodem, wynikami i sprawozdaniem")

    for name in ("import", "analyze", "status"):
        cmd = sub.add_parser(
            name,
            help={
                "import": "Bezpośredni import plików CSV do kolekcji trips w MongoDB (tryb pomocniczy 3.0)",
                "analyze": "Wygeneruj analizę korelacji, wykresy PNG oraz raport HTML/JSON z bazy MongoDB",
                "status": "Wyświetl szczegółowy status HDFS, YARN oraz obu baz MongoDB",
            }[name],
        )
        cmd.add_argument("--database", default=FULL_DATABASE)

    args = parser.parse_args()
    try:
        run(args)
    except (RuntimeError, ValueError, OSError, PyMongoError) as exc:
        print(f"Błąd: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("Przerwano działanie programu.")
        return 130
    return 0


def run(args):
    from .download import download, extract, inventory

    if args.command == "package":
        from .package import package
        package()
        return
    if args.command == "download":
        download()
        return
    if args.command == "extract":
        extract()
        return
    if args.command == "inventory":
        inventory()
        return
    if args.command == "hadoop-stop":
        from .hdfs import stop_hadoop
        stop_hadoop()
        print("Zatrzymano demony klastra Hadoop (HDFS/YARN).")
        return
    if args.command == "hdfs-upload":
        from .hdfs import upload_dataset_to_hdfs
        manifest = inventory()
        if not manifest["meets_5gb"]:
            raise RuntimeError("Rozmiar rozpakowanych plików CSV jest mniejszy niż 5 GB.")
        info = upload_dataset_to_hdfs(mode="full", force=args.force)
        print(json.dumps(info, ensure_ascii=False, indent=2))
        return
    if args.command == "demo" and args.limit <= 0:
        raise ValueError("Limit wierszy musi być większy od zera.")

    from .storage import (
        compass_connection_info,
        ensure_dual_mongo,
        inspect_security,
        sync_databases,
    )

    require_atlas = getattr(args, "require_atlas", False) or args.command == "sync-atlas"
    with ensure_dual_mongo(require_atlas=require_atlas) as dual:
        if args.command == "doctor":
            from .hdfs import ensure_hadoop, hdfs_status
            ensure_hadoop()
            free_gb = shutil.disk_usage(DATA.parent).free / 1e9
            report = {
                "python": sys.version.split()[0],
                "free_disk_gb": round(free_gb, 2),
                "local_mongodb": inspect_security(dual.local),
                "atlas_mongodb": inspect_security(dual.atlas) if dual.atlas else "niepołączono (uzupełnij CITIBIKE_ATLAS_URI w .env)",
                "hadoop_hdfs": hdfs_status(),
                "mongodb_compass": compass_connection_info(),
            }
            print(json.dumps(report, ensure_ascii=False, indent=2))
            return

        database = getattr(
            args,
            "database",
            SAMPLE_DATABASE if args.command == "demo" else FULL_DATABASE,
        )
        dbs = dual.databases(database)
        local_db = dbs[0][1]
        secondary_dbs = [db for _, db in dbs[1:]]

        if args.command == "sync-atlas":
            atlas_db = dbs[1][1]
            synced = sync_databases(local_db, atlas_db)
            print(
                f"Zsynchronizowano kolekcje z [{local_db.name}] do chmury MongoDB Atlas [{atlas_db.name}]:\n"
                + json.dumps(synced, ensure_ascii=False, indent=2)
            )
            return

        if args.command == "status":
            from .hdfs import hdfs_status
            status_data = {
                "database": database,
                "local_security": inspect_security(dual.local),
                "atlas_security": inspect_security(dual.atlas) if dual.atlas else None,
                "hdfs": hdfs_status(),
                "dataset_metadata": local_db.metadata.find_one({"_id": "dataset"}),
                "scraping_metadata": local_db.metadata.find_one({"_id": "web_scraping"}),
                "weather_days_count": local_db.weather_daily.count_documents({}),
                "system_facts_count": local_db.system_history.count_documents({}),
                "results_keys": sorted(doc["_id"] for doc in local_db.results.find({}, {"_id": 1})),
                "atlas_results_keys": (
                    sorted(doc["_id"] for doc in secondary_dbs[0].results.find({}, {"_id": 1}))
                    if secondary_dbs
                    else None
                ),
            }
            print(json.dumps(status_data, ensure_ascii=False, indent=2, default=str))
            return

        if args.command == "scrape":
            from .scraper import scrape_and_store
            scrape_and_store(dbs, refresh=args.refresh)
            return

        if args.command == "mapreduce":
            from .mapreduce import run_mapreduce_pipeline
            mode = "sample" if args.limit else "full"
            if mode == "full":
                manifest = inventory()
                if not manifest["meets_5gb"]:
                    raise RuntimeError("Rozmiar rozpakowanych plików CSV jest mniejszy niż 5 GB.")
            run_mapreduce_pipeline(dbs, mode=mode, limit=args.limit)
            return

        if args.command == "import":
            from .importer import import_files
            manifest = inventory()
            if not manifest["meets_5gb"]:
                raise RuntimeError("Rozmiar rozpakowanych plików CSV jest mniejszy niż 5 GB.")
            import_files(local_db)
            return

        if args.command in {"demo", "full"}:
            from .mapreduce import run_mapreduce_pipeline
            from .scraper import scrape_and_store
            download()
            manifest = extract()
            if args.command == "full" and not manifest["meets_5gb"]:
                raise RuntimeError("Rozmiar rozpakowanych plików CSV jest mniejszy niż 5 GB.")
            scrape_and_store(dbs)
            run_mapreduce_pipeline(
                dbs,
                mode="sample" if args.command == "demo" else "full",
                limit=args.limit if args.command == "demo" else None,
            )

        from .analysis import analyze
        analyze(local_db, secondary_dbs=secondary_dbs)


if __name__ == "__main__":
    sys.exit(main())
