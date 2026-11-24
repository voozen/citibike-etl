import json
import zipfile
from .settings import DATA, OUTPUT, ROOT


def package():
    directory = OUTPUT / "full"
    if not (directory / "wyniki.json").exists():
        raise RuntimeError("Brak wyników dla pełnego zbioru w output/full. Uruchom najpierw polecenie full.")

    values = json.loads((directory / "wyniki.json").read_text(encoding="utf-8"))
    manifest = json.loads((DATA / "manifest.json").read_text(encoding="utf-8"))

    if values.get("mode") != "full" or not manifest.get("meets_5gb"):
        raise RuntimeError("Wyniki w output/full nie pochodzą z pełnego zbioru >= 5 GB.")

    if values.get("engine") == "hadoop_streaming_mapreduce":
        if values.get("summary", {}).get("count", 0) <= 0:
            raise RuntimeError("Brak przeanalizowanych przejazdów z zadania Hadoop MapReduce.")
    else:
        source_names = {x["name"] for x in manifest["files"]}
        imported_names = {x["file"] for x in values.get("import_files", [])}
        if source_names != imported_names or not all(x["complete"] for x in values.get("import_files", [])):
            raise RuntimeError("Pełny import wszystkich plików CSV nie został jeszcze ukończony.")

    required_results = [
        "wyniki.json",
        "wyniki.html",
        "01_godziny.png",
        "02_dni_tygodnia.png",
        "03_czas_jazdy.png",
        "04_stacje.png",
        "05_miesiace_flota.png",
    ]
    if any(not (directory / name).exists() for name in required_results):
        raise RuntimeError("Brak wszystkich plików raportu w output/full – uruchom polecenie analyze.")

    optional_results = ["06_pogoda_przejazdy.png"]

    base_files = [
        "README.md",
        "main.py",
        "setup.sh",
        "setup.ps1",
        "projekt.json",
        "requirements.txt",
        "requirements-lock.txt",
        ".env.example",
        ".gitignore",
    ]
    files = [ROOT / name for name in base_files if (ROOT / name).exists()]
    files += sorted((ROOT / "citibike").glob("*.py")) + sorted((ROOT / "tests").glob("*.py"))
    files += [DATA / "manifest.json"] + sorted((DATA / "downloads").glob("*.download.json"))
    files += [directory / name for name in required_results]
    files += [directory / name for name in optional_results if (directory / name).exists()]

    path = OUTPUT / "projekt_citibike.zip"
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for source in files:
            archive.write(source, arcname="projekt_citibike/" + source.relative_to(ROOT).as_posix())
    print(f"Utworzono archiwum: {path} ({path.stat().st_size / 1e6:.2f} MB).", flush=True)
    return path
